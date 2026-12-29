package systems.zlink.framework.runtime.internal.locations;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshotFixture.authoritySnapshot;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics;
import systems.zlink.framework.runtime.internal.service.ZLinkRelocationStreamFixture;
import systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec;
import systems.zlink.framework.testing.ZLinkLocationStoreTestAdapter;

import java.time.Instant;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/** Direct-transfer aggregate publication: authority records contain fences only. */
public final class ZLinkAggregateRelocationCoordinatorTest {
    private static final ZLinkStoreCancellation NEVER = () -> false;

    @Test
    void countsOneFailureAcrossParticipantRetries() {
        var prepared = preparedForCleanup();
        var events = new java.util.ArrayList<Map<String, String>>();
        try (var registration = captureFailures(events)) {
            for (var participant : List.of("room-a", "room-b")) {
                for (int attempt = 0; attempt < 2; attempt++) {
                    prepared.warnOnce(new IllegalStateException(participant));
                }
            }
            assertEquals(1, events.size());
        }
    }

    @Test
    void cancelledCleanupDoesNotCount() {
        var events = new java.util.ArrayList<Map<String, String>>();
        try (var registration = captureFailures(events)) {
            preparedForCleanup().warnOnce(new java.util.concurrent.CancellationException());
            assertTrue(events.isEmpty());
        }
    }

    @Test
    void cleanupFailureUsesOnlyTargetMesh() {
        var events = new java.util.ArrayList<Map<String, String>>();
        var prepared = preparedForCleanup();
        try (var registration = captureFailures(events)) {
            prepared.warnOnce(new IllegalStateException());
            assertEquals(
                    List.of(Map.of("mesh_name", prepared.request().targetDescriptor().meshName())),
                    events);
        }
    }

    private static ZLinkRuntimeMetrics.Registration captureFailures(
            List<Map<String, String>> events) {
        return ZLinkRuntimeMetrics.install(
                new ZLinkRuntimeMetrics.Sink() {
                    @Override
                    public void increment(String name, Map<String, String> tags) {
                        if (name.equals("zlink.relocation.publication_clear_failed"))
                            events.add(tags);
                    }
                });
    }

    public static ZLinkAggregateRelocationCoordinator.Prepared preparedForCleanup() {
        return new ZLinkAggregateRelocationCoordinator(new FakeAuthorityStore(), owner -> true)
                .prepare(request(true), NEVER)
                .toCompletableFuture()
                .join();
    }

    @Test
    void retriesOnlyUnfinishedRowsAndClearsTheLatestPayloadBeforeSignalling() {
        var store = new FakeAuthorityStore();
        var ticks = new ArrayDeque<Runnable>();
        ZLinkAggregateRelocationCoordinator.Cleanup renewal =
                (owner, operation, onTimeout) -> {
                    var done = new CompletableFuture<Void>();
                    var attempt =
                            new Runnable() {
                                @Override
                                public void run() {
                                    operation
                                            .apply(NEVER)
                                            .whenComplete(
                                                    (ignored, failure) -> {
                                                        if (failure == null) done.complete(null);
                                                        else ticks.add(this);
                                                    });
                                }
                            };
                    attempt.run();
                    return done;
                };
        var coordinator =
                new ZLinkAggregateRelocationCoordinator(
                        store,
                        ignored -> true,
                        (key, row) -> CompletableFuture.completedFuture(null),
                        renewal);
        var prepared = coordinator.prepare(request(true), NEVER).toCompletableFuture().join();
        coordinator.commit(prepared, List.of(), NEVER).toCompletableFuture().join();
        var key = prepared.request().representative().authorityKey();
        store.markerFailure = true;
        store.conflicts = 11;
        var joined =
                coordinator
                        .normalizePublished(prepared, NEVER)
                        .thenApply(ignored -> store.rows.get(key).relocation())
                        .toCompletableFuture();
        assertFalse(joined.isDone());
        assertEquals(0, store.clearAttempts);
        for (int tick = 0; tick < 11; tick++) {
            ticks.remove().run();
            assertFalse(joined.isDone());
            assertTrue(store.progress.isPresent());
        }
        var current = store.rows.get(key);
        var codec = new ZLinkServiceAuthorityPayloadCodec();
        var updated =
                codec.encodeUser(
                        ZLinkServiceAuthorityPayloadCodec.State.READY,
                        "RoomSpot",
                        "room-b",
                        current.ownerId(),
                        current.ownerLeaseGeneration(),
                        "game",
                        current.allocation().descriptor().rid(),
                        current.allocation().descriptorLifecycleGeneration());
        store.replace(
                current,
                updated,
                current.authorityOwnerGeneration(),
                current.relocation(),
                current.ownerId());
        ticks.remove().run();
        assertNull(joined.join());
        assertEquals(12, store.clearAttempts);
        assertEquals(5, store.rows.get(key).authorityOwnerGeneration());
        assertArrayEquals(updated, store.rows.get(key).payload());
        assertTrue(store.progress.isEmpty());
        assertEquals(0, ticks.size());
    }

    @Test
    void cleanupLeavesANewerOwnerGenerationOrRelocationIntact() {
        for (int changed : List.of(0, 1, 2)) {
            var store = new FakeAuthorityStore();
            var coordinator = new ZLinkAggregateRelocationCoordinator(store, ignored -> true);
            var prepared = coordinator.prepare(request(), NEVER).toCompletableFuture().join();
            coordinator.commit(prepared, List.of(), NEVER).toCompletableFuture().join();
            var key = prepared.request().representative().authorityKey();
            var snapshots =
                    coordinator.readTargetAuthorities(prepared, NEVER).toCompletableFuture().join();
            assertNotNull(snapshots.get(key));
            store.conflicts = 1;
            assertThrows(
                    java.util.concurrent.CompletionException.class,
                    () ->
                            coordinator
                                    .normalizePublished(prepared, NEVER)
                                    .toCompletableFuture()
                                    .join());
            var row = store.rows.get(key);
            var value = row.relocation().json();
            if (changed == 1) value.put("relocationId", UUID.randomUUID().toString());
            store.replace(
                    row,
                    row.payload(),
                    row.authorityOwnerGeneration() + (changed == 0 ? 1 : 0),
                    new ZLinkAuthorityRelocation(value),
                    changed == 2 ? "owner-c" : row.ownerId());
            var replacement = store.rows.get(key);
            coordinator.normalizePublished(prepared, NEVER).toCompletableFuture().join();
            assertEquals(replacement, store.rows.get(key));
        }
    }

    @Test
    void commitsFenceWithoutStagingPayloadAndNormalizesAfterCutover() {
        FakeAuthorityStore authority = new FakeAuthorityStore();
        var coordinator = new ZLinkAggregateRelocationCoordinator(authority, ignored -> true);
        var request = request();

        var prepared = coordinator.prepare(request, NEVER).toCompletableFuture().join();
        assertEquals(1, authority.prepareCount);
        var participant = authority.prepared.participants().getFirst();
        assertEquals(
                null,
                ZLinkCanonicalRelocationAuthorityStateCodec.decode(participant.authorityPayload()));
        assertNotNull(participant.relocation());
        assertEquals("prepared", participant.relocation().phase());
        var stagedOwner =
                new ZLinkServiceAuthorityPayloadCodec()
                        .decode(participant.authorityPayload())
                        .orElseThrow();
        assertEquals("owner-a", stagedOwner.ownerId());
        assertEquals(6, stagedOwner.ownerLeaseGeneration());

        var published = coordinator.commit(prepared, List.of(), NEVER).toCompletableFuture().join();
        assertEquals(prepared.fence(), published.fence());
        assertEquals(1, authority.commitCount);

        coordinator.normalizePublished(prepared, NEVER).toCompletableFuture().join();

        var normalized = authority.rows.get("zla1:s:6:room-a");
        assertEquals(
                null, ZLinkCanonicalRelocationAuthorityStateCodec.decode(normalized.payload()));
        var payload =
                new ZLinkServiceAuthorityPayloadCodec().decode(normalized.payload()).orElseThrow();
        assertEquals("owner-b", payload.ownerId());
        assertEquals(12, payload.ownerLeaseGeneration());
        assertFalse(authority.progress.isPresent());
    }

    @Test
    void abortsOnlyThePreparedAuthorityFence() {
        FakeAuthorityStore authority = new FakeAuthorityStore();
        var coordinator = new ZLinkAggregateRelocationCoordinator(authority, ignored -> true);
        var prepared = coordinator.prepare(request(), NEVER).toCompletableFuture().join();

        assertNull(coordinator.abort(prepared).toCompletableFuture().join());
        assertEquals(0, authority.abortCount);

        coordinator.abortPreparedFence(prepared.fence(), NEVER).toCompletableFuture().join();

        assertEquals(1, authority.abortCount);
        assertEquals(0, authority.commitCount);
    }

    @Test
    void rejectsPreparedSpotWithoutAnAggregateMarkerAsCapturedAuthority() {
        var authority = new FakeAuthorityStore();
        var coordinator = new ZLinkAggregateRelocationCoordinator(authority, ignored -> true);
        var request = request();
        var key = request.participants().getFirst().authorityKey();
        var source = authority.rows.get(key);
        var relocation =
                ZLinkAuthorityRelocation.preparing(
                                source, source, request.aggregateId(), "0".repeat(64), 1)
                        .phase("captured");
        var prepared =
                relocation.forPreparedTarget(
                        request.targetOwner(),
                        request.targetDescriptor().rid(),
                        request.targetDescriptorLifecycleGeneration(),
                        request.targetAttemptGeneration());
        authority.rows.put(
                key,
                authoritySnapshot(
                        source.storeVersion(),
                        source.payload(),
                        source.objectGeneration(),
                        source.authorityOwnerGeneration(),
                        source.ownerId(),
                        source.ownerLeaseGeneration(),
                        source.allocation(),
                        source.pendingCreation(),
                        source.storeNow(),
                        prepared,
                        0));

        var failure =
                assertThrows(
                        java.util.concurrent.CompletionException.class,
                        () ->
                                coordinator
                                        .readCapturedAuthority(
                                                request.aggregateId(),
                                                key,
                                                request.targetOwner(),
                                                request.targetDescriptor().rid(),
                                                request.targetDescriptorLifecycleGeneration(),
                                                NEVER)
                                        .toCompletableFuture()
                                        .join());
        assertInstanceOf(
                ZLinkAggregateRelocationCoordinator.RelocationDataLostException.class,
                failure.getCause());
    }

    private static ZLinkAggregateRelocationCoordinator.Request request() {
        return request(false);
    }

    private static ZLinkAggregateRelocationCoordinator.Request request(boolean preserve) {
        byte[] payload =
                new ZLinkServiceAuthorityPayloadCodec()
                        .encodeUser(
                                ZLinkServiceAuthorityPayloadCodec.State.READY,
                                "RoomSpot",
                                "room-a",
                                "owner-a",
                                6,
                                "game",
                                RoutingId.from("node-a"),
                                3);
        return new ZLinkAggregateRelocationCoordinator.Request(
                new UUID(0, 9),
                7,
                11,
                List.of(
                        new ZLinkAggregateRelocationCoordinator.Participant(
                                "zla1:s:6:room-a",
                                ZLinkPlacementObjectKind.USER_SPOT,
                                3,
                                5,
                                "version-1",
                                preserve
                                        ? ZLinkAuthorityGenerationTransition.PRESERVE
                                        : ZLinkAuthorityGenerationTransition.NEW_OWNER,
                                payload,
                                new byte[] {'[', ']'})),
                ZLinkRelocationStreamFixture.receive(
                        ZLinkCanonicalRelocationAuthorityStateCodecTestAccess.goldenRoot(
                                new UUID(0, 9))),
                new ZLinkMeshNodeDescriptorKey(
                        "game", RoutingId.from(preserve ? "node-a" : "node-b")),
                preserve ? 3 : 4,
                ZLinkPlacementCapacityBundle.spot(
                        ZLinkPlacementObjectKind.USER_SPOT, "RoomSpot", 1),
                preserve
                        ? new ZLinkLocationOwnerToken("owner-a", 6)
                        : new ZLinkLocationOwnerToken("owner-b", 12),
                "version-1");
    }

    public static CompletableFuture<Void> publishWithPendingInventoryDelete(
            CompletableFuture<Void> deletion) {
        var store = new FakeAuthorityStore();
        store.inventoryDelete = deletion;
        var coordinator = new ZLinkAggregateRelocationCoordinator(store, ignored -> true);
        var prepared = coordinator.prepare(request(), NEVER).toCompletableFuture().join();
        coordinator.commit(prepared, List.of(), NEVER).toCompletableFuture().join();
        var signal = coordinator.normalizePublished(prepared, NEVER).toCompletableFuture();
        assertTrue(store.deleteStarted);
        assertTrue(store.progress.isPresent());
        assertNull(store.rows.get(prepared.request().representative().authorityKey()).relocation());
        return signal;
    }

    private static final class FakeAuthorityStore extends ZLinkLocationStoreTestAdapter {
        private CompletableFuture<Void> inventoryDelete = CompletableFuture.completedFuture(null);
        private boolean deleteStarted;
        private ZLinkAggregatePrepareRequest prepared;
        private Optional<ZLinkAggregateProgressSnapshot> progress = Optional.empty();
        private int conflicts;
        private int clearAttempts;
        private boolean markerFailure;

        @Override
        public CompletionStage<Void> normalizeCommittedMarker(
                ZLinkAggregateFence fence, String key, ZLinkStoreCancellation cancellation) {
            if (markerFailure) {
                markerFailure = false;
                return CompletableFuture.failedFuture(
                        new IllegalStateException("Store unavailable"));
            }
            return CompletableFuture.completedFuture(null);
        }

        void replace(
                ZLinkAuthoritySnapshot row,
                byte[] payload,
                long generation,
                ZLinkAuthorityRelocation relocation,
                String owner) {
            rows.put(
                    request().representative().authorityKey(),
                    authoritySnapshot(
                            "changed",
                            payload,
                            row.objectGeneration(),
                            generation,
                            owner,
                            row.ownerLeaseGeneration(),
                            row.allocation(),
                            row.pendingCreation(),
                            Instant.now(),
                            relocation,
                            row.aggregateGeneration()));
        }

        private int prepareCount;
        private int commitCount;
        private int abortCount;
        private final Map<String, ZLinkAuthoritySnapshot> rows =
                new java.util.concurrent.ConcurrentHashMap<>();

        FakeAuthorityStore() {
            var request = request();
            var participant = request.participants().getFirst();
            rows.put(
                    participant.authorityKey(),
                    authoritySnapshot(
                            participant.expectedStoreVersion(),
                            participant.applicationAuthorityPayload(),
                            participant.objectGeneration(),
                            participant.authorityOwnerGeneration(),
                            "owner-a",
                            6,
                            new ZLinkPlacementAllocation(
                                    ZLinkPlacementAllocationState.ACTIVE,
                                    ZLinkPlacementObjectKind.USER_SPOT,
                                    "RoomSpot",
                                    new ZLinkMeshNodeDescriptorKey(
                                            "game", RoutingId.from("node-a")),
                                    3,
                                    request.capacityBundle()),
                            Instant.now()));
        }

        @Override
        public CompletionStage<ZLinkAggregatePrepareResult> prepareAggregate(
                ZLinkAggregatePrepareRequest request, ZLinkStoreCancellation cancellation) {
            prepareCount++;
            prepared = request;
            return CompletableFuture.completedFuture(
                    new ZLinkAggregatePrepared(
                            new ZLinkAggregateFence(
                                    request.aggregateId(), request.aggregateGeneration())));
        }

        @Override
        public CompletionStage<ZLinkAggregateCommitResult> commitAggregate(
                ZLinkAggregateFence fence,
                List<ZLinkRelocationReplyRow> acceptedReplies,
                ZLinkStoreCancellation cancellation,
                String representativeKey,
                long targetAttemptGeneration,
                String representativeStoreVersion) {
            commitCount++;
            for (var participant : prepared.participants()) {
                rows.put(
                        participant.authorityKey(),
                        authoritySnapshot(
                                "committed-" + participant.authorityKey(),
                                ZLinkAggregateRelocationCoordinator.committedAuthorityPayload(
                                        participant.authorityPayload(),
                                        prepared.targetDescriptor(),
                                        prepared.targetDescriptorLifecycleGeneration(),
                                        prepared.targetOwner(),
                                        participant.ownerTransition()),
                                participant.objectGeneration(),
                                participant.ownerTransition()
                                                == ZLinkAuthorityGenerationTransition.PRESERVE
                                        ? participant.sourceAuthorityOwnerGeneration()
                                        : participant.sourceAuthorityOwnerGeneration() + 1,
                                prepared.targetOwner().ownerId(),
                                prepared.targetOwner().leaseGeneration(),
                                new ZLinkPlacementAllocation(
                                        ZLinkPlacementAllocationState.ACTIVE,
                                        ZLinkPlacementObjectKind.USER_SPOT,
                                        "RoomSpot",
                                        prepared.targetDescriptor(),
                                        prepared.targetDescriptorLifecycleGeneration(),
                                        prepared.capacityBundle()),
                                Optional.empty(),
                                Instant.now(),
                                participant.relocation().phase("committed"),
                                prepared.aggregateGeneration()));
            }
            progress =
                    Optional.of(
                            new ZLinkAggregateProgressSnapshot(
                                    fence, "aggregate-commit-" + commitCount, prepared));
            return CompletableFuture.completedFuture(ZLinkAggregateCommitResult.COMMITTED);
        }

        @Override
        public CompletionStage<Optional<ZLinkAggregateProgressSnapshot>> readAggregateProgress(
                ZLinkAggregateFence fence, ZLinkStoreCancellation cancellation) {
            return CompletableFuture.completedFuture(progress);
        }

        @Override
        public CompletionStage<Boolean> removeAggregateProgress(
                ZLinkAggregateFence fence,
                String expectedStoreVersion,
                ZLinkStoreCancellation cancellation) {
            if (progress.isPresent()
                    && progress.get().storeVersion().equals(expectedStoreVersion)) {
                deleteStarted = true;
                return inventoryDelete.thenApply(
                        ignored -> {
                            progress = Optional.empty();
                            return true;
                        });
            }
            return CompletableFuture.completedFuture(false);
        }

        @Override
        public CompletionStage<ZLinkAuthorityReadResult> read(
                String key, ZLinkStoreCancellation cancellation) {
            var current = rows.get(key);
            return CompletableFuture.completedFuture(
                    current == null ? new ZLinkAuthorityMissing(Instant.now()) : current);
        }

        @Override
        public CompletionStage<ZLinkAuthorityWriteResult> compareExchange(
                String key,
                ZLinkAuthorityExpectation expectation,
                ZLinkAuthorityMutation mutation,
                ZLinkStoreCancellation cancellation) {
            var current = rows.get(key);
            if (!(expectation instanceof ZLinkAuthorityExpectFound found)
                    || !(mutation instanceof ZLinkAuthorityPut put)
                    || current == null
                    || !current.storeVersion().equals(found.storeVersion())) {
                return CompletableFuture.completedFuture(
                        new ZLinkAuthorityConflict(
                                current == null
                                        ? new ZLinkAuthorityMissing(Instant.now())
                                        : current));
            }
            if (put.replaceRelocation() && put.relocation() == null) {
                clearAttempts++;
                if (conflicts > 0) {
                    conflicts--;
                    return CompletableFuture.completedFuture(new ZLinkAuthorityConflict(current));
                }
            }
            var stored =
                    authoritySnapshot(
                            "normalized-" + key + "-" + current.storeVersion(),
                            put.payload(),
                            current.objectGeneration(),
                            current.authorityOwnerGeneration(),
                            current.ownerId(),
                            current.ownerLeaseGeneration(),
                            current.allocation(),
                            Optional.empty(),
                            Instant.now(),
                            put.replaceRelocation() ? put.relocation() : current.relocation(),
                            current.aggregateGeneration());
            rows.put(key, stored);
            return CompletableFuture.completedFuture(
                    new ZLinkAuthorityStored(
                            stored.storeVersion(),
                            stored.payload(),
                            stored.objectGeneration(),
                            stored.authorityOwnerGeneration(),
                            stored.ownerId(),
                            stored.ownerLeaseGeneration(),
                            stored.allocation(),
                            stored.storeNow()));
        }

        @Override
        public CompletionStage<ZLinkAggregateAbortResult> abortAggregate(
                ZLinkAggregateFence fence, ZLinkStoreCancellation cancellation) {
            abortCount++;
            return CompletableFuture.completedFuture(ZLinkAggregateAbortResult.ABORTED);
        }
    }
}
