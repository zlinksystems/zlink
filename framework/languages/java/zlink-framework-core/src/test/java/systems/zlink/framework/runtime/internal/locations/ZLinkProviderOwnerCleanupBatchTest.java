package systems.zlink.framework.runtime.internal.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreAdd;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locationprovider.ZLinkStoreDelete;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStoreReadFound;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreValueCondition;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteConflict;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits;
import systems.zlink.framework.locations.ZLinkActivationConcurrency;
import systems.zlink.framework.locations.ZLinkCapacityUsage;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.locations.ZLinkObjectCapability;
import systems.zlink.framework.locations.ZLinkObjectMaintenancePolicyKind;
import systems.zlink.framework.locations.ZLinkPageRequest;
import systems.zlink.framework.locations.ZLinkPlacementCapacity;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryProviderLocationStore;
import systems.zlink.framework.spots.ZLinkSpotKind;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Consumer;

final class ZLinkProviderOwnerCleanupBatchTest {
    private static final Instant UPDATED_AT = Instant.parse("2026-06-03T00:00:00Z");

    private static final class RecordingProvider implements ZLinkLocationStore {
        final ZLinkInMemoryProviderLocationStore delegate =
                new ZLinkInMemoryProviderLocationStore();
        final List<ZLinkStoreWriteRequest> writes = Collections.synchronizedList(new ArrayList<>());
        final List<ZLinkStoreKey> reads = Collections.synchronizedList(new ArrayList<>());
        final List<ZLinkStoreScanRequest> scans = Collections.synchronizedList(new ArrayList<>());
        volatile Consumer<ZLinkStoreWriteRequest> beforeWrite;
        volatile BiFunction<
                        ZLinkStoreWriteRequest,
                        ZLinkStoreWriteResult,
                        CompletionStage<ZLinkStoreWriteResult>>
                afterWrite;

        void resetCounts() {
            writes.clear();
            reads.clear();
            scans.clear();
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            reads.add(key);
            return delegate.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            ZLinkLocationStoreLimits.validateWrite(request);
            writes.add(request);
            Consumer<ZLinkStoreWriteRequest> hook = beforeWrite;
            if (hook != null) hook.accept(request);
            return delegate.write(request, cancellation)
                    .thenCompose(
                            result -> {
                                var after = afterWrite;
                                return after != null
                                        ? after.apply(request, result)
                                        : CompletableFuture.completedFuture(result);
                            });
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            scans.add(request);
            return delegate.scan(request, cancellation);
        }
    }

    private static ZLinkMeshNodeDescriptor descriptor(
            RoutingId rid, int actorLimit, ZLinkLocationOwnerToken owner) {
        return new ZLinkMeshNodeDescriptor(
                "game",
                rid,
                1L,
                1L,
                "tcp://127.0.0.1:5000",
                java.util.Map.of(),
                1L,
                List.of(
                        new ZLinkObjectCapability(
                                ZLinkPlacementObjectKind.ACTOR,
                                "player",
                                ZLinkObjectMaintenancePolicyKind.DISABLED,
                                false,
                                0)),
                ZLinkMeshNodeObjectRole.SERVER,
                Optional.of("entry-" + rid.toHex()),
                100,
                new ZLinkPlacementCapacity(
                        new ZLinkCapacityUsage(0, 0, actorLimit),
                        new ZLinkCapacityUsage(0, 0, 100),
                        List.of()),
                new ZLinkActivationConcurrency(0, 128),
                Optional.empty(),
                systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState.SERVING,
                "security",
                owner.ownerId(),
                owner.leaseGeneration(),
                UPDATED_AT);
    }

    private static ZLinkLocationOwnerToken setupOwnerAndNode(
            ZLinkProviderLocationRepository repo, String ownerId, RoutingId rid, int actorLimit)
            throws Exception {
        var claimed =
                assertInstanceOf(
                        ZLinkOwnerLeaseClaimed.class,
                        repo.claimOwnerLease(ownerId, Duration.ofSeconds(60))
                                .toCompletableFuture()
                                .get());
        var owner = claimed.token();
        var desc = descriptor(rid, actorLimit, owner);
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                repo.updateMeshNode(desc, ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());
        return owner;
    }

    private static ZLinkAuthoritySnapshot createActiveActor(
            ZLinkProviderLocationRepository repo,
            RoutingId rid,
            ZLinkLocationOwnerToken owner,
            String id)
            throws Exception {
        String key = ZLinkAuthorityKeyCodec.actor(id);
        var req =
                new ZLinkObjectReservationRequest(
                        ZLinkPlacementObjectKind.ACTOR,
                        key,
                        "player",
                        new ZLinkCreationOperationIdentity(
                                rid, 1L, 1, Math.abs(key.hashCode()) + 1L),
                        new ZLinkMeshNodeDescriptorKey("game", rid),
                        1L,
                        owner,
                        new ZLinkActorAuthorityPayloadCodec()
                                .encode(
                                        ZLinkActorAuthorityPayloadCodec.State.CREATING,
                                        "player",
                                        id,
                                        "entry-" + rid.toHex(),
                                        1,
                                        ZLinkSpotKind.ENTRY.value(),
                                        owner.ownerId(),
                                        owner.leaseGeneration(),
                                        "game",
                                        rid,
                                        1L),
                        ZLinkPlacementCapacityBundle.actor(1));
        var reserved =
                assertInstanceOf(
                        ZLinkObjectReserved.class,
                        repo.reserve(req, () -> false).toCompletableFuture().get());
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                repo.commit(
                                reserved.reservation(),
                                new ZLinkActorAuthorityPayloadCodec()
                                        .encode(
                                                ZLinkActorAuthorityPayloadCodec.State.READY,
                                                "player",
                                                id,
                                                "entry-" + rid.toHex(),
                                                1,
                                                ZLinkSpotKind.ENTRY.value(),
                                                owner.ownerId(),
                                                owner.leaseGeneration(),
                                                "game",
                                                rid,
                                                1L),
                                () -> false)
                        .toCompletableFuture()
                        .get());
        return assertInstanceOf(
                ZLinkAuthoritySnapshot.class,
                repo.read(key, () -> false).toCompletableFuture().get());
    }

    @Test
    void batchesActiveRowsUpTo512WithAggregatedCapacityAddAndNoDescriptorCondition()
            throws Exception {
        var provider = new RecordingProvider();
        var repo = new ZLinkProviderLocationRepository(provider);
        var rid = RoutingId.from(new byte[] {0x01});
        var owner = setupOwnerAndNode(repo, "owner-batch", rid, 1000);

        for (int i = 0; i < 515; i++) {
            createActiveActor(repo, rid, owner, String.format("actor-%04d", i));
        }
        provider.resetCounts();

        long removed = repo.removeAllByOwner(owner).toCompletableFuture().get();
        assertEquals(515L, removed);
        assertEquals(
                2, provider.writes.size(), "expected 515 active actors to be deleted in 2 batches");

        var first = provider.writes.get(0);
        long firstDeletes =
                first.mutations().stream().filter(m -> m instanceof ZLinkStoreDelete).count();
        var firstAdds =
                first.mutations().stream()
                        .filter(m -> m instanceof ZLinkStoreAdd)
                        .map(m -> (ZLinkStoreAdd) m)
                        .toList();
        long firstOwnerConds =
                first.conditions().stream()
                        .filter(
                                c ->
                                        c instanceof ZLinkStoreValueCondition vc
                                                && vc.key().value().startsWith("owner-lease\0"))
                        .count();
        long firstDescConds =
                first.conditions().stream()
                        .flatMap(c -> c.keys().stream())
                        .filter(k -> k.value().startsWith("mesh-node\0"))
                        .count();
        assertEquals(512L, firstDeletes);
        assertEquals(1, firstAdds.size());
        assertEquals(-512L, firstAdds.get(0).delta());
        assertEquals(1L, firstOwnerConds);
        assertEquals(0L, firstDescConds);

        var second = provider.writes.get(1);
        long secondDeletes =
                second.mutations().stream().filter(m -> m instanceof ZLinkStoreDelete).count();
        var secondAdds =
                second.mutations().stream()
                        .filter(m -> m instanceof ZLinkStoreAdd)
                        .map(m -> (ZLinkStoreAdd) m)
                        .toList();
        assertEquals(3L, secondDeletes);
        assertEquals(1, secondAdds.size());
        assertEquals(-3L, secondAdds.get(0).delta());

        var nodes =
                repo.listMeshNodes("game", ZLinkPageRequest.firstPage())
                        .toCompletableFuture()
                        .get();
        assertEquals(0, nodes.items().getFirst().capacity().actors().active());
    }

    @Test
    void bisectsOnSingleItemConflictAndDeletesRemainingRows() throws Exception {
        var provider = new RecordingProvider();
        var repo = new ZLinkProviderLocationRepository(provider);
        var rid = RoutingId.from(new byte[] {0x02});
        var owner = setupOwnerAndNode(repo, "owner-conflict", rid, 100);

        List<ZLinkAuthoritySnapshot> snapshots = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            snapshots.add(createActiveActor(repo, rid, owner, "actor-" + i));
        }
        provider.resetCounts();

        var mutated = new AtomicBoolean(false);
        provider.beforeWrite =
                req -> {
                    if (!mutated.compareAndSet(false, true)) return;
                    String key = ZLinkAuthorityKeyCodec.actor("actor-6");
                    repo.compareExchange(
                                    key,
                                    new ZLinkAuthorityExpectFound(snapshots.get(6).storeVersion()),
                                    new ZLinkAuthorityPut(
                                            new ZLinkActorAuthorityPayloadCodec()
                                                    .encode(
                                                            ZLinkActorAuthorityPayloadCodec.State
                                                                    .READY,
                                                            "player",
                                                            "actor-6",
                                                            "entry-" + rid.toHex(),
                                                            1,
                                                            ZLinkSpotKind.ENTRY.value(),
                                                            owner.ownerId(),
                                                            owner.leaseGeneration(),
                                                            "game",
                                                            rid,
                                                            1L)),
                                    () -> false)
                            .toCompletableFuture()
                            .join();
                };

        long removed = repo.removeAllByOwner(owner).toCompletableFuture().get();
        assertEquals(9L, removed);
        assertInstanceOf(
                ZLinkAuthoritySnapshot.class,
                repo.read(ZLinkAuthorityKeyCodec.actor("actor-6"), () -> false)
                        .toCompletableFuture()
                        .get());
        for (int i = 0; i < 10; i++) {
            if (i == 6) continue;
            assertInstanceOf(
                    ZLinkAuthorityMissing.class,
                    repo.read(ZLinkAuthorityKeyCodec.actor("actor-" + i), () -> false)
                            .toCompletableFuture()
                            .get());
        }
        var nodes =
                repo.listMeshNodes("game", ZLinkPageRequest.firstPage())
                        .toCompletableFuture()
                        .get();
        assertEquals(1, nodes.items().getFirst().capacity().actors().active());
    }

    @Test
    void stopsImmediatelyWhenOwnerLeaseInvalidOnConflict() throws Exception {
        var provider = new RecordingProvider();
        var repo = new ZLinkProviderLocationRepository(provider);
        var rid = RoutingId.from(new byte[] {0x03});
        var owner = setupOwnerAndNode(repo, "owner-lost", rid, 100);

        for (int i = 0; i < 10; i++) {
            createActiveActor(repo, rid, owner, "actor-" + i);
        }
        provider.resetCounts();

        var released = new AtomicBoolean(false);
        provider.beforeWrite =
                req -> {
                    if (!released.compareAndSet(false, true)) return;
                    repo.releaseOwnerLease(owner).toCompletableFuture().join();
                };

        long removed = repo.removeAllByOwner(owner).toCompletableFuture().get();
        assertEquals(0L, removed);
        long authorityDeletes =
                provider.writes.stream()
                        .filter(
                                w ->
                                        w.mutations().stream()
                                                .anyMatch(
                                                        m ->
                                                                m instanceof ZLinkStoreDelete d
                                                                        && d.key()
                                                                                .value()
                                                                                .startsWith(
                                                                                        "authority\0")))
                        .count();
        assertEquals(1L, authorityDeletes, "must not bisect after owner lease is invalid");
    }

    @Test
    void stopsBeforeNewStoreCallsWhenCancelled() throws Exception {
        var provider = new RecordingProvider();
        var repo = new ZLinkProviderLocationRepository(provider);
        var rid = RoutingId.from(new byte[] {0x04});
        var owner = setupOwnerAndNode(repo, "owner-cancel", rid, 1000);

        for (int i = 0; i < 515; i++) {
            createActiveActor(repo, rid, owner, String.format("actor-%04d", i));
        }
        provider.resetCounts();

        var pre =
                assertThrows(
                        CompletionException.class,
                        () ->
                                repo.removeAllByOwner(owner, () -> true)
                                        .toCompletableFuture()
                                        .join());
        assertInstanceOf(TimeoutException.class, pre.getCause());
        assertEquals(0, provider.scans.size());
        assertEquals(0, provider.writes.size());

        var cancelAfterFirst = new AtomicBoolean(false);
        provider.afterWrite =
                (req, res) -> {
                    cancelAfterFirst.set(true);
                    return CompletableFuture.completedFuture(res);
                };
        var mid =
                assertThrows(
                        CompletionException.class,
                        () ->
                                repo.removeAllByOwner(owner, cancelAfterFirst::get)
                                        .toCompletableFuture()
                                        .join());
        assertInstanceOf(TimeoutException.class, mid.getCause());
        assertEquals(
                1, provider.writes.size(), "must not start second batch write after cancellation");
    }

    @Test
    void deletesNonIsolatedRowsWhenOneRowInBatchIsIsolated() throws Exception {
        var provider = new RecordingProvider();
        var repo = new ZLinkProviderLocationRepository(provider);
        var rid = RoutingId.from(new byte[] {0x05});
        var owner = setupOwnerAndNode(repo, "owner-iso", rid, 100);

        for (int i = 0; i < 10; i++) {
            createActiveActor(repo, rid, owner, "actor-" + i);
        }
        var iso = new ZLinkAuthorityIsolation(provider);
        String isolatedKey = ZLinkAuthorityKeyCodec.actor("actor-4");
        var raw =
                provider.read(ZLinkOpaqueRecordKey.of("authority", "actor", "actor-4"), () -> false)
                        .toCompletableFuture()
                        .get();
        assertTrue(
                iso.isolate(isolatedKey, ((ZLinkStoreReadFound) raw).value(), () -> false)
                        .toCompletableFuture()
                        .get());
        provider.resetCounts();

        long removed = repo.removeAllByOwner(owner).toCompletableFuture().get();
        assertEquals(9L, removed);
        var nodes =
                repo.listMeshNodes("game", ZLinkPageRequest.firstPage())
                        .toCompletableFuture()
                        .get();
        assertEquals(1, nodes.items().getFirst().capacity().actors().active());
    }

    @Test
    void lostResponseDoesNotDoubleDecrementCapacityOnRetry() throws Exception {
        var provider = new RecordingProvider();
        var repo = new ZLinkProviderLocationRepository(provider);
        var rid = RoutingId.from(new byte[] {0x06});
        var owner = setupOwnerAndNode(repo, "owner-lost-resp", rid, 100);

        for (int i = 0; i < 5; i++) {
            createActiveActor(repo, rid, owner, "actor-" + i);
        }
        provider.resetCounts();

        var captured = new AtomicReference<ZLinkStoreWriteRequest>();
        var dropped = new AtomicBoolean(false);
        provider.afterWrite =
                (req, res) -> {
                    if (dropped.compareAndSet(false, true)) {
                        captured.set(req);
                        return CompletableFuture.failedFuture(
                                new ZLinkFrameworkException(
                                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                                        "simulated lost response"));
                    }
                    return CompletableFuture.completedFuture(res);
                };

        var err =
                assertThrows(
                        CompletionException.class,
                        () -> repo.removeAllByOwner(owner).toCompletableFuture().join());
        assertInstanceOf(ZLinkFrameworkException.class, err.getCause());
        assertEquals(
                ZLinkFrameworkErrorKind.UNAVAILABLE,
                ((ZLinkFrameworkException) err.getCause()).kind());

        provider.afterWrite = null;
        var replay = provider.write(captured.get(), () -> false).toCompletableFuture().get();
        assertInstanceOf(ZLinkStoreWriteConflict.class, replay);

        long retryRemoved = repo.removeAllByOwner(owner).toCompletableFuture().get();
        assertEquals(0L, retryRemoved);
        var nodes =
                repo.listMeshNodes("game", ZLinkPageRequest.firstPage())
                        .toCompletableFuture()
                        .get();
        assertEquals(0, nodes.items().getFirst().capacity().actors().active());
    }

    @Test
    void splitsBatchBeforeExceeding2048UniqueKeysIncludingFenceKey() throws Exception {
        var provider = new RecordingProvider();
        var repo = new ZLinkProviderLocationRepository(provider);
        var claimed =
                assertInstanceOf(
                        ZLinkOwnerLeaseClaimed.class,
                        repo.claimOwnerLease("owner-keys", Duration.ofSeconds(60))
                                .toCompletableFuture()
                                .get());
        var owner = claimed.token();
        // Verify batch planner stays within 2048 unique keys (including fence key) and 4 MiB.
        var rid = RoutingId.from(new byte[] {0x07});
        var desc = descriptor(rid, 1000, owner);
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                repo.updateMeshNode(desc, ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());
        for (int i = 0; i < 600; i++) {
            createActiveActor(repo, rid, owner, String.format("k-%04d", i));
        }
        provider.resetCounts();

        long removed = repo.removeAllByOwner(owner).toCompletableFuture().get();
        assertEquals(600L, removed);
        assertEquals(2, provider.writes.size());
        for (var w : provider.writes) {
            assertEquals(
                    ZLinkLocationStoreLimits.BatchLimit.WITHIN_LIMITS,
                    ZLinkLocationStoreLimits.batchLimit(w));
        }
    }

    @Test
    void keepsReservedPathIntactAndLeavesOtherOwnersUntouched() throws Exception {
        var provider = new RecordingProvider();
        var repo = new ZLinkProviderLocationRepository(provider);
        var ridA = RoutingId.from(new byte[] {0x08});
        var ridB = RoutingId.from(new byte[] {0x09});
        var ownerA = setupOwnerAndNode(repo, "owner-mix-a", ridA, 100);
        var ownerB = setupOwnerAndNode(repo, "owner-mix-b", ridB, 100);

        for (int i = 0; i < 3; i++) {
            createActiveActor(repo, ridA, ownerA, "actor-a-" + i);
        }
        String resKey = ZLinkAuthorityKeyCodec.actor("actor-a-reserved");
        var req =
                new ZLinkObjectReservationRequest(
                        ZLinkPlacementObjectKind.ACTOR,
                        resKey,
                        "player",
                        new ZLinkCreationOperationIdentity(
                                ridA, 1L, 1, Math.abs(resKey.hashCode()) + 1L),
                        new ZLinkMeshNodeDescriptorKey("game", ridA),
                        1L,
                        ownerA,
                        new ZLinkActorAuthorityPayloadCodec()
                                .encode(
                                        ZLinkActorAuthorityPayloadCodec.State.CREATING,
                                        "player",
                                        "actor-a-reserved",
                                        "entry-" + ridA.toHex(),
                                        1,
                                        ZLinkSpotKind.ENTRY.value(),
                                        ownerA.ownerId(),
                                        ownerA.leaseGeneration(),
                                        "game",
                                        ridA,
                                        1L),
                        ZLinkPlacementCapacityBundle.actor(1));
        assertInstanceOf(
                ZLinkObjectReserved.class,
                repo.reserve(req, () -> false).toCompletableFuture().get());
        createActiveActor(repo, ridB, ownerB, "actor-b-0");
        provider.resetCounts();

        long removed = repo.removeAllByOwner(ownerA).toCompletableFuture().get();
        assertEquals(4L, removed);
        assertInstanceOf(
                ZLinkAuthoritySnapshot.class,
                repo.read(ZLinkAuthorityKeyCodec.actor("actor-b-0"), () -> false)
                        .toCompletableFuture()
                        .get());
        var nodes =
                repo.listMeshNodes("game", ZLinkPageRequest.firstPage())
                        .toCompletableFuture()
                        .get();
        var nodeA =
                nodes.items().stream().filter(n -> n.rid().equals(ridA)).findFirst().orElseThrow();
        assertEquals(0, nodeA.capacity().actors().active());
        assertEquals(0, nodeA.capacity().actors().reserved());
    }
}
