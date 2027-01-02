package systems.zlink.framework.runtime.internal.locations;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.runtime.internal.locations.ZLinkAggregateCommitTestFixture.withPreparedAttempt;
import static systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshotFixture.authoritySnapshot;

import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locationprovider.ZLinkStoreDelete;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStoreMissingCondition;
import systems.zlink.framework.locationprovider.ZLinkStoreMutation;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreReadFound;
import systems.zlink.framework.locationprovider.ZLinkStoreReadMissing;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanPageResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreValue;
import systems.zlink.framework.locationprovider.ZLinkStoreValueCondition;
import systems.zlink.framework.locationprovider.ZLinkStoreVersionCondition;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteApplied;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteConflict;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.locations.ZLinkActivationConcurrency;
import systems.zlink.framework.locations.ZLinkCapacityUsage;
import systems.zlink.framework.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.locations.ZLinkObjectCapability;
import systems.zlink.framework.locations.ZLinkObjectMaintenancePolicyKind;
import systems.zlink.framework.locations.ZLinkPlacementCapacity;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.locations.ZLinkRelocationReplyRow.State;
import systems.zlink.framework.runtime.internal.service.ZLinkRelocationStreamFixture;
import systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec;
import systems.zlink.framework.testing.ZLinkMonotonicClock;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

final class ZLinkProviderAuthorityRepositoryTest {
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void unreadableAuthorityBlocksReadsAndDeletion(boolean corruptPayload) {
        var fixture = new ZLinkProviderCreationTerminalTest.Fixture();
        var provider = fixture.provider;
        var repository = new ZLinkProviderAuthorityRepository(provider);
        assertInstanceOf(
                ZLinkAuthoritySnapshot.class,
                repository
                        .read(fixture.reservation.authorityKey(), () -> false)
                        .toCompletableFuture()
                        .join());
        assertTrue(provider.writes.isEmpty());
        var allocation =
                new ZLinkPlacementAllocation(
                        ZLinkPlacementAllocationState.ACTIVE,
                        ZLinkPlacementObjectKind.ACTOR,
                        "Player",
                        new ZLinkMeshNodeDescriptorKey("game", RoutingId.from("node")),
                        1,
                        ZLinkPlacementCapacityBundle.actor(1));
        byte[] original =
                corruptPayload
                        ? ZLinkProviderAuthorityRepository.encode(
                                new ZLinkProviderAuthorityRepository.AuthorityRecord(
                                        new byte[] {0x5a, 0x4c, 0x41, 0x55, 1},
                                        1,
                                        1,
                                        "owner",
                                        1,
                                        allocation,
                                        Optional.empty()))
                        : new byte[] {'{'};

        // Two IDs share the domain revision and each has its own marker (§3.5).
        var first = assertIsolation(provider, repository, "broken-actor", original);
        var second = assertIsolation(provider, repository, "another-actor", original);
        for (var batch : List.of(first, second)) {
            var other = batch == first ? second : first;
            var otherKeys = other.mutations().stream().map(ZLinkStoreMutation::key).toList();
            var markers =
                    batch.mutations().stream()
                            .map(ZLinkStoreMutation::key)
                            .filter(key -> !otherKeys.contains(key))
                            .toList();
            assertEquals(1, markers.size());
            var missing = new ZLinkStoreMissingCondition(markers.getFirst());
            assertTrue(batch.conditions().contains(missing));
        }
    }

    private static ZLinkStoreWriteRequest assertIsolation(
            ZLinkProviderCreationTerminalTest.RecordingProvider provider,
            ZLinkProviderAuthorityRepository repository,
            String id,
            byte[] original) {
        String authorityKey = ZLinkAuthorityKeyCodec.actor(id);
        var key = ZLinkAuthorityKeyCodec.storeKey(authorityKey);
        provider.delegate
                .write(
                        new ZLinkStoreWriteRequest(
                                List.of(), List.of(new ZLinkStorePut(key, original, null))),
                        () -> false)
                .toCompletableFuture()
                .join();
        var before = storedValue(provider, key);
        provider.writes.clear();
        assertUnreadable(id, repository.read(authorityKey, () -> false));
        assertEquals(2, provider.writes.size(), "isolate once, then record the commit time");
        var stamp = provider.writes.getLast();
        assertEquals(1, stamp.conditions().size());
        assertEquals(1, stamp.mutations().size());
        var marker = ZLinkOpaqueRecordKey.of("authority-isolation", "actor", id);
        assertEquals(
                marker,
                assertInstanceOf(ZLinkStoreVersionCondition.class, stamp.conditions().getFirst())
                        .key());
        assertEquals(
                marker, assertInstanceOf(ZLinkStorePut.class, stamp.mutations().getFirst()).key());
        var batch = provider.writes.getFirst();
        var expected = new ZLinkStoreVersionCondition(key, before.version());
        assertTrue(batch.conditions().contains(expected));
        var keys = batch.mutations().stream().map(ZLinkStoreMutation::key).toList();
        assertEquals(2, keys.size());
        assertFalse(keys.contains(key));
        var versions = keys.stream().map(k -> storedValue(provider, k).version()).toList();

        assertUnreadable(id, repository.read(authorityKey, () -> false));
        assertUnreadable(
                id,
                repository.compareExchange(
                        authorityKey,
                        new ZLinkAuthorityExpectFound(before.version().value()),
                        new ZLinkAuthorityDelete(),
                        () -> false));
        assertEquals(versions, keys.stream().map(k -> storedValue(provider, k).version()).toList());
        var after = storedValue(provider, key);
        assertEquals(before.version(), after.version());
        assertArrayEquals(original, after.bytes());
        return batch;
    }

    private static ZLinkStoreValue storedValue(ZLinkLocationStore provider, ZLinkStoreKey key) {
        return assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        provider.read(key, () -> false).toCompletableFuture().join())
                .value();
    }

    private static void assertUnreadable(String id, CompletionStage<?> attempt) {
        var completion =
                assertThrows(
                        java.util.concurrent.CompletionException.class,
                        attempt.toCompletableFuture()::join);
        var failure = assertInstanceOf(ZLinkFrameworkException.class, completion.getCause());
        assertEquals(ZLinkFrameworkErrorKind.DATA_LOST, failure.kind());
        assertTrue(failure.getMessage().contains(id));
        assertTrue(failure.getMessage().contains("storeKey="));
    }

    @Test
    void discardedUserSpotSkipsAnUndecodableActorScanKey() {
        var provider =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                        .createEmpty();
        var owners = new ZLinkProviderOwnerLeaseRepository(provider);
        var owner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                owners.claim("spot-owner", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .join())
                        .token();
        var descriptors = new ZLinkProviderDescriptorRepository(provider);
        var descriptor = capacityDescriptor(owner);
        descriptors
                .updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .join();
        var repository = new ZLinkProviderAuthorityRepository(provider, descriptors);
        var key = ZLinkAuthorityKeyCodec.spot("membership-evidence");
        var reservation =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                repository
                                        .reserve(
                                                capacityRequest(key, descriptor, owner),
                                                () -> false)
                                        .toCompletableFuture()
                                        .join())
                        .reservation();
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                repository
                        .commit(
                                reservation,
                                roomPayload(
                                        reservation, ZLinkServiceAuthorityPayloadCodec.State.READY),
                                null,
                                () -> false)
                        .toCompletableFuture()
                        .join());
        var snapshot =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        repository.read(key, () -> false).toCompletableFuture().join());
        var malformed = new ZLinkStoreKey("authority\0actor\0");
        byte[] invalid = {'{'};
        provider.write(
                        new ZLinkStoreWriteRequest(
                                List.of(), List.of(new ZLinkStorePut(malformed, invalid, null))),
                        () -> false)
                .toCompletableFuture()
                .join();
        var before =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        provider.read(malformed, () -> false).toCompletableFuture().join());

        assertTrue(
                repository
                        .cleanupDiscarded(key, snapshot, owner, () -> false)
                        .toCompletableFuture()
                        .join());

        var after =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        provider.read(malformed, () -> false).toCompletableFuture().join());
        assertEquals(before.value().version(), after.value().version());
        assertArrayEquals(invalid, after.value().bytes());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void discardedUserSpotRequiresCompleteActorMembershipEvidence(boolean corruptActor) {
        var provider =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                        .createEmpty();
        var owners = new ZLinkProviderOwnerLeaseRepository(provider);
        var owner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                owners.claim("spot-owner", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .join())
                        .token();
        var descriptors = new ZLinkProviderDescriptorRepository(provider);
        var descriptor = capacityDescriptor(owner);
        descriptors
                .updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .join();
        var repository = new ZLinkProviderAuthorityRepository(provider, descriptors);
        var key = ZLinkAuthorityKeyCodec.spot("membership-evidence");
        var reservation =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                repository
                                        .reserve(
                                                capacityRequest(key, descriptor, owner),
                                                () -> false)
                                        .toCompletableFuture()
                                        .join())
                        .reservation();
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                repository
                        .commit(
                                reservation,
                                roomPayload(
                                        reservation, ZLinkServiceAuthorityPayloadCodec.State.READY),
                                null,
                                () -> false)
                        .toCompletableFuture()
                        .join());
        var snapshot =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        repository.read(key, () -> false).toCompletableFuture().join());

        if (!corruptActor) {
            assertTrue(
                    repository
                            .cleanupDiscarded(key, snapshot, owner, () -> false)
                            .toCompletableFuture()
                            .join());
            assertInstanceOf(
                    ZLinkAuthorityMissing.class,
                    repository.read(key, () -> false).toCompletableFuture().join());
            return;
        }

        var actorKey =
                ZLinkAuthorityKeyCodec.storeKey(ZLinkAuthorityKeyCodec.actor("unreadable-member"));
        byte[] invalid = {'{'};
        provider.write(
                        new ZLinkStoreWriteRequest(
                                List.of(), List.of(new ZLinkStorePut(actorKey, invalid, null))),
                        () -> false)
                .toCompletableFuture()
                .join();
        var actorBefore =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        provider.read(actorKey, () -> false).toCompletableFuture().join());
        var failure =
                assertThrows(
                        java.util.concurrent.CompletionException.class,
                        () ->
                                repository
                                        .cleanupDiscarded(key, snapshot, owner, () -> false)
                                        .toCompletableFuture()
                                        .join());
        var dataLost = assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
        assertEquals(ZLinkFrameworkErrorKind.DATA_LOST, dataLost.kind());
        assertTrue(dataLost.getMessage().contains("unreadable-member"));
        var spotAfter =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        repository.read(key, () -> false).toCompletableFuture().join());
        assertEquals(snapshot.storeVersion(), spotAfter.storeVersion());
        assertArrayEquals(snapshot.payload(), spotAfter.payload());
        var actorAfter =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        provider.read(actorKey, () -> false).toCompletableFuture().join());
        assertEquals(actorBefore.value().version(), actorAfter.value().version());
        assertArrayEquals(invalid, actorAfter.value().bytes());
    }

    @Test
    void authorityScansContinuePastUnreadableRows() throws Exception {
        var provider = seedReadyAuthorities(1, "scan-ready-");
        var repository = new ZLinkProviderAuthorityRepository(provider);
        String healthy = ZLinkAuthorityKeyCodec.actor("scan-ready-0");
        var corrupt = ZLinkAuthorityKeyCodec.storeKey(ZLinkAuthorityKeyCodec.actor("broken-actor"));
        var open = (ZLinkStoreCancellation) () -> false;
        byte[] invalid = {'{'};
        provider.write(
                        new ZLinkStoreWriteRequest(
                                List.of(), List.of(new ZLinkStorePut(corrupt, invalid, null))),
                        open)
                .toCompletableFuture()
                .join();
        var before =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        provider.read(corrupt, open).toCompletableFuture().join());

        var fence =
                new ZLinkAggregateFence(UUID.fromString("0f1e2d3c-4b5a-4968-8778-a1b2c3d4e5f6"), 7);
        assertAll(
                () -> {
                    var page =
                            assertInstanceOf(
                                    ZLinkAuthorityPage.class,
                                    repository
                                            .list("zla1:a:", Optional.empty(), 10, () -> false)
                                            .toCompletableFuture()
                                            .join());
                    assertEquals(1, page.items().size());
                    assertEquals(healthy, page.items().getFirst().key());
                },
                () ->
                        assertEquals(
                                ZLinkAggregateAbortResult.ALREADY_ABORTED,
                                repository
                                        .abortAggregate(fence, () -> false)
                                        .toCompletableFuture()
                                        .join()),
                () ->
                        assertEquals(
                                1L,
                                repository
                                        .removeAllByOwner(
                                                new ZLinkLocationOwnerToken("idle-owner", 1))
                                        .toCompletableFuture()
                                        .join()));
        assertInstanceOf(
                ZLinkAuthorityMissing.class,
                repository.read(healthy, () -> false).toCompletableFuture().join());

        var after =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        provider.read(corrupt, open).toCompletableFuture().join());
        assertEquals(before.value().version(), after.value().version());
        assertArrayEquals(invalid, after.value().bytes());
    }

    @Test
    void authorityWithoutOwnerIsDataLostAndCannotBeDeleted() throws Exception {
        String id = "missing-owner-0";
        var provider = seedReadyAuthorities(1, "missing-owner-");
        var repository = new ZLinkProviderAuthorityRepository(provider);
        String authorityKey = ZLinkAuthorityKeyCodec.actor(id);
        var key = ZLinkAuthorityKeyCodec.storeKey(authorityKey);
        var open = (ZLinkStoreCancellation) () -> false;
        var valid =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        provider.read(key, open).toCompletableFuture().join());
        var json = new com.fasterxml.jackson.databind.ObjectMapper();
        var row =
                (com.fasterxml.jackson.databind.node.ObjectNode)
                        json.readTree(valid.value().bytes());
        row.remove("ownerId");
        byte[] original = json.writeValueAsBytes(row);
        provider.write(
                        new ZLinkStoreWriteRequest(
                                List.of(), List.of(new ZLinkStorePut(key, original, null))),
                        open)
                .toCompletableFuture()
                .join();
        var damaged =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        provider.read(key, open).toCompletableFuture().join());

        var readFailure =
                assertThrows(
                        java.util.concurrent.CompletionException.class,
                        () ->
                                repository
                                        .read(authorityKey, () -> false)
                                        .toCompletableFuture()
                                        .join());
        var deletionFailure =
                assertThrows(
                        java.util.concurrent.CompletionException.class,
                        () ->
                                repository
                                        .compareExchange(
                                                authorityKey,
                                                new ZLinkAuthorityExpectFound(
                                                        damaged.value().version().value()),
                                                new ZLinkAuthorityDelete(),
                                                () -> false)
                                        .toCompletableFuture()
                                        .join());
        for (var result : List.of(readFailure, deletionFailure)) {
            var failure = assertInstanceOf(ZLinkFrameworkException.class, result.getCause());
            assertEquals(ZLinkFrameworkErrorKind.DATA_LOST, failure.kind());
            assertTrue(failure.getMessage().contains(id));
        }
        var after =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        provider.read(key, open).toCompletableFuture().join());
        assertEquals(damaged.value().version(), after.value().version());
        assertArrayEquals(original, after.value().bytes());
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(ints = {0, 32, 2048})
    void idleAuthorityReadsDoNotScaleAfterStartupRecovery(int count) throws Exception {
        var provider = seedReadyAuthorities(count, "idle-");
        var reads = new AtomicLong();
        var allReads = new AtomicLong();
        var scans = new AtomicLong();
        var rows = new AtomicLong();
        ZLinkLocationStore counted =
                new ZLinkLocationStore() {
                    public CompletionStage<ZLinkStoreReadResult> read(
                            ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
                        allReads.incrementAndGet();
                        if (key.value().startsWith("authority\0")) reads.incrementAndGet();
                        return provider.read(key, cancellation);
                    }

                    public CompletionStage<ZLinkStoreWriteResult> write(
                            ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
                        return provider.write(request, cancellation);
                    }

                    public CompletionStage<ZLinkStoreScanResult> scan(
                            ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
                        boolean authority = request.prefix().startsWith("authority\0");
                        if (authority) scans.incrementAndGet();
                        return provider.scan(request, cancellation)
                                .thenApply(
                                        result -> {
                                            if (authority
                                                    && result
                                                            instanceof
                                                            ZLinkStoreScanPageResult page)
                                                rows.addAndGet(page.value().items().size());
                                            return result;
                                        });
                    }
                };
        var options =
                new systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions();
        options.addLocationStore(counted);
        options.configureLocations().setPollingInterval(Duration.ofMillis(20));
        options.addRouteMesh("idle")
                .listen("inproc://idle-" + UUID.randomUUID())
                .objects()
                .client();
        try (var host =
                systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.start(
                        options)) {
            systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.startupCompletion(
                            host)
                    .toCompletableFuture()
                    .get(5, java.util.concurrent.TimeUnit.SECONDS);
            long initialScans = scans.get(),
                    initialRows = rows.get(),
                    initialReads = reads.get(),
                    initialAll = allReads.get();
            assertTrue(initialScans > 0, "startup recovery must scan the real provider");
            Thread.sleep(250);
            System.out.printf(
                    "idle N=%d scans=%d rows=%d authorityReads=%d allReads=%d%n",
                    count,
                    scans.get() - initialScans,
                    rows.get() - initialRows,
                    reads.get() - initialReads,
                    allReads.get() - initialAll);
            assertEquals(0, scans.get() - initialScans, "idle authority scans");
            assertEquals(0, rows.get() - initialRows, "idle authority rows");
            assertEquals(0, reads.get() - initialReads, "idle authority exact reads");
        }
    }

    private static ZLinkInMemoryLocationStore seedReadyAuthorities(int count, String idPrefix)
            throws Exception {
        var provider =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                        .createEmpty();
        var repository = new ZLinkProviderLocationRepository(provider);
        var owner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                repository
                                        .claimOwnerLease("idle-owner", Duration.ofHours(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var capabilities = new ArrayList<ZLinkObjectCapability>();
        for (var kind :
                List.of(
                        ZLinkPlacementObjectKind.ACTOR,
                        ZLinkPlacementObjectKind.USER_SPOT,
                        ZLinkPlacementObjectKind.INSTANCE_SPOT)) {
            capabilities.add(
                    new ZLinkObjectCapability(
                            kind, "room", ZLinkObjectMaintenancePolicyKind.DISABLED, false, 0));
        }
        var descriptor =
                capacityDescriptor(
                        owner, "idle", RoutingId.from("idle-remote"), 4096, capabilities);
        repository
                .updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get();
        var codec =
                new systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec();
        for (int i = 0; i < count; i++) {
            var kind =
                    i % 3 == 0
                            ? ZLinkPlacementObjectKind.ACTOR
                            : i % 3 == 1
                                    ? ZLinkPlacementObjectKind.USER_SPOT
                                    : ZLinkPlacementObjectKind.INSTANCE_SPOT;
            String id = idPrefix + i;
            String key =
                    kind == ZLinkPlacementObjectKind.ACTOR
                            ? ZLinkAuthorityKeyCodec.actor(id)
                            : ZLinkAuthorityKeyCodec.spot(id);
            byte[] creating = seedPayload(kind, id, descriptor, owner, codec, false);
            var request =
                    new ZLinkObjectReservationRequest(
                            kind,
                            key,
                            "room",
                            systems.zlink.framework.testing.ZLinkTestCreationOperations.forKind(
                                    kind),
                            new ZLinkMeshNodeDescriptorKey(descriptor.meshName(), descriptor.rid()),
                            1,
                            owner,
                            creating,
                            kind == ZLinkPlacementObjectKind.ACTOR
                                    ? ZLinkPlacementCapacityBundle.actor(1)
                                    : ZLinkPlacementCapacityBundle.spot(kind, "room", 1));
            var reservation =
                    assertInstanceOf(
                                    ZLinkObjectReserved.class,
                                    repository
                                            .reserve(request, () -> false)
                                            .toCompletableFuture()
                                            .get())
                            .reservation();
            byte[] payload = seedPayload(kind, id, descriptor, owner, codec, true);
            assertEquals(
                    ZLinkObjectCommitResult.COMMITTED,
                    repository
                            .commit(reservation, payload, null, () -> false)
                            .toCompletableFuture()
                            .get());
        }
        return provider;
    }

    private static byte[] seedPayload(
            ZLinkPlacementObjectKind kind,
            String id,
            ZLinkMeshNodeDescriptor descriptor,
            ZLinkLocationOwnerToken owner,
            ZLinkServiceAuthorityPayloadCodec codec,
            boolean ready) {
        if (kind == ZLinkPlacementObjectKind.ACTOR) {
            return new ZLinkActorAuthorityPayloadCodec()
                    .encode(
                            ready
                                    ? ZLinkActorAuthorityPayloadCodec.State.READY
                                    : ZLinkActorAuthorityPayloadCodec.State.CREATING,
                            "room",
                            id,
                            descriptor.entrySpotId().orElseThrow(),
                            1,
                            1,
                            owner.ownerId(),
                            owner.leaseGeneration(),
                            "idle",
                            descriptor.rid(),
                            1);
        }
        var state =
                ready
                        ? ZLinkServiceAuthorityPayloadCodec.State.READY
                        : ZLinkServiceAuthorityPayloadCodec.State.CREATING;
        return kind == ZLinkPlacementObjectKind.USER_SPOT
                ? codec.encodeUser(
                        state,
                        "room",
                        id,
                        owner.ownerId(),
                        owner.leaseGeneration(),
                        "idle",
                        descriptor.rid(),
                        1)
                : codec.encodeInstance(
                        state,
                        "room",
                        id,
                        owner.ownerId(),
                        owner.leaseGeneration(),
                        "idle",
                        descriptor.rid(),
                        1);
    }

    @Test
    void markerMaterializationAndCommitPreserveRelocationFence() throws Exception {
        var id = java.util.UUID.fromString("0f1e2d3c-4b5a-4968-8778-a1b2c3d4e5f6");
        var fixture = preparedFixture(1, id, 7);
        var json = new com.fasterxml.jackson.databind.ObjectMapper();
        com.fasterxml.jackson.databind.JsonNode golden;
        try (var input =
                getClass().getResourceAsStream("/authority-aggregate-relocation-v2.json")) {
            golden = json.readTree(input).path("cases");
        }
        var value =
                java.util.stream.StreamSupport.stream(golden.spliterator(), false)
                        .filter(
                                vector ->
                                        vector.path("name")
                                                .asText()
                                                .equals("relocation-only-prepared"))
                        .findFirst()
                        .orElseThrow()
                        .path("aggregate")
                        .path("relocation");
        var relocation = new ZLinkAuthorityRelocation(value).phase("prepared");
        var participant = fixture.request().participants().getFirst();
        var before =
                (ZLinkAuthoritySnapshot)
                        fixture.repository()
                                .read(participant.authorityKey(), () -> false)
                                .toCompletableFuture()
                                .join();
        var stored =
                assertInstanceOf(
                        ZLinkAuthorityStored.class,
                        fixture.repository()
                                .compareExchange(
                                        participant.authorityKey(),
                                        new ZLinkAuthorityExpectFound(before.storeVersion()),
                                        ZLinkAuthorityPut.relocation(before.payload(), relocation),
                                        () -> false)
                                .toCompletableFuture()
                                .join());
        var request =
                new ZLinkAggregatePrepareRequest(
                        id,
                        7,
                        List.of(
                                new ZLinkAggregateParticipant(
                                        participant.authorityKey(),
                                        participant.objectGeneration(),
                                        participant.sourceAuthorityOwnerGeneration(),
                                        stored.storeVersion(),
                                        participant.ownerTransition(),
                                        participant.authorityPayload(),
                                        participant.membershipMutation())),
                        fixture.request().targetDescriptor(),
                        fixture.request().targetDescriptorLifecycleGeneration(),
                        fixture.request().capacityBundle(),
                        fixture.request().targetOwner());
        assertInstanceOf(
                ZLinkAggregatePrepared.class,
                fixture.repository()
                        .prepareAggregate(request, () -> false)
                        .toCompletableFuture()
                        .join());
        var raw =
                (ZLinkStoreReadFound)
                        fixture.store()
                                .read(authorityKey(participant.authorityKey()), () -> false)
                                .toCompletableFuture()
                                .join();
        var prepared = json.readTree(raw.value().bytes());
        assertEquals(relocation.json(), prepared.path("aggregate").path("relocation"));
        assertEquals(id.toString(), prepared.path("aggregate").path("aggregateId").asText());
        assertEquals(stored.storeVersion(), prepared.path("visibleStoreVersion").asText());
        assertEquals(
                ZLinkAggregateCommitResult.COMMITTED,
                fixture.repository()
                        .commitAggregate(
                                new ZLinkAggregateFence(id, 7),
                                java.util.List.of(),
                                () -> false,
                                participant.authorityKey(),
                                Long.parseUnsignedLong(
                                        relocation.target().path("attemptGeneration").textValue()),
                                stored.storeVersion())
                        .toCompletableFuture()
                        .join());
        var committed =
                (ZLinkAuthoritySnapshot)
                        fixture.repository()
                                .read(participant.authorityKey(), () -> false)
                                .toCompletableFuture()
                                .join();
        assertEquals(relocation.phase("committed"), committed.relocation());
        assertInstanceOf(
                ZLinkAuthorityStored.class,
                fixture.repository()
                        .compareExchange(
                                participant.authorityKey(),
                                new ZLinkAuthorityExpectFound(committed.storeVersion()),
                                ZLinkAuthorityPut.relocation(committed.payload(), null),
                                () -> false)
                        .toCompletableFuture()
                        .join());
        raw =
                (ZLinkStoreReadFound)
                        fixture.store()
                                .read(authorityKey(participant.authorityKey()), () -> false)
                                .toCompletableFuture()
                                .join();
        assertFalse(json.readTree(raw.value().bytes()).has("aggregate"));
    }

    @Test
    void aggregateCommitClearsPendingCreationOnPreservedParticipant() throws Exception {
        var json = new com.fasterxml.jackson.databind.ObjectMapper();
        var seed =
                (com.fasterxml.jackson.databind.node.ObjectNode)
                        json.readTree(encodedAuthorityRecord());
        seed.putObject("pendingCreation").put("reservationId", "pending-reservation");
        var fixture =
                preparedFixture(
                        1,
                        new UUID(0, 9),
                        7,
                        ZLinkAuthorityGenerationTransition.PRESERVE,
                        json.writeValueAsBytes(seed));
        var key = fixture.request().participants().getFirst().authorityKey();
        var before =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        fixture.repository().read(key, () -> false).toCompletableFuture().join());
        assertTrue(before.pendingCreation().isPresent());

        var prepared =
                assertInstanceOf(
                        ZLinkAggregatePrepared.class,
                        fixture.repository()
                                .prepareAggregate(
                                        withPreparedAttempt(fixture.request(), before), () -> false)
                                .toCompletableFuture()
                                .join());
        assertEquals(
                ZLinkAggregateCommitResult.COMMITTED,
                fixture.repository()
                        .commitAggregate(
                                prepared.fence(),
                                List.of(),
                                () -> false,
                                key,
                                1,
                                before.storeVersion())
                        .toCompletableFuture()
                        .join());
        var committed =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        fixture.repository().read(key, () -> false).toCompletableFuture().join());
        assertTrue(committed.pendingCreation().isEmpty(), "commit must clear pending creation");
    }

    @Test
    void abortedAggregateStopsProjectingThePrePrepareVersion() throws Exception {
        var fixture = preparedFixture(1, new UUID(0, 13), 1);
        var request = fixture.request();
        var participant = request.participants().getFirst();
        assertInstanceOf(
                ZLinkAggregatePrepared.class,
                fixture.repository()
                        .prepareAggregate(request, () -> false)
                        .toCompletableFuture()
                        .join());
        var marked =
                assertInstanceOf(
                                ZLinkStoreReadFound.class,
                                fixture.store()
                                        .read(authorityKey(participant.authorityKey()), () -> false)
                                        .toCompletableFuture()
                                        .join())
                        .value();
        var prepared =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        fixture.repository()
                                .read(participant.authorityKey(), () -> false)
                                .toCompletableFuture()
                                .join());
        assertEquals(participant.expectedStoreVersion(), prepared.storeVersion());
        assertEquals(1, prepared.aggregateGeneration());

        var aggregateKey = aggregateKey(request);
        var aggregate =
                assertInstanceOf(
                                ZLinkStoreReadFound.class,
                                fixture.store()
                                        .read(aggregateKey, () -> false)
                                        .toCompletableFuture()
                                        .join())
                        .value();
        var abortedRow =
                (com.fasterxml.jackson.databind.node.ObjectNode)
                        new com.fasterxml.jackson.databind.ObjectMapper()
                                .readTree(aggregate.bytes());
        abortedRow.put("state", "aborted");
        // C++ publishes the terminal aggregate state before clearing participant markers.
        assertInstanceOf(
                ZLinkStoreWriteApplied.class,
                fixture.store()
                        .write(
                                new ZLinkStoreWriteRequest(
                                        List.of(),
                                        List.of(
                                                new ZLinkStorePut(
                                                        aggregateKey,
                                                        ZLinkAggregateInventoryStore.canonical(
                                                                abortedRow),
                                                        null))),
                                () -> false)
                        .toCompletableFuture()
                        .join());

        var aborted =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        fixture.repository()
                                .read(participant.authorityKey(), () -> false)
                                .toCompletableFuture()
                                .join());
        assertEquals(marked.version().value(), aborted.storeVersion());
        assertEquals(0, aborted.aggregateGeneration());
        assertEquals(prepared.ownerId(), aborted.ownerId());
        assertEquals(prepared.authorityOwnerGeneration(), aborted.authorityOwnerGeneration());
        assertArrayEquals(prepared.payload(), aborted.payload());
    }

    @Test
    void abortedRelocationIsUnorderedTerminalForPublishedAdvance() throws Exception {
        var id = java.util.UUID.fromString("0f1e2d3c-4b5a-4968-8778-a1b2c3d4e5f6");
        var fixture = preparedFixture(1, id, 7);
        var json = new com.fasterxml.jackson.databind.ObjectMapper();
        com.fasterxml.jackson.databind.JsonNode golden;
        try (var input =
                getClass().getResourceAsStream("/authority-aggregate-relocation-v2.json")) {
            golden = json.readTree(input).path("cases");
        }
        var value =
                java.util.stream.StreamSupport.stream(golden.spliterator(), false)
                        .filter(
                                vector ->
                                        vector.path("name")
                                                .asText()
                                                .equals("relocation-only-prepared"))
                        .findFirst()
                        .orElseThrow()
                        .path("aggregate")
                        .path("relocation");
        var withId = ((com.fasterxml.jackson.databind.node.ObjectNode) value.deepCopy());
        withId.put("relocationId", id.toString());
        var relocation = new ZLinkAuthorityRelocation(withId).phase("prepared");
        var participant = fixture.request().participants().getFirst();
        var before =
                (ZLinkAuthoritySnapshot)
                        fixture.repository()
                                .read(participant.authorityKey(), () -> false)
                                .toCompletableFuture()
                                .join();
        var stored =
                assertInstanceOf(
                        ZLinkAuthorityStored.class,
                        fixture.repository()
                                .compareExchange(
                                        participant.authorityKey(),
                                        new ZLinkAuthorityExpectFound(before.storeVersion()),
                                        ZLinkAuthorityPut.relocation(before.payload(), relocation),
                                        () -> false)
                                .toCompletableFuture()
                                .join());
        var request =
                new ZLinkAggregatePrepareRequest(
                        id,
                        7,
                        List.of(
                                new ZLinkAggregateParticipant(
                                        participant.authorityKey(),
                                        participant.objectGeneration(),
                                        participant.sourceAuthorityOwnerGeneration(),
                                        stored.storeVersion(),
                                        participant.ownerTransition(),
                                        participant.authorityPayload(),
                                        participant.membershipMutation())),
                        fixture.request().targetDescriptor(),
                        fixture.request().targetDescriptorLifecycleGeneration(),
                        fixture.request().capacityBundle(),
                        fixture.request().targetOwner());
        assertInstanceOf(
                ZLinkAggregatePrepared.class,
                fixture.repository()
                        .prepareAggregate(request, () -> false)
                        .toCompletableFuture()
                        .join());
        var raw =
                (ZLinkStoreReadFound)
                        fixture.store()
                                .read(authorityKey(participant.authorityKey()), () -> false)
                                .toCompletableFuture()
                                .join();
        var prepared = json.readTree(raw.value().bytes());
        assertEquals(relocation.json(), prepared.path("aggregate").path("relocation"));
        assertEquals(id.toString(), prepared.path("aggregate").path("aggregateId").asText());
        assertEquals(stored.storeVersion(), prepared.path("visibleStoreVersion").asText());
        assertEquals(
                ZLinkAggregateCommitResult.COMMITTED,
                fixture.repository()
                        .commitAggregate(
                                new ZLinkAggregateFence(id, 7),
                                java.util.List.of(),
                                () -> false,
                                participant.authorityKey(),
                                Long.parseUnsignedLong(
                                        relocation.target().path("attemptGeneration").textValue()),
                                stored.storeVersion())
                        .toCompletableFuture()
                        .join());
        var committed =
                (ZLinkAuthoritySnapshot)
                        fixture.repository()
                                .read(participant.authorityKey(), () -> false)
                                .toCompletableFuture()
                                .join();
        assertEquals(relocation.phase("committed"), committed.relocation());

        var aborted = relocation.phase("aborted");
        assertTrue(aborted.hasReached("aborted"));
        for (var phase : List.of("preparing", "prepared", "activated", "completed")) {
            assertFalse(aborted.hasReached(phase), phase);
        }
        assertFalse(relocation.phase("completed").hasReached("aborted"));
        // advancePublished runs after the target owner generation advanced; model that read.
        var published =
                authoritySnapshot(
                        committed.storeVersion(),
                        committed.payload(),
                        committed.objectGeneration(),
                        committed.authorityOwnerGeneration() + 1,
                        committed.ownerId(),
                        committed.ownerLeaseGeneration(),
                        committed.allocation(),
                        committed.pendingCreation(),
                        committed.storeNow(),
                        aborted,
                        committed.aggregateGeneration());
        var writes = new java.util.concurrent.atomic.AtomicInteger();
        var repository =
                (ZLinkLocationRepository)
                        java.lang.reflect.Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, args) -> {
                                    if (method.getName().equals("read"))
                                        return CompletableFuture.completedFuture(published);
                                    writes.incrementAndGet();
                                    throw new AssertionError("unexpected " + method.getName());
                                });
        var coordinator = new ZLinkAggregateRelocationCoordinator(repository, ignored -> true);
        var expected =
                List.of(
                        new ZLinkAggregateRelocationCoordinator.ExpectedParticipant(
                                participant.authorityKey(),
                                committed.objectGeneration(),
                                committed.authorityOwnerGeneration()));
        var fence = new ZLinkAggregateFence(id, 7);
        var failure =
                assertThrows(
                        java.util.concurrent.CompletionException.class,
                        () ->
                                coordinator
                                        .advancePublished(expected, fence, "activated", () -> false)
                                        .toCompletableFuture()
                                        .join());
        assertInstanceOf(IllegalStateException.class, failure.getCause());
        assertEquals("Relocation was aborted", failure.getCause().getMessage());
        coordinator
                .advancePublished(expected, fence, "aborted", () -> false)
                .toCompletableFuture()
                .join();
        assertEquals(0, writes.get());
    }

    @Test
    void sourcePhasesUseCanonicalJsonCasAndTerminalCleanup() throws Exception {
        var fixture = reincarnationFixture("json-source");
        fixture.repository()
                .commit(
                        fixture.reservation(),
                        roomPayload(
                                fixture.reservation(),
                                ZLinkServiceAuthorityPayloadCodec.State.READY),
                        null,
                        () -> false)
                .toCompletableFuture()
                .join();
        var before =
                (ZLinkAuthoritySnapshot)
                        fixture.repository()
                                .read(fixture.key(), () -> false)
                                .toCompletableFuture()
                                .join();
        var phases = new ArrayList<String>();
        var json = new com.fasterxml.jackson.databind.ObjectMapper();
        ZLinkLocationStore recording =
                new ZLinkLocationStore() {
                    public CompletionStage<ZLinkStoreReadResult> read(
                            ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
                        return fixture.provider().read(key, cancellation);
                    }

                    public CompletionStage<ZLinkStoreScanResult> scan(
                            ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
                        return fixture.provider().scan(request, cancellation);
                    }

                    public CompletionStage<ZLinkStoreWriteResult> write(
                            ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
                        assertCreatesOnlyWithLease(request, "json-source");
                        for (var mutation : request.mutations()) {
                            if (mutation instanceof ZLinkStorePut put
                                    && put.key().equals(authorityKey(fixture.key()))) {
                                try {
                                    var record = json.readTree(put.bytes());
                                    assertArrayEquals(
                                            before.payload(),
                                            java.util.Base64.getDecoder()
                                                    .decode(record.path("payload").asText()));
                                    var relocation = record.path("aggregate").path("relocation");
                                    phases.add(
                                            relocation.isMissingNode()
                                                    ? "removed"
                                                    : relocation.path("phase").asText());
                                } catch (java.io.IOException failure) {
                                    throw new IllegalStateException(failure);
                                }
                            }
                        }
                        return fixture.provider().write(request, cancellation);
                    }
                };
        var repository = new ZLinkProviderLocationRepository(recording);
        // The same host writes through this repository.
        assertInstanceOf(
                ZLinkOwnerLeaseFound.class,
                repository
                        .confirmOwnerLease(
                                "json-source", ignored -> CompletableFuture.completedFuture(null))
                        .toCompletableFuture()
                        .join());
        var coordinator = new ZLinkAggregateRelocationCoordinator(repository, ignored -> true);
        var id = java.util.UUID.fromString("0f1e2d3c-4b5a-4968-8778-a1b2c3d4e5f6");
        var participants =
                List.of(
                        new ZLinkAggregateRelocationCoordinator.ExpectedParticipant(
                                fixture.key(),
                                before.objectGeneration(),
                                before.authorityOwnerGeneration()));
        var fence = new ZLinkAggregateFence(id, 1);
        coordinator
                .prepareSource(
                        participants,
                        fixture.key(),
                        fence,
                        42,
                        ZLinkAuthoritySnapshot::payload,
                        () -> false)
                .toCompletableFuture()
                .join();
        var captured =
                coordinator
                        .captureSource(participants, fixture.key(), fence, 42, () -> false)
                        .toCompletableFuture()
                        .join();
        assertEquals(List.of("preparing", "captured"), phases);
        assertEquals(
                before.storeVersion(),
                captured.relocation().coordinator().path("expectedStoreVersion").asText());
        assertEquals("captured", captured.relocation().phase());
        assertTrue(captured.relocation().target().isNull());
        assertArrayEquals(before.payload(), captured.payload());
        assertFalse(captured.steadyReady());
        assertInstanceOf(
                ZLinkAuthorityConflict.class,
                repository
                        .compareExchange(
                                fixture.key(),
                                new ZLinkAuthorityExpectFound(before.storeVersion()),
                                ZLinkAuthorityPut.relocation(before.payload(), null),
                                () -> false)
                        .toCompletableFuture()
                        .join());
        var current =
                (ZLinkAuthoritySnapshot)
                        repository.read(fixture.key(), () -> false).toCompletableFuture().join();
        assertEquals(captured.storeVersion(), current.storeVersion());
        // A payload-only mutation retains the same durable relocation and original coordinator
        // version.
        assertInstanceOf(
                ZLinkAuthorityStored.class,
                repository
                        .compareExchange(
                                fixture.key(),
                                new ZLinkAuthorityExpectFound(current.storeVersion()),
                                new ZLinkAuthorityPut(current.payload()),
                                () -> false)
                        .toCompletableFuture()
                        .join());
        current =
                (ZLinkAuthoritySnapshot)
                        repository.read(fixture.key(), () -> false).toCompletableFuture().join();
        assertEquals(captured.relocation(), current.relocation());
        coordinator
                .abortSource(
                        participants.getFirst(),
                        new ZLinkAggregateFence(id, 1),
                        before.ownerId(),
                        before.ownerLeaseGeneration(),
                        () -> false)
                .toCompletableFuture()
                .join();
        current =
                (ZLinkAuthoritySnapshot)
                        repository.read(fixture.key(), () -> false).toCompletableFuture().join();
        assertEquals("aborted", current.relocation().phase());
        assertTrue(current.relocation().target().isNull());
        coordinator
                .clearSourceProgress(
                        participants.getFirst(),
                        fence,
                        before.ownerId(),
                        before.ownerLeaseGeneration(),
                        () -> false)
                .toCompletableFuture()
                .join();
        assertEquals(List.of("preparing", "captured", "captured", "aborted", "removed"), phases);
        current =
                (ZLinkAuthoritySnapshot)
                        repository.read(fixture.key(), () -> false).toCompletableFuture().join();
        assertEquals(null, current.relocation());
        var raw =
                (ZLinkStoreReadFound)
                        fixture.provider()
                                .read(authorityKey(fixture.key()), () -> false)
                                .toCompletableFuture()
                                .join();
        assertFalse(json.readTree(raw.value().bytes()).has("aggregate"));
    }

    /** Location runtime §6.1: a batch without a record version holds the lease of its writer. */
    private static void assertCreatesOnlyWithLease(ZLinkStoreWriteRequest request, String owner) {
        if (request.mutations().stream().noneMatch(ZLinkStorePut.class::isInstance)
                || request.conditions().stream()
                        .anyMatch(ZLinkStoreVersionCondition.class::isInstance)) return;
        assertTrue(
                request.conditions().stream()
                        .anyMatch(
                                condition ->
                                        condition instanceof ZLinkStoreValueCondition value
                                                && value.key()
                                                        .equals(
                                                                ZLinkOwnerLeaseRecordCodec.key(
                                                                        owner))),
                request::toString);
    }

    @Test
    void kindScanUsesProviderPrefixAndPreservesCanonicalOrderAcrossPages() throws Exception {
        var provider = seedReadyAuthorities(32, "idle-한글:%/😀-");
        var broad = collectAuthorities(new ZLinkProviderLocationRepository(provider), "", 3);
        assertEquals(32, broad.size());
        for (String prefix : List.of("zla1:a:", "zla1:s:")) {
            String expectedPrefix =
                    "authority\0" + (prefix.equals("zla1:a:") ? "actor\0" : "spot\0");
            var scannedRows = new AtomicLong();
            ZLinkLocationStore narrow =
                    new ZLinkLocationStore() {
                        public CompletionStage<ZLinkStoreReadResult> read(
                                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
                            return provider.read(key, cancellation);
                        }

                        public CompletionStage<ZLinkStoreWriteResult> write(
                                ZLinkStoreWriteRequest request,
                                ZLinkStoreCancellation cancellation) {
                            return provider.write(request, cancellation);
                        }

                        public CompletionStage<ZLinkStoreScanResult> scan(
                                ZLinkStoreScanRequest request,
                                ZLinkStoreCancellation cancellation) {
                            assertEquals(expectedPrefix, request.prefix());
                            return provider.scan(request, cancellation)
                                    .thenApply(
                                            result -> {
                                                if (result
                                                        instanceof ZLinkStoreScanPageResult page) {
                                                    for (var row : page.value().items())
                                                        assertTrue(
                                                                row.key()
                                                                        .value()
                                                                        .startsWith(
                                                                                expectedPrefix));
                                                    scannedRows.addAndGet(
                                                            page.value().items().size());
                                                }
                                                return result;
                                            });
                        }
                    };
            var selected =
                    collectAuthorities(new ZLinkProviderLocationRepository(narrow), prefix, 1);
            var expected = broad.stream().filter(entry -> entry.key().startsWith(prefix)).toList();
            assertEquals(
                    expected.stream().map(ZLinkAuthorityEntry::key).toList(),
                    selected.stream().map(ZLinkAuthorityEntry::key).toList());
            assertEquals(
                    expected.size(), scannedRows.get(), "provider must not scan the other kind");
            for (int i = 0; i < expected.size(); i++) {
                assertArrayEquals(
                        expected.get(i).snapshot().payload(), selected.get(i).snapshot().payload());
                assertEquals(
                        expected.get(i).snapshot().storeVersion(),
                        selected.get(i).snapshot().storeVersion());
            }
            var repository = new ZLinkProviderLocationRepository(provider);
            var first =
                    assertInstanceOf(
                            ZLinkAuthorityPage.class,
                            repository
                                    .list("", Optional.empty(), 1, () -> false)
                                    .toCompletableFuture()
                                    .get());
            assertTrue(first.nextCursor().isPresent());
            assertInstanceOf(
                    ZLinkAuthorityScanExpired.class,
                    repository
                            .list(prefix, first.nextCursor(), 1, () -> false)
                            .toCompletableFuture()
                            .get());
        }
    }

    private static List<ZLinkAuthorityEntry> collectAuthorities(
            ZLinkProviderLocationRepository repository, String prefix, int limit) throws Exception {
        var entries = new ArrayList<ZLinkAuthorityEntry>();
        Optional<ZLinkAuthorityScanCursor> cursor = Optional.empty();
        do {
            var page =
                    assertInstanceOf(
                            ZLinkAuthorityPage.class,
                            repository
                                    .list(prefix, cursor, limit, () -> false)
                                    .toCompletableFuture()
                                    .get());
            entries.addAll(page.items());
            cursor = page.nextCursor();
        } while (cursor.isPresent());
        return entries;
    }

    @Test
    void expiredReadyCommitKeepsDeadlineMeaningAndDoesNotPublish() throws Exception {
        var fixture = reincarnationFixture("expired-ready");
        var failure =
                assertThrows(
                        RuntimeException.class,
                        () ->
                                fixture.repository()
                                        .commit(
                                                fixture.reservation(),
                                                new byte[] {2},
                                                System.currentTimeMillis() - 1)
                                        .toCompletableFuture()
                                        .join());
        while (failure instanceof java.util.concurrent.CompletionException)
            failure = (RuntimeException) failure.getCause();
        assertEquals(
                systems.zlink.framework.errors.ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                assertInstanceOf(
                                systems.zlink.framework.errors.ZLinkFrameworkException.class,
                                failure)
                        .kind());
        try (var probe =
                        systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetricProbe
                                .install();
                var metrics =
                        new systems.zlink.framework.runtime.internal.metrics
                                .ZLinkInstanceSpotMetrics("deadline", "room")) {
            metrics.terminal(System.nanoTime(), failure);
            assertEquals(
                    "timed_out",
                    probe.only("zlink.instance_spot.activations").tags().get("outcome"));
        }
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                fixture.repository()
                        .commit(
                                fixture.reservation(),
                                roomPayload(
                                        fixture.reservation(),
                                        ZLinkServiceAuthorityPayloadCodec.State.READY),
                                null,
                                () -> false)
                        .toCompletableFuture()
                        .join());
    }

    @Test
    void explicitCommitCancellationRemainsCancellation() throws Exception {
        var fixture = reincarnationFixture("cancel-ready");
        assertThrows(
                java.util.concurrent.CancellationException.class,
                () ->
                        fixture.repository()
                                .commit(
                                        fixture.reservation(),
                                        roomPayload(
                                                fixture.reservation(),
                                                ZLinkServiceAuthorityPayloadCodec.State.READY),
                                        null,
                                        () -> true)
                                .toCompletableFuture()
                                .join());
    }

    @Test
    void metricsReadOnlyConfirmedCapacityAndNeverQueryTheStoreDuringCollection() throws Exception {
        var provider =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                        .createEmpty();
        var repository = new ZLinkProviderLocationRepository(provider);
        var owner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                repository
                                        .claimOwnerLease("metrics-owner", Duration.ofHours(1))
                                        .toCompletableFuture()
                                        .join())
                        .token();
        var descriptor = capacityDescriptor(owner);
        try (var observation = repository.registerCapacityObservation()) {
            repository
                    .updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                    .toCompletableFuture()
                    .join();
            String key = ZLinkAuthorityKeyCodec.spot("metrics-spot");
            var reservation =
                    assertInstanceOf(
                                    ZLinkObjectReserved.class,
                                    repository
                                            .reserve(
                                                    capacityRequest(key, descriptor, owner),
                                                    () -> false)
                                            .toCompletableFuture()
                                            .join())
                            .reservation();
            try (var metrics =
                    systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetricProbe
                            .install()) {
                repository
                        .refreshCapacityMetrics(
                                new ZLinkMeshNodeDescriptorKey(
                                        descriptor.meshName(), descriptor.rid()))
                        .toCompletableFuture()
                        .join();
                var tags = Map.of("mesh_name", "game", "capacity_scope", "spot");
                assertEquals(0, metrics.observable("zlink.object.capacity.active", tags));
                assertEquals(1, metrics.observable("zlink.object.capacity.reserved", tags));
                assertEquals(1, metrics.observable("zlink.object.capacity.limit", tags));
                // Store confirmation moves one reserved slot to the active population.
                assertEquals(
                        ZLinkObjectCommitResult.COMMITTED,
                        repository
                                .commit(
                                        reservation,
                                        new systems.zlink.framework.runtime.locations
                                                        .ZLinkServiceAuthorityPayloadCodec()
                                                .encodeUser(
                                                        systems.zlink.framework.runtime.locations
                                                                .ZLinkServiceAuthorityPayloadCodec
                                                                .State.READY,
                                                        "room",
                                                        "metrics-spot",
                                                        owner.ownerId(),
                                                        owner.leaseGeneration(),
                                                        descriptor.meshName(),
                                                        descriptor.rid(),
                                                        descriptor.lifecycleGeneration()),
                                        null,
                                        () -> false)
                                .toCompletableFuture()
                                .join());
                repository
                        .refreshCapacityMetrics(
                                new ZLinkMeshNodeDescriptorKey(
                                        descriptor.meshName(), descriptor.rid()))
                        .toCompletableFuture()
                        .join();
                assertEquals(1, metrics.observable("zlink.object.capacity.active", tags));
                assertEquals(0, metrics.observable("zlink.object.capacity.reserved", tags));
                assertInstanceOf(
                        ZLinkPlacementCapacityExhausted.class,
                        repository
                                .reserve(
                                        capacityRequest(
                                                ZLinkAuthorityKeyCodec.spot("overflow"),
                                                descriptor,
                                                owner),
                                        () -> false)
                                .toCompletableFuture()
                                .join());
                assertEquals(1, metrics.observable("zlink.object.capacity.active", tags));
                assertEquals(0, metrics.observable("zlink.object.capacity.reserved", tags));
            }
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
        "expired,false",
        "expired,true",
        "live,false",
        "live,true",
        "liveDescriptorGone,false",
        "liveDescriptorGone,true",
        "recreate,false",
        "recreate,true",
        "snapshot,false",
        "snapshot,true",
        "typeMismatch,false",
        "typeMismatch,true",
        "race,false",
        "race,true",
        "capacityRace,false",
        "relocation,false",
        "relocation,true",
        "relocationRecreate,false",
        "relocationRecreate,true"
    })
    void endedActiveActorRecreation(String scenario, boolean inMemory) throws Exception {
        var monotonicNanos = new AtomicLong();
        var provider =
                new TemporaryCommitConflictStore(
                        systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                                .createEmpty(
                                        new ZLinkMonotonicClock(
                                                java.time.Instant.parse("2026-11-06T00:00:00Z"),
                                                monotonicNanos::get)));
        var releaseWait = Duration.ofNanos(3);
        boolean testsReleaseWait =
                scenario.equals("releaseWait") || scenario.equals("releaseWaitRestart");
        ZLinkLocationRepository repository =
                inMemory
                        ? new systems.zlink.framework.runtime.locations
                                .ZLinkInMemoryLocationRepository()
                        : testsReleaseWait
                                ? new ZLinkProviderLocationRepository(
                                        provider, monotonicNanos::get, releaseWait)
                                : new ZLinkProviderLocationRepository(provider);
        var owner =
                ((ZLinkOwnerLeaseClaimed)
                                repository
                                        .claimOwnerLease("reclaim-old", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();

        var descriptor =
                actorReclaimDescriptor(owner, 1, ZLinkObjectMaintenancePolicyKind.DISABLED);
        repository
                .updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get();

        var key = ZLinkAuthorityKeyCodec.actor("reclaim-actor");
        var request =
                new ZLinkObjectReservationRequest(
                        ZLinkPlacementObjectKind.ACTOR,
                        key,
                        "player",
                        systems.zlink.framework.testing.ZLinkTestCreationOperations.next(),
                        new ZLinkMeshNodeDescriptorKey(descriptor.meshName(), descriptor.rid()),
                        descriptor.lifecycleGeneration(),
                        owner,
                        reclaimActorPayload(
                                ZLinkActorAuthorityPayloadCodec.State.CREATING,
                                "player",
                                owner,
                                descriptor),
                        ZLinkPlacementCapacityBundle.actor(1));
        var first =
                ((ZLinkObjectReserved)
                                repository
                                        .reserve(request, () -> false)
                                        .toCompletableFuture()
                                        .get())
                        .reservation();
        var terminal =
                new ZLinkCreationOperationTerminal(
                        new ZLinkCreationOperationIdentity(
                                RoutingId.from("reclaim-source"), 1, 1, 1),
                        first,
                        ZLinkCreationTerminalState.CREATED,
                        new byte[] {1},
                        Instant.now().plusSeconds(300));
        byte[] readyPayload =
                reclaimActorPayload(
                        ZLinkActorAuthorityPayloadCodec.State.READY, "player", owner, descriptor);
        if (scenario.equals("relocation") || scenario.equals("relocationRecreate")) {
            byte[] canonical = readyPayload;
            var relocation =
                    new ZLinkAggregateRelocationCoordinator.Request(
                            new UUID(0, 9),
                            1,
                            2,
                            List.of(
                                    new ZLinkAggregateRelocationCoordinator.Participant(
                                            key,
                                            ZLinkPlacementObjectKind.ACTOR,
                                            1,
                                            1,
                                            "1",
                                            ZLinkAuthorityGenerationTransition.PRESERVE,
                                            canonical,
                                            new byte[0])),
                            ZLinkRelocationStreamFixture.receive(goldenRoot()),
                            request.targetDescriptor(),
                            1,
                            ZLinkPlacementCapacityBundle.actor(1),
                            owner,
                            "1");
            readyPayload =
                    ZLinkLegacyRelocationAuthorityFixture.publish(
                            canonical, relocation, ZLinkAuthorityGenerationTransition.PRESERVE);
            assertTrue(ZLinkCanonicalRelocationAuthorityStateCodec.decode(readyPayload) != null);
        }
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                repository
                        .commit(first, readyPayload, terminal, () -> false)
                        .toCompletableFuture()
                        .get());
        if (scenario.equals("liveDescriptorGone"))
            repository
                    .removeMeshNode(request.targetDescriptor(), owner)
                    .toCompletableFuture()
                    .get();
        if (!scenario.equals("live") && !scenario.equals("liveDescriptorGone"))
            repository.releaseOwnerLease(owner).toCompletableFuture().get();
        var newOwner =
                ((ZLinkOwnerLeaseClaimed)
                                repository
                                        .claimOwnerLease("reclaim-new", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var nextDescriptor =
                actorReclaimDescriptor(
                        newOwner,
                        2,
                        scenario.equals("recreate") || scenario.equals("relocationRecreate")
                                ? ZLinkObjectMaintenancePolicyKind.RECREATE
                                : scenario.equals("snapshot")
                                        ? ZLinkObjectMaintenancePolicyKind.SNAPSHOT
                                        : ZLinkObjectMaintenancePolicyKind.DISABLED);
        repository
                .updateMeshNode(nextDescriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get();
        var next =
                new ZLinkObjectReservationRequest(
                        ZLinkPlacementObjectKind.ACTOR,
                        key,
                        scenario.equals("typeMismatch") ? "different" : "player",
                        systems.zlink.framework.testing.ZLinkTestCreationOperations.next(),
                        new ZLinkMeshNodeDescriptorKey(
                                nextDescriptor.meshName(), nextDescriptor.rid()),
                        nextDescriptor.lifecycleGeneration(),
                        newOwner,
                        reclaimActorPayload(
                                ZLinkActorAuthorityPayloadCodec.State.CREATING,
                                scenario.equals("typeMismatch") ? "different" : "player",
                                newOwner,
                                nextDescriptor),
                        ZLinkPlacementCapacityBundle.actor(1));
        var retainedBefore = repository.read(key, () -> false).toCompletableFuture().get();
        if (testsReleaseWait) {
            ZLinkLocationRepository retryRepository = repository;
            var before = assertInstanceOf(ZLinkAuthoritySnapshot.class, retainedBefore);
            assertUnavailableReserve(retryRepository, next);
            assertEquals(
                    before.storeVersion(),
                    assertInstanceOf(
                                    ZLinkAuthoritySnapshot.class,
                                    repository.read(key, () -> false).toCompletableFuture().get())
                            .storeVersion());
            monotonicNanos.addAndGet(2);
            assertUnavailableReserve(retryRepository, next);
            if (scenario.equals("releaseWaitRestart")) {
                retryRepository =
                        new ZLinkProviderLocationRepository(
                                provider, monotonicNanos::get, releaseWait);
                assertInstanceOf(
                        ZLinkOwnerLeaseFound.class,
                        retryRepository
                                .confirmOwnerLease(
                                        newOwner.ownerId(),
                                        ignored -> CompletableFuture.completedFuture(null))
                                .toCompletableFuture()
                                .get());
                assertUnavailableReserve(retryRepository, next);
                monotonicNanos.addAndGet(3);
            } else {
                monotonicNanos.incrementAndGet();
            }
            assertInstanceOf(
                    ZLinkObjectReserved.class,
                    retryRepository.reserve(next, () -> false).toCompletableFuture().get());
            return;
        }
        if (scenario.equals("relocation") || scenario.equals("relocationRecreate")) {
            var failure =
                    inMemory
                            ? assertThrows(
                                    systems.zlink.framework.errors.ZLinkFrameworkException.class,
                                    () -> repository.reserve(next, () -> false))
                            : assertInstanceOf(
                                    systems.zlink.framework.errors.ZLinkFrameworkException.class,
                                    assertThrows(
                                                    java.util.concurrent.ExecutionException.class,
                                                    () ->
                                                            repository
                                                                    .reserve(next, () -> false)
                                                                    .toCompletableFuture()
                                                                    .get())
                                            .getCause());
            assertEquals(
                    systems.zlink.framework.errors.ZLinkFrameworkErrorKind.UNAVAILABLE,
                    failure.kind());
            var before = assertInstanceOf(ZLinkAuthoritySnapshot.class, retainedBefore);
            var after =
                    assertInstanceOf(
                            ZLinkAuthoritySnapshot.class,
                            repository.read(key, () -> false).toCompletableFuture().get());
            assertEquals(before.storeVersion(), after.storeVersion());
            assertEquals(before.objectGeneration(), after.objectGeneration());
            assertArrayEquals(readyPayload, after.payload());
        } else if (scenario.equals("capacityRace")) {
            var winner =
                    new java.util.concurrent.atomic.AtomicReference<ZLinkObjectReserveResult>();
            provider.beforeRead =
                    storeKey -> {
                        if (!storeKey.value().equals(generationKey(OBJECT_COUNTER_KEY, key)))
                            return CompletableFuture.completedFuture(null);
                        provider.beforeRead = null;
                        return repository.reserve(next, () -> false).thenAccept(winner::set);
                    };
            var loser = repository.reserve(next, () -> false).toCompletableFuture().get();
            assertInstanceOf(ZLinkObjectReserved.class, winner.get());
            assertInstanceOf(ZLinkObjectConflict.class, loser);
        } else if (scenario.equals("race")) {
            var a = repository.reserve(next, () -> false).toCompletableFuture();
            var b = repository.reserve(next, () -> false).toCompletableFuture();
            assertEquals(
                    1,
                    java.util.stream.Stream.of(a.get(), b.get())
                            .filter(ZLinkObjectReserved.class::isInstance)
                            .count());
        } else {
            var result = repository.reserve(next, () -> false).toCompletableFuture().get();
            if (scenario.equals("live") || scenario.equals("liveDescriptorGone"))
                assertInstanceOf(ZLinkObjectAlreadyExists.class, result);
            else if (scenario.equals("typeMismatch"))
                assertInstanceOf(ZLinkObjectTypeMismatch.class, result);
            else {
                var reserved = assertInstanceOf(ZLinkObjectReserved.class, result).reservation();
                assertTrue(reserved.objectGeneration() > first.objectGeneration());
                assertArrayEquals(
                        next.creatingPayload(),
                        ((ZLinkAuthoritySnapshot)
                                        repository
                                                .read(key, () -> false)
                                                .toCompletableFuture()
                                                .get())
                                .payload());
                // Location runtime §6.1: Commit answers for its own reservation only.
                assertEquals(
                        ZLinkObjectCommitResult.COMMITTED,
                        repository
                                .commit(reserved, readyPayload, () -> false)
                                .toCompletableFuture()
                                .get());
                assertEquals(
                        ZLinkObjectCommitResult.STALE,
                        repository
                                .commit(first, readyPayload, () -> false)
                                .toCompletableFuture()
                                .get());
            }
        }
    }

    private static byte[] reclaimActorPayload(
            ZLinkActorAuthorityPayloadCodec.State state,
            String type,
            ZLinkLocationOwnerToken owner,
            ZLinkMeshNodeDescriptor descriptor) {
        return new ZLinkActorAuthorityPayloadCodec()
                .encode(
                        state,
                        type,
                        "reclaim-actor",
                        "reclaim-entry",
                        1,
                        1,
                        owner.ownerId(),
                        owner.leaseGeneration(),
                        descriptor.meshName(),
                        descriptor.rid(),
                        descriptor.lifecycleGeneration());
    }

    @RepeatedTest(100)
    void endedActiveActorReleaseWaitUsesFirstObservationAndRestartsFresh() throws Exception {
        endedActiveActorRecreation("releaseWait", false);
        endedActiveActorRecreation("releaseWaitRestart", false);
    }

    private static void assertUnavailableReserve(
            ZLinkLocationRepository repository, ZLinkObjectReservationRequest request)
            throws Exception {
        var failure =
                assertThrows(
                        ExecutionException.class,
                        () -> repository.reserve(request, () -> false).toCompletableFuture().get());
        Throwable cause = failure.getCause();
        while (cause instanceof java.util.concurrent.CompletionException
                && cause.getCause() != null) cause = cause.getCause();
        var frameworkFailure =
                assertInstanceOf(
                        systems.zlink.framework.errors.ZLinkFrameworkException.class, cause);
        assertEquals(
                systems.zlink.framework.errors.ZLinkFrameworkErrorKind.UNAVAILABLE,
                frameworkFailure.kind());
    }

    private static ZLinkMeshNodeDescriptor actorReclaimDescriptor(
            ZLinkLocationOwnerToken owner,
            long generation,
            ZLinkObjectMaintenancePolicyKind policy) {
        var d = capacityDescriptor(owner);
        return new ZLinkMeshNodeDescriptor(
                d.meshName(),
                RoutingId.from("reclaim-node-" + generation),
                generation,
                d.descriptorRevision(),
                d.endpoint(),
                d.channelWeights(),
                d.applicationVersion(),
                List.of(
                        new ZLinkObjectCapability(
                                ZLinkPlacementObjectKind.ACTOR,
                                "player",
                                policy,
                                policy == ZLinkObjectMaintenancePolicyKind.SNAPSHOT,
                                0)),
                d.objectRole(),
                Optional.of("reclaim-entry-" + generation),
                d.placementWeight(),
                d.capacity(),
                d.activationConcurrency(),
                d.maintenanceWave(),
                d.state(),
                d.securityIdentity(),
                d.ownerId(),
                d.leaseGeneration(),
                d.updatedAt());
    }

    private static final String OBJECT_COUNTER_KEY = "zlink:v12:object-counter";
    private static final String AUTHORITY_OWNER_COUNTER_KEY = "zlink:v12:authority-owner-counter";

    private static String generationKey(String prefix, String authorityKey) {
        var identity = ZLinkAuthorityKeyCodec.decode(authorityKey);
        return prefix + "\0" + identity.kind() + "\0" + identity.id();
    }

    private static ZLinkStoreKey actorCapacityKey(String mesh, String rid, String state) {
        return new ZLinkStoreKey(
                "zlink:v12:capacity\0"
                        + mesh
                        + "\0"
                        + RoutingId.from(rid).toHex()
                        + "\0actors\0"
                        + state);
    }

    private static ZLinkStoreKey spotCapacityKey(String mesh, String rid, String state) {
        return new ZLinkStoreKey(
                "zlink:v12:capacity\0"
                        + mesh
                        + "\0"
                        + RoutingId.from(rid).toHex()
                        + "\0spots\0"
                        + state);
    }

    @ParameterizedTest
    @ValueSource(ints = {10, 16384})
    void deleteRebuildsDescriptorConditionAfterProviderConflict(int conflicts) throws Exception {
        var fixture = reincarnationFixture("delete-capacity-conflict");
        fixture.repository()
                .commit(
                        fixture.reservation(),
                        roomPayload(
                                fixture.reservation(),
                                ZLinkServiceAuthorityPayloadCodec.State.READY),
                        null,
                        () -> false)
                .toCompletableFuture()
                .get();
        var before =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        fixture.repository()
                                .read(fixture.key(), () -> false)
                                .toCompletableFuture()
                                .get());
        var attempts = new int[1];
        var provider =
                new ZLinkLocationStore() {
                    @Override
                    public CompletionStage<ZLinkStoreReadResult> read(
                            ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
                        return fixture.provider().read(key, cancellation);
                    }

                    @Override
                    public CompletionStage<ZLinkStoreWriteResult> write(
                            ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
                        if (request.mutations().stream()
                                .anyMatch(ZLinkStoreDelete.class::isInstance)) {
                            attempts[0]++;
                            if (attempts[0] <= conflicts) {
                                var capacityKey =
                                        ZLinkProviderDescriptorRepository.meshKey(
                                                fixture.descriptor().meshName(),
                                                fixture.descriptor().rid());
                                return read(capacityKey, cancellation)
                                        .thenCompose(
                                                read -> {
                                                    var found =
                                                            assertInstanceOf(
                                                                    ZLinkStoreReadFound.class,
                                                                    read);
                                                    return fixture.provider()
                                                            .write(
                                                                    new ZLinkStoreWriteRequest(
                                                                            List.of(),
                                                                            List.of(
                                                                                    new ZLinkStorePut(
                                                                                            capacityKey,
                                                                                            found.value()
                                                                                                    .bytes(),
                                                                                            null))),
                                                                    cancellation);
                                                })
                                        .thenCompose(
                                                ignored ->
                                                        fixture.provider()
                                                                .write(request, cancellation));
                            }
                        }
                        return fixture.provider().write(request, cancellation);
                    }

                    @Override
                    public CompletionStage<ZLinkStoreScanResult> scan(
                            ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
                        return fixture.provider().scan(request, cancellation);
                    }
                };
        assertInstanceOf(
                ZLinkAuthorityDeleted.class,
                new ZLinkProviderAuthorityRepository(provider)
                        .compareExchange(
                                fixture.key(),
                                new ZLinkAuthorityExpectFound(before.storeVersion()),
                                new ZLinkAuthorityDelete(),
                                () -> false)
                        .toCompletableFuture()
                        .get());
        assertEquals(conflicts + 1, attempts[0]);
        assertInstanceOf(
                ZLinkAuthorityMissing.class,
                fixture.repository().read(fixture.key(), () -> false).toCompletableFuture().get());
    }

    @ParameterizedTest
    @ValueSource(strings = {"live", "expired", "missingCapacity", "underflow"})
    void endedReservationReleasePreservesCapacity(String scenario) throws Exception {
        var now =
                new java.util.concurrent.atomic.AtomicReference<>(
                        Instant.parse("2026-10-07T00:00:00Z"));
        var clock =
                new java.time.Clock() {
                    public java.time.ZoneId getZone() {
                        return java.time.ZoneOffset.UTC;
                    }

                    public java.time.Clock withZone(java.time.ZoneId zone) {
                        return this;
                    }

                    public Instant instant() {
                        return now.get();
                    }
                };
        var provider =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess.createEmpty(
                        clock);
        var owners = new ZLinkProviderOwnerLeaseRepository(provider);
        var owner =
                ((ZLinkOwnerLeaseClaimed)
                                owners.claim("release-owner", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var descriptors = new ZLinkProviderDescriptorRepository(provider);
        var descriptor = capacityDescriptor(owner);
        descriptors
                .updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get();
        var repository = new ZLinkProviderAuthorityRepository(provider, descriptors);
        var key = ZLinkAuthorityKeyCodec.spot("release-reservation");
        var reservation =
                ((ZLinkObjectReserved)
                                repository
                                        .reserve(
                                                capacityRequest(key, descriptor, owner),
                                                () -> false)
                                        .toCompletableFuture()
                                        .get())
                        .reservation();
        var capacityKey =
                new ZLinkStoreKey(
                        "zlink:v12:capacity\0game\0"
                                + descriptor.rid().toHex()
                                + "\0spots\0pending");
        if (scenario.equals("missingCapacity") || scenario.equals("underflow")) {
            provider.write(
                            new ZLinkStoreWriteRequest(
                                    List.of(),
                                    List.of(
                                            scenario.equals("missingCapacity")
                                                    ? new ZLinkStoreDelete(capacityKey)
                                                    : new ZLinkStorePut(
                                                            capacityKey,
                                                            "0"
                                                                    .getBytes(
                                                                            java.nio.charset
                                                                                    .StandardCharsets
                                                                                    .UTF_8),
                                                            null))),
                            () -> false)
                    .toCompletableFuture()
                    .get();
        }
        if (scenario.equals("expired")) now.set(now.get().plusSeconds(61));
        else if (!scenario.equals("live")) owners.release(owner).toCompletableFuture().get();
        if (scenario.equals("underflow") || scenario.equals("missingCapacity")) {
            var capacityBefore =
                    provider.read(capacityKey, () -> false).toCompletableFuture().get();
            var failure =
                    assertThrows(
                            java.util.concurrent.ExecutionException.class,
                            () ->
                                    repository
                                            .releaseEndedReservation(
                                                    key, reservation.storeVersion(), () -> false)
                                            .toCompletableFuture()
                                            .get());
            assertEquals(
                    ZLinkFrameworkErrorKind.DATA_LOST,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            assertTrue(failure.getCause().getMessage().contains("capacity record is inconsistent"));
            var capacityAfter = provider.read(capacityKey, () -> false).toCompletableFuture().get();
            if (capacityBefore instanceof ZLinkStoreReadFound before) {
                var after = assertInstanceOf(ZLinkStoreReadFound.class, capacityAfter);
                assertEquals(before.value().version(), after.value().version());
                assertArrayEquals(before.value().bytes(), after.value().bytes());
            } else {
                assertInstanceOf(
                        systems.zlink.framework.locationprovider.ZLinkStoreReadMissing.class,
                        capacityAfter);
            }
            assertEquals(
                    reservation.storeVersion(),
                    assertInstanceOf(
                                    ZLinkAuthoritySnapshot.class,
                                    repository.read(key, () -> false).toCompletableFuture().get())
                            .storeVersion());
        } else {
            assertEquals(
                    !scenario.equals("live"),
                    repository
                            .releaseEndedReservation(key, reservation.storeVersion(), () -> false)
                            .toCompletableFuture()
                            .get());
            if (scenario.equals("live"))
                assertEquals(
                        ZLinkObjectCommitResult.COMMITTED,
                        repository
                                .commit(reservation, new byte[] {1}, null, () -> false)
                                .toCompletableFuture()
                                .get());
            else
                assertInstanceOf(
                        ZLinkAuthorityMissing.class,
                        repository.read(key, () -> false).toCompletableFuture().get());
            if (!scenario.equals("live"))
                assertEquals(
                        ZLinkObjectCommitResult.STALE,
                        repository
                                .commit(reservation, new byte[] {1}, null, () -> false)
                                .toCompletableFuture()
                                .get());
        }
    }

    @Test
    void startupReleasesPreviousLifecycleWithoutRelocationStore() throws Exception {
        var provider =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                        .createEmpty();
        var repository = new ZLinkProviderLocationRepository(provider);
        var owner =
                ((ZLinkOwnerLeaseClaimed)
                                repository
                                        .claimOwnerLease("startup-owner", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var descriptors = new ZLinkProviderDescriptorRepository(provider);
        var descriptor = startupDescriptor(owner, 1);
        descriptors
                .updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get();
        var key = ZLinkAuthorityKeyCodec.spot("startup-reservation");
        var codec =
                new systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec();
        var payload =
                codec.encode(
                        new systems.zlink.framework.runtime.locations
                                .ZLinkServiceAuthorityPayloadCodec.InstanceSpotAuthority(
                                systems.zlink.framework.runtime.locations
                                        .ZLinkServiceAuthorityPayloadCodec.State.CREATING,
                                "room",
                                "startup-reservation",
                                owner.ownerId(),
                                owner.leaseGeneration(),
                                descriptor.meshName(),
                                descriptor.rid(),
                                1));
        var reserved =
                ((ZLinkObjectReserved)
                                repository
                                        .reserve(
                                                new ZLinkObjectReservationRequest(
                                                        ZLinkPlacementObjectKind.INSTANCE_SPOT,
                                                        key,
                                                        "room",
                                                        null,
                                                        new ZLinkMeshNodeDescriptorKey(
                                                                descriptor.meshName(),
                                                                descriptor.rid()),
                                                        1,
                                                        owner,
                                                        payload,
                                                        ZLinkPlacementCapacityBundle.spot(
                                                                ZLinkPlacementObjectKind
                                                                        .INSTANCE_SPOT,
                                                                "room",
                                                                1)),
                                                () -> false)
                                        .toCompletableFuture()
                                        .get())
                        .reservation();
        var authorityKey = ZLinkAuthorityKeyCodec.storeKey(key);
        var stored =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        provider.read(authorityKey, () -> false).toCompletableFuture().join());
        var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
        var record =
                (com.fasterxml.jackson.databind.node.ObjectNode)
                        mapper.readTree(stored.value().bytes());
        var pending =
                (com.fasterxml.jackson.databind.node.ObjectNode) record.path("pendingCreation");
        assertEquals(1, pending.size());
        assertTrue(pending.path("reservationId").isTextual());
        assertEquals(
                assertInstanceOf(
                                ZLinkAuthoritySnapshot.class,
                                repository.read(key, () -> false).toCompletableFuture().join())
                        .pendingCreation()
                        .orElseThrow()
                        .reservationId(),
                pending.path("reservationId").textValue());
        for (var field :
                List.of(
                        "requestContentReference",
                        "requestSha256",
                        "requestEncodedSize",
                        "other")) {
            var legacy = record.deepCopy();
            ((com.fasterxml.jackson.databind.node.ObjectNode) legacy.path("pendingCreation"))
                    .put(field, "legacy");
            assertThrows(
                    IllegalStateException.class,
                    () ->
                            ZLinkProviderAuthorityRepository.decode(
                                    mapper.writeValueAsBytes(legacy)));
        }
        descriptors.removeMeshNode(reserved.targetDescriptor(), owner).toCompletableFuture().get();
        descriptors
                .updateMeshNode(startupDescriptor(owner, 2), ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get();
        var node =
                (systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode)
                        java.lang.reflect.Proxy.newProxyInstance(
                                getClass().getClassLoader(),
                                new Class<?>[] {
                                    systems.zlink.framework.runtime.internal.backend
                                            .ZLinkInternalMeshNode.class
                                },
                                (proxy, method, args) ->
                                        switch (method.getName()) {
                                            case "routingId" -> descriptor.rid();
                                            case "lifecycleGeneration" -> 2L;
                                            default ->
                                                    throw new AssertionError(
                                                            "Unexpected startup mesh operation: "
                                                                    + method.getName());
                                        });
        var runtime =
                new systems.zlink.framework.runtime.locations.ZLinkEndedInstanceCreationCleanup(
                        repository, Map.of("game", node));
        runtime.start().toCompletableFuture().get();
        assertInstanceOf(
                ZLinkAuthorityMissing.class,
                repository.read(key, () -> false).toCompletableFuture().get());
        var row =
                (ZLinkStoreReadFound)
                        provider.read(
                                        new ZLinkStoreKey(
                                                "zlink:v12:capacity\0game\0"
                                                        + descriptor.rid().toHex()
                                                        + "\0spots\0pending"),
                                        () -> false)
                                .toCompletableFuture()
                                .get();
        assertEquals("0", new String(row.value().bytes(), java.nio.charset.StandardCharsets.UTF_8));
    }

    @Test
    void startupCleanupReleasesEndedOtherRidAndKeepsLiveOtherNode() throws Exception {
        var now =
                new java.util.concurrent.atomic.AtomicReference<>(
                        Instant.parse("2026-01-01T00:00:00Z"));
        var clock =
                new java.time.Clock() {
                    @Override
                    public java.time.ZoneId getZone() {
                        return java.time.ZoneOffset.UTC;
                    }

                    @Override
                    public java.time.Clock withZone(java.time.ZoneId zone) {
                        return this;
                    }

                    @Override
                    public Instant instant() {
                        return now.get();
                    }
                };
        var provider =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess.createEmpty(
                        clock);
        var endedHost = new ZLinkProviderLocationRepository(provider);
        var endedOwner =
                ((ZLinkOwnerLeaseClaimed)
                                endedHost
                                        .claimOwnerLease("ended-owner", Duration.ofSeconds(10))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var descriptors = new ZLinkProviderDescriptorRepository(provider);
        var base = capacityDescriptor(endedOwner);
        var endedRid = RoutingId.from("auto-rid-old");
        var liveRid = RoutingId.from("other-node-live");
        var currentRid = RoutingId.from("auto-rid-new");
        var endedDescriptor = startupDescriptor(endedOwner, endedRid, 1, base);
        descriptors
                .updateMeshNode(endedDescriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get();
        var codec =
                new systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec();
        String endedKey = ZLinkAuthorityKeyCodec.spot("ended-other-rid-spot");
        byte[] endedPayload =
                codec.encodeInstance(
                        systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec
                                .State.CREATING,
                        "room",
                        "ended-other-rid-spot",
                        endedOwner.ownerId(),
                        endedOwner.leaseGeneration(),
                        endedDescriptor.meshName(),
                        endedRid,
                        1);
        assertInstanceOf(
                ZLinkObjectReserved.class,
                endedHost
                        .reserve(
                                new ZLinkObjectReservationRequest(
                                        ZLinkPlacementObjectKind.INSTANCE_SPOT,
                                        endedKey,
                                        "room",
                                        null,
                                        new ZLinkMeshNodeDescriptorKey(
                                                endedDescriptor.meshName(), endedRid),
                                        1,
                                        endedOwner,
                                        endedPayload,
                                        ZLinkPlacementCapacityBundle.spot(
                                                ZLinkPlacementObjectKind.INSTANCE_SPOT, "room", 1)),
                                () -> false)
                        .toCompletableFuture()
                        .get());

        // Advance past endedOwner's lease expiry without touching liveOwner.
        now.set(now.get().plusSeconds(20));
        var repository = new ZLinkProviderLocationRepository(provider);
        var liveOwner =
                ((ZLinkOwnerLeaseClaimed)
                                repository
                                        .claimOwnerLease("live-owner", Duration.ofMinutes(5))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var liveDescriptor = startupDescriptor(liveOwner, liveRid, 1, base);
        descriptors
                .updateMeshNode(liveDescriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get();
        String liveKey = ZLinkAuthorityKeyCodec.spot("live-other-node-spot");
        byte[] livePayload =
                codec.encodeInstance(
                        systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec
                                .State.CREATING,
                        "room",
                        "live-other-node-spot",
                        liveOwner.ownerId(),
                        liveOwner.leaseGeneration(),
                        liveDescriptor.meshName(),
                        liveRid,
                        1);
        assertInstanceOf(
                ZLinkObjectReserved.class,
                repository
                        .reserve(
                                new ZLinkObjectReservationRequest(
                                        ZLinkPlacementObjectKind.INSTANCE_SPOT,
                                        liveKey,
                                        "room",
                                        null,
                                        new ZLinkMeshNodeDescriptorKey(
                                                liveDescriptor.meshName(), liveRid),
                                        1,
                                        liveOwner,
                                        livePayload,
                                        ZLinkPlacementCapacityBundle.spot(
                                                ZLinkPlacementObjectKind.INSTANCE_SPOT, "room", 1)),
                                () -> false)
                        .toCompletableFuture()
                        .get());

        var currentNode =
                (systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode)
                        java.lang.reflect.Proxy.newProxyInstance(
                                getClass().getClassLoader(),
                                new Class<?>[] {
                                    systems.zlink.framework.runtime.internal.backend
                                            .ZLinkInternalMeshNode.class
                                },
                                (proxy, method, args) ->
                                        switch (method.getName()) {
                                            case "routingId" -> currentRid;
                                            case "lifecycleGeneration" -> 2L;
                                            default ->
                                                    throw new AssertionError(
                                                            "Unexpected startup mesh operation: "
                                                                    + method.getName());
                                        });
        new systems.zlink.framework.runtime.locations.ZLinkEndedInstanceCreationCleanup(
                        repository, Map.of("game", currentNode))
                .start()
                .toCompletableFuture()
                .get();

        assertInstanceOf(
                ZLinkAuthorityMissing.class,
                repository.read(endedKey, () -> false).toCompletableFuture().get(),
                "ended reservation from a different automatic RID must be released");
        assertInstanceOf(
                ZLinkAuthoritySnapshot.class,
                repository.read(liveKey, () -> false).toCompletableFuture().get(),
                "live reservation on another node must remain");
    }

    private static ZLinkMeshNodeDescriptor startupDescriptor(
            ZLinkLocationOwnerToken owner, long generation) {
        return startupDescriptor(
                owner, capacityDescriptor(owner).rid(), generation, capacityDescriptor(owner));
    }

    private static ZLinkMeshNodeDescriptor startupDescriptor(
            ZLinkLocationOwnerToken owner,
            RoutingId rid,
            long generation,
            ZLinkMeshNodeDescriptor d) {
        return new ZLinkMeshNodeDescriptor(
                d.meshName(),
                rid,
                generation,
                d.descriptorRevision(),
                d.endpoint(),
                d.channelWeights(),
                d.applicationVersion(),
                List.of(
                        new ZLinkObjectCapability(
                                ZLinkPlacementObjectKind.INSTANCE_SPOT,
                                "room",
                                ZLinkObjectMaintenancePolicyKind.DISABLED,
                                false,
                                1)),
                d.objectRole(),
                d.entrySpotId(),
                d.placementWeight(),
                d.capacity(),
                d.activationConcurrency(),
                d.maintenanceWave(),
                d.state(),
                d.securityIdentity(),
                owner.ownerId(),
                owner.leaseGeneration(),
                d.updatedAt());
    }

    @Test
    void lateCommitWinsAgainstReservationReleaseBatch() throws Exception {
        var provider =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                        .createEmpty();
        var owners = new ZLinkProviderOwnerLeaseRepository(provider);
        var owner =
                ((ZLinkOwnerLeaseClaimed)
                                owners.claim("race-owner", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var descriptors = new ZLinkProviderDescriptorRepository(provider);
        var descriptor = capacityDescriptor(owner);
        descriptors
                .updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get();
        var writer = new ZLinkProviderAuthorityRepository(provider, descriptors);
        var key = ZLinkAuthorityKeyCodec.spot("release-race");
        var reservation =
                ((ZLinkObjectReserved)
                                writer.reserve(capacityRequest(key, descriptor, owner), () -> false)
                                        .toCompletableFuture()
                                        .get())
                        .reservation();
        descriptors
                .removeMeshNode(reservation.targetDescriptor(), owner)
                .toCompletableFuture()
                .get();
        var committed = new java.util.concurrent.atomic.AtomicBoolean();
        ZLinkLocationStore raced =
                new ZLinkLocationStore() {
                    public CompletionStage<ZLinkStoreReadResult> read(
                            ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
                        return provider.read(key, cancellation);
                    }

                    public CompletionStage<ZLinkStoreScanResult> scan(
                            ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
                        return provider.scan(request, cancellation);
                    }

                    public CompletionStage<ZLinkStoreWriteResult> write(
                            ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
                        assertTrue(committed.compareAndSet(false, true));
                        return descriptors
                                .updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                                .thenCompose(
                                        ignored ->
                                                writer.commit(
                                                        reservation,
                                                        new byte[] {1},
                                                        null,
                                                        () -> false))
                                .thenCompose(
                                        result -> {
                                            assertEquals(ZLinkObjectCommitResult.COMMITTED, result);
                                            return provider.write(request, cancellation);
                                        });
                    }
                };
        assertFalse(
                new ZLinkProviderAuthorityRepository(raced, descriptors)
                        .releaseEndedReservation(key, reservation.storeVersion(), () -> false)
                        .toCompletableFuture()
                        .get());
        assertTrue(committed.get());
    }

    @Test
    void missingDescriptorReclaimsReservedAuthorityWithLiveOwner() throws Exception {
        var provider =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                        .createEmpty();
        var owners = new ZLinkProviderOwnerLeaseRepository(provider);
        var owner =
                ((ZLinkOwnerLeaseClaimed)
                                owners.claim("ended-owner", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var descriptors = new ZLinkProviderDescriptorRepository(provider);
        var descriptor = capacityDescriptor(owner);
        descriptors
                .updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get();
        var repository = new ZLinkProviderAuthorityRepository(provider, descriptors);
        var key = ZLinkAuthorityKeyCodec.spot("ended-reservation");
        var request = capacityRequest(key, descriptor, owner);
        assertInstanceOf(
                ZLinkObjectReserved.class,
                repository.reserve(request, () -> false).toCompletableFuture().get());
        descriptors.removeMeshNode(request.targetDescriptor(), owner).toCompletableFuture().get();

        var replacement = capacityDescriptor(owner, "game", RoutingId.from("replacement-node"));
        descriptors
                .updateMeshNode(replacement, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get();
        assertInstanceOf(
                ZLinkObjectReserved.class,
                repository
                        .reserve(capacityRequest(key, replacement, owner), () -> false)
                        .toCompletableFuture()
                        .get());
    }

    @Test
    void reservedAuthorityRejectsPreserveDeleteAndReincarnateWithoutMutation() throws Exception {
        var fixture = reincarnationFixture("reserved-close");
        var before =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        fixture.repository()
                                .read(fixture.key(), () -> false)
                                .toCompletableFuture()
                                .get());
        for (var mutation :
                List.of(
                        new ZLinkAuthorityPut(new byte[] {3}),
                        new ZLinkAuthorityDelete(),
                        ZLinkAuthorityMutation.reincarnate(new byte[] {4}))) {
            assertInstanceOf(
                    ZLinkAuthorityConflict.class,
                    fixture.repository()
                            .compareExchange(
                                    fixture.key(),
                                    new ZLinkAuthorityExpectFound(before.storeVersion()),
                                    mutation,
                                    () -> false)
                            .toCompletableFuture()
                            .get());
            var after =
                    assertInstanceOf(
                            ZLinkAuthoritySnapshot.class,
                            fixture.repository()
                                    .read(fixture.key(), () -> false)
                                    .toCompletableFuture()
                                    .get());
            assertEquals(before.storeVersion(), after.storeVersion());
            assertArrayEquals(before.payload(), after.payload());
            assertEquals(before.allocation(), after.allocation());
            assertCounterValue(
                    fixture.provider(), generationKey(OBJECT_COUNTER_KEY, fixture.key()), "2");
            assertCounterValue(
                    fixture.provider(),
                    generationKey(AUTHORITY_OWNER_COUNTER_KEY, fixture.key()),
                    "2");
        }
    }

    @Test
    void reincarnateIssuesBothGenerationsAndPreservesOwnerAndActiveCapacity() throws Exception {
        var fixture = reincarnationFixture("active-close");
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                fixture.repository()
                        .commit(
                                fixture.reservation(),
                                roomPayload(
                                        fixture.reservation(),
                                        ZLinkServiceAuthorityPayloadCodec.State.CLOSING),
                                null,
                                () -> false)
                        .toCompletableFuture()
                        .get());
        var before =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        fixture.repository()
                                .read(fixture.key(), () -> false)
                                .toCompletableFuture()
                                .get());
        var after =
                assertInstanceOf(
                        ZLinkAuthorityStored.class,
                        fixture.repository()
                                .compareExchange(
                                        fixture.key(),
                                        new ZLinkAuthorityExpectFound(before.storeVersion()),
                                        ZLinkAuthorityMutation.reincarnate(
                                                roomPayload(
                                                        fixture.reservation(),
                                                        ZLinkServiceAuthorityPayloadCodec.State
                                                                .READY)),
                                        () -> false)
                                .toCompletableFuture()
                                .get());
        assertTrue(after.objectGeneration() > before.objectGeneration());
        assertTrue(after.authorityOwnerGeneration() > before.authorityOwnerGeneration());
        assertTrue(!after.storeVersion().equals(before.storeVersion()));
        assertEquals(before.ownerId(), after.ownerId());
        assertEquals(before.ownerLeaseGeneration(), after.ownerLeaseGeneration());
        assertEquals(before.allocation(), after.allocation());
        assertArrayEquals(
                roomPayload(fixture.reservation(), ZLinkServiceAuthorityPayloadCodec.State.READY),
                after.payload());
        assertCounterValue(
                fixture.provider(), generationKey(OBJECT_COUNTER_KEY, fixture.key()), "3");
        assertCounterValue(
                fixture.provider(), generationKey(AUTHORITY_OWNER_COUNTER_KEY, fixture.key()), "3");
        assertInstanceOf(
                ZLinkAuthorityConflict.class,
                fixture.repository()
                        .compareExchange(
                                fixture.key(),
                                new ZLinkAuthorityExpectFound(before.storeVersion()),
                                new ZLinkAuthorityDelete(),
                                () -> false)
                        .toCompletableFuture()
                        .get());
        assertInstanceOf(
                ZLinkPlacementCapacityExhausted.class,
                fixture.repository()
                        .reserve(
                                capacityRequest(
                                        ZLinkAuthorityKeyCodec.spot("other-close"),
                                        fixture.descriptor(),
                                        fixture.reservation().targetOwner()),
                                () -> false)
                        .toCompletableFuture()
                        .get());
        var visible =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        fixture.repository()
                                .read(fixture.key(), () -> false)
                                .toCompletableFuture()
                                .get());
        assertEquals(after.storeVersion(), visible.storeVersion());
        assertEquals(after.objectGeneration(), visible.objectGeneration());
    }

    @Test
    void reincarnateCounterExhaustionLeavesBothCountersAndAuthorityUnchanged() throws Exception {
        for (String exhausted : List.of(OBJECT_COUNTER_KEY, AUTHORITY_OWNER_COUNTER_KEY)) {
            var fixture = reincarnationFixture("exhausted-close");
            fixture.repository()
                    .commit(
                            fixture.reservation(),
                            roomPayload(
                                    fixture.reservation(),
                                    ZLinkServiceAuthorityPayloadCodec.State.CLOSING),
                            null,
                            () -> false)
                    .toCompletableFuture()
                    .get();
            var before =
                    assertInstanceOf(
                            ZLinkAuthoritySnapshot.class,
                            fixture.repository()
                                    .read(fixture.key(), () -> false)
                                    .toCompletableFuture()
                                    .get());
            fixture.provider()
                    .write(
                            new ZLinkStoreWriteRequest(
                                    List.of(),
                                    List.of(
                                            new ZLinkStorePut(
                                                    new ZLinkStoreKey(
                                                            generationKey(
                                                                    exhausted, fixture.key())),
                                                    Long.toString(Long.MAX_VALUE)
                                                            .getBytes(
                                                                    java.nio.charset
                                                                            .StandardCharsets
                                                                            .UTF_8),
                                                    null))),
                            () -> false)
                    .toCompletableFuture()
                    .get();
            assertInstanceOf(
                    ZLinkAuthorityGenerationExhausted.class,
                    fixture.repository()
                            .compareExchange(
                                    fixture.key(),
                                    new ZLinkAuthorityExpectFound(before.storeVersion()),
                                    ZLinkAuthorityMutation.reincarnate(
                                            roomPayload(
                                                    fixture.reservation(),
                                                    ZLinkServiceAuthorityPayloadCodec.State.READY)),
                                    () -> false)
                            .toCompletableFuture()
                            .get());
            var after =
                    assertInstanceOf(
                            ZLinkAuthoritySnapshot.class,
                            fixture.repository()
                                    .read(fixture.key(), () -> false)
                                    .toCompletableFuture()
                                    .get());
            assertEquals(before.storeVersion(), after.storeVersion());
            assertArrayEquals(before.payload(), after.payload());
            for (String counter : List.of(OBJECT_COUNTER_KEY, AUTHORITY_OWNER_COUNTER_KEY)) {
                assertCounterValue(
                        fixture.provider(),
                        generationKey(counter, fixture.key()),
                        counter.equals(exhausted) ? Long.toString(Long.MAX_VALUE) : "2");
            }
        }
    }

    private static ReincarnationFixture reincarnationFixture(String id) throws Exception {
        var provider =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                        .createEmpty();
        var owners = new ZLinkProviderOwnerLeaseRepository(provider);
        var owner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                owners.claim(id, Duration.ofMinutes(1)).toCompletableFuture().get())
                        .token();
        var descriptors = new ZLinkProviderDescriptorRepository(provider);
        var descriptor = capacityDescriptor(owner);
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                descriptors
                        .updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());
        var repository = new ZLinkProviderAuthorityRepository(provider, descriptors);
        String key = ZLinkAuthorityKeyCodec.spot(id);
        var reservation =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                repository
                                        .reserve(
                                                capacityRequest(key, descriptor, owner),
                                                () -> false)
                                        .toCompletableFuture()
                                        .get())
                        .reservation();
        return new ReincarnationFixture(provider, repository, descriptor, key, reservation);
    }

    @Test
    void reincarnateRebuildsBothCountersAfterProviderConflict() throws Exception {
        for (String counterKey : List.of(OBJECT_COUNTER_KEY, AUTHORITY_OWNER_COUNTER_KEY)) {
            var fixture = reincarnationFixture("contended-close");
            fixture.repository()
                    .commit(
                            fixture.reservation(),
                            roomPayload(
                                    fixture.reservation(),
                                    ZLinkServiceAuthorityPayloadCodec.State.CLOSING),
                            null,
                            () -> false)
                    .toCompletableFuture()
                    .get();
            var before =
                    assertInstanceOf(
                            ZLinkAuthoritySnapshot.class,
                            fixture.repository()
                                    .read(fixture.key(), () -> false)
                                    .toCompletableFuture()
                                    .get());
            var identity = ZLinkAuthorityKeyCodec.decode(fixture.key());
            var authorityKey = ZLinkOpaqueRecordKey.of("authority", identity.kind(), identity.id());
            var contended =
                    new IndependentCounterContentionStore(
                            fixture.provider(),
                            authorityKey,
                            "7",
                            null,
                            new ZLinkStoreKey(generationKey(counterKey, fixture.key())));
            var repository = new ZLinkProviderAuthorityRepository(contended);
            var stored =
                    assertInstanceOf(
                            ZLinkAuthorityStored.class,
                            repository
                                    .compareExchange(
                                            fixture.key(),
                                            new ZLinkAuthorityExpectFound(before.storeVersion()),
                                            ZLinkAuthorityMutation.reincarnate(
                                                    roomPayload(
                                                            fixture.reservation(),
                                                            ZLinkServiceAuthorityPayloadCodec.State
                                                                    .READY)),
                                            () -> false)
                                    .toCompletableFuture()
                                    .get());
            assertTrue(contended.bumpedCounter);
            for (String key : List.of(OBJECT_COUNTER_KEY, AUTHORITY_OWNER_COUNTER_KEY)) {
                assertCounterValue(
                        fixture.provider(),
                        generationKey(key, fixture.key()),
                        key.equals(counterKey) ? "8" : "3");
            }
            var after =
                    assertInstanceOf(
                            ZLinkAuthoritySnapshot.class,
                            fixture.repository()
                                    .read(fixture.key(), () -> false)
                                    .toCompletableFuture()
                                    .get());
            assertEquals(stored.storeVersion(), after.storeVersion());
            assertArrayEquals(
                    roomPayload(
                            fixture.reservation(), ZLinkServiceAuthorityPayloadCodec.State.READY),
                    after.payload());
            assertEquals(counterKey.equals(OBJECT_COUNTER_KEY) ? 7 : 2, after.objectGeneration());
            assertEquals(
                    counterKey.equals(AUTHORITY_OWNER_COUNTER_KEY) ? 7 : 2,
                    after.authorityOwnerGeneration());
        }
    }

    @Test
    void reincarnateRequiresTheCurrentOwnerLeaseWithoutChangingCounters() throws Exception {
        var fixture = reincarnationFixture("released-close");
        fixture.repository()
                .commit(
                        fixture.reservation(),
                        roomPayload(
                                fixture.reservation(),
                                ZLinkServiceAuthorityPayloadCodec.State.CLOSING),
                        null,
                        () -> false)
                .toCompletableFuture()
                .get();
        var before =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        fixture.repository()
                                .read(fixture.key(), () -> false)
                                .toCompletableFuture()
                                .get());
        new ZLinkProviderOwnerLeaseRepository(fixture.provider())
                .release(fixture.reservation().targetOwner())
                .toCompletableFuture()
                .get();
        assertInstanceOf(
                ZLinkAuthorityConflict.class,
                fixture.repository()
                        .compareExchange(
                                fixture.key(),
                                new ZLinkAuthorityExpectFound(before.storeVersion()),
                                ZLinkAuthorityMutation.reincarnate(
                                        roomPayload(
                                                fixture.reservation(),
                                                ZLinkServiceAuthorityPayloadCodec.State.READY)),
                                () -> false)
                        .toCompletableFuture()
                        .get());
        assertCounterValue(
                fixture.provider(), generationKey(OBJECT_COUNTER_KEY, fixture.key()), "2");
        assertCounterValue(
                fixture.provider(), generationKey(AUTHORITY_OWNER_COUNTER_KEY, fixture.key()), "2");
        var after =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        fixture.repository()
                                .read(fixture.key(), () -> false)
                                .toCompletableFuture()
                                .get());
        assertEquals(before.storeVersion(), after.storeVersion());
        assertArrayEquals(before.payload(), after.payload());
    }

    @RepeatedTest(100)
    void successfulDeleteRetainsOwnerWaitObservationForOpaqueAuthorityKey() throws Exception {
        var monotonicNanos = new AtomicLong();
        var provider =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                        .createEmpty();
        var owners = new ZLinkProviderOwnerLeaseRepository(provider);
        var owner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                owners.claim("delete-wait", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var descriptors = new ZLinkProviderDescriptorRepository(provider);
        var descriptor = capacityDescriptor(owner);
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                descriptors
                        .updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());
        var waitTracker = new ZLinkOwnerLeaseWaitTracker(monotonicNanos::get, Duration.ofNanos(3));
        var repository = new ZLinkProviderAuthorityRepository(provider, descriptors, waitTracker);
        String key = ZLinkAuthorityKeyCodec.spot("delete-wait");
        var reservation =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                repository
                                        .reserve(
                                                capacityRequest(key, descriptor, owner),
                                                () -> false)
                                        .toCompletableFuture()
                                        .get())
                        .reservation();
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                repository
                        .commit(
                                reservation,
                                roomPayload(
                                        reservation, ZLinkServiceAuthorityPayloadCodec.State.READY),
                                null,
                                () -> false)
                        .toCompletableFuture()
                        .get());
        var before =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        repository.read(key, () -> false).toCompletableFuture().get());

        assertTrue(waitTracker.shouldWait(owner, Instant.ofEpochSecond(0, monotonicNanos.get())));
        assertInstanceOf(
                ZLinkAuthorityDeleted.class,
                repository
                        .compareExchange(
                                key,
                                new ZLinkAuthorityExpectFound(before.storeVersion()),
                                new ZLinkAuthorityDelete(),
                                () -> false)
                        .toCompletableFuture()
                        .get());

        monotonicNanos.addAndGet(3);
        assertFalse(waitTracker.shouldWait(owner, Instant.ofEpochSecond(0, monotonicNanos.get())));
    }

    @RepeatedTest(100)
    void lateDeleteResponseDoesNotClearNewOwnerWaitObservation() throws Exception {
        var monotonicNanos = new AtomicLong();
        var inner =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                        .createEmpty();
        String key = ZLinkAuthorityKeyCodec.spot("delete-wait-race");
        var store =
                new DeferredAuthorityDeleteStore(
                        inner, ZLinkProviderAuthorityRepository.authorityKey(key).value());
        var owners = new ZLinkProviderOwnerLeaseRepository(store);
        var owner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                owners.claim("delete-wait-race", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var descriptors = new ZLinkProviderDescriptorRepository(store);
        var descriptor = capacityDescriptor(owner);
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                descriptors
                        .updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());
        var waitTracker = new ZLinkOwnerLeaseWaitTracker(monotonicNanos::get, Duration.ofNanos(3));
        var repository = new ZLinkProviderAuthorityRepository(store, descriptors, waitTracker);
        var reservation =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                repository
                                        .reserve(
                                                capacityRequest(key, descriptor, owner),
                                                () -> false)
                                        .toCompletableFuture()
                                        .get())
                        .reservation();
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                repository
                        .commit(
                                reservation,
                                roomPayload(
                                        reservation, ZLinkServiceAuthorityPayloadCodec.State.READY),
                                null,
                                () -> false)
                        .toCompletableFuture()
                        .get());
        var before =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        repository.read(key, () -> false).toCompletableFuture().get());
        assertTrue(waitTracker.shouldWait(owner, Instant.ofEpochSecond(0, monotonicNanos.get())));

        monotonicNanos.set(1);
        var deleting =
                repository
                        .compareExchange(
                                key,
                                new ZLinkAuthorityExpectFound(before.storeVersion()),
                                new ZLinkAuthorityDelete(),
                                () -> false)
                        .toCompletableFuture();
        store.deleteApplied.get();
        assertFalse(deleting.isDone());
        var nextOwner = new ZLinkLocationOwnerToken("delete-wait-next", 2);
        assertTrue(
                waitTracker.shouldWait(nextOwner, Instant.ofEpochSecond(0, monotonicNanos.get())));

        monotonicNanos.set(2);
        store.releaseDeleteResponse.complete(null);
        assertInstanceOf(ZLinkAuthorityDeleted.class, deleting.get());

        monotonicNanos.set(4);
        assertFalse(
                waitTracker.shouldWait(nextOwner, Instant.ofEpochSecond(0, monotonicNanos.get())));
    }

    private static final class DeferredAuthorityDeleteStore implements ZLinkLocationStore {
        private final ZLinkInMemoryLocationStore inner;
        private final String delayedAuthorityKey;
        private final CompletableFuture<Void> deleteApplied = new CompletableFuture<>();
        private final CompletableFuture<Void> releaseDeleteResponse = new CompletableFuture<>();

        DeferredAuthorityDeleteStore(ZLinkInMemoryLocationStore inner, String delayedAuthorityKey) {
            this.inner = inner;
            this.delayedAuthorityKey = delayedAuthorityKey;
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            return inner.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            boolean deletesAuthority =
                    request.mutations().stream()
                            .anyMatch(
                                    mutation ->
                                            mutation instanceof ZLinkStoreDelete delete
                                                    && delete.key()
                                                            .value()
                                                            .equals(delayedAuthorityKey));
            return inner.write(request, cancellation)
                    .thenCompose(
                            result -> {
                                if (!deletesAuthority
                                        || !(result instanceof ZLinkStoreWriteApplied))
                                    return CompletableFuture.completedFuture(result);
                                deleteApplied.complete(null);
                                return releaseDeleteResponse.thenApply(ignored -> result);
                            });
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return inner.scan(request, cancellation);
        }
    }

    private record ReincarnationFixture(
            ZLinkInMemoryLocationStore provider,
            ZLinkProviderAuthorityRepository repository,
            ZLinkMeshNodeDescriptor descriptor,
            String key,
            ZLinkObjectReservation reservation) {}

    @ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"false,false", "true,false", "true,true"})
    void relocatedSpotConsumesTargetTypeCapacityAndReleasesSourceCapacity(
            boolean existingTargetRow, boolean commitConflict) throws Exception {
        var provider =
                new FailingParticipantStore(
                        systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                                .createEmpty(),
                        null,
                        commitConflict);
        var repository = new ZLinkProviderLocationRepository(provider);
        var owner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                repository
                                        .claimOwnerLease(
                                                "relocation-capacity-owner", Duration.ofHours(1))
                                        .toCompletableFuture()
                                        .join())
                        .token();
        var source = capacityDescriptor(owner, "game", RoutingId.from("capacity-source"));
        var descriptor = capacityDescriptor(owner, "game", RoutingId.from("capacity-target"));
        var target =
                new ZLinkMeshNodeDescriptor(
                        descriptor.meshName(),
                        descriptor.rid(),
                        descriptor.lifecycleGeneration(),
                        descriptor.descriptorRevision(),
                        descriptor.endpoint(),
                        descriptor.channelWeights(),
                        descriptor.applicationVersion(),
                        descriptor.objectCapabilities(),
                        descriptor.objectRole(),
                        descriptor.entrySpotId(),
                        descriptor.placementWeight(),
                        new ZLinkPlacementCapacity(
                                new ZLinkCapacityUsage(0, 0, 0),
                                new ZLinkCapacityUsage(0, 0, 0),
                                List.of()),
                        descriptor.activationConcurrency(),
                        descriptor.maintenanceWave(),
                        descriptor.state(),
                        descriptor.securityIdentity(),
                        descriptor.ownerId(),
                        descriptor.leaseGeneration(),
                        descriptor.updatedAt());
        for (var node : List.of(source, target)) {
            assertEquals(
                    ZLinkLocationWriteStatus.STORED,
                    repository
                            .updateMeshNode(node, ZLinkLocationWriteIntent.NEW_CLAIM)
                            .toCompletableFuture()
                            .join()
                            .status());
        }
        if (existingTargetRow) {
            var temporary =
                    assertInstanceOf(
                                    ZLinkObjectReserved.class,
                                    repository
                                            .reserve(
                                                    capacityRequest(
                                                            ZLinkAuthorityKeyCodec.spot(
                                                                    "temporary"),
                                                            target,
                                                            owner),
                                                    () -> false)
                                            .toCompletableFuture()
                                            .join())
                            .reservation();
            assertEquals(
                    ZLinkObjectAbortResult.ABORTED,
                    repository.abort(temporary, () -> false).toCompletableFuture().join());
        }
        String key = ZLinkAuthorityKeyCodec.spot("relocated-room");
        var reservation =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                repository
                                        .reserve(capacityRequest(key, source, owner), () -> false)
                                        .toCompletableFuture()
                                        .join())
                        .reservation();
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                repository
                        .commit(
                                reservation,
                                roomPayload(
                                        reservation, ZLinkServiceAuthorityPayloadCodec.State.READY),
                                null,
                                () -> false)
                        .toCompletableFuture()
                        .join());
        var current =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        repository.read(key, () -> false).toCompletableFuture().join());
        var request =
                new ZLinkAggregatePrepareRequest(
                        UUID.randomUUID(),
                        1,
                        List.of(
                                new ZLinkAggregateParticipant(
                                        key,
                                        current.objectGeneration(),
                                        current.authorityOwnerGeneration(),
                                        current.storeVersion(),
                                        ZLinkAuthorityGenerationTransition.NEW_OWNER,
                                        new ZLinkServiceAuthorityPayloadCodec()
                                                .encodeUser(
                                                        ZLinkServiceAuthorityPayloadCodec.State
                                                                .READY,
                                                        "room",
                                                        "relocated-room",
                                                        owner.ownerId(),
                                                        owner.leaseGeneration(),
                                                        "game",
                                                        source.rid(),
                                                        source.lifecycleGeneration()),
                                        new byte[] {'[', ']'})),
                        new ZLinkMeshNodeDescriptorKey(target.meshName(), target.rid()),
                        target.lifecycleGeneration(),
                        current.allocation().capacityBundle(),
                        owner);
        var prepared =
                assertInstanceOf(
                        ZLinkAggregatePrepared.class,
                        repository
                                .prepareAggregate(
                                        withPreparedAttempt(request, current), () -> false)
                                .toCompletableFuture()
                                .join());
        assertEquals(
                ZLinkAggregateCommitResult.COMMITTED,
                repository
                        .commitAggregate(
                                prepared.fence(),
                                java.util.List.of(),
                                () -> false,
                                key,
                                1,
                                current.storeVersion())
                        .toCompletableFuture()
                        .join());
        assertFalse(provider.failCommitOnce);
        assertEquals(
                ZLinkAggregateCommitResult.ALREADY_COMMITTED,
                repository
                        .commitAggregate(
                                prepared.fence(),
                                java.util.List.of(),
                                () -> false,
                                key,
                                1,
                                current.storeVersion())
                        .toCompletableFuture()
                        .join());
        assertEquals(
                target.rid(),
                assertInstanceOf(
                                ZLinkAuthoritySnapshot.class,
                                repository.read(key, () -> false).toCompletableFuture().join())
                        .allocation()
                        .descriptor()
                        .rid());
        assertInstanceOf(
                ZLinkPlacementCapacityExhausted.class,
                repository
                        .reserve(
                                capacityRequest(
                                        ZLinkAuthorityKeyCodec.spot("target-extra"), target, owner),
                                () -> false)
                        .toCompletableFuture()
                        .join());
        assertInstanceOf(
                ZLinkObjectReserved.class,
                repository
                        .reserve(
                                capacityRequest(
                                        ZLinkAuthorityKeyCodec.spot("source-extra"), source, owner),
                                () -> false)
                        .toCompletableFuture()
                        .join());
    }

    @Test
    void authorityParticipantMarkersRoundTripNodeWireBytesThroughPublicRepository()
            throws Exception {
        for (var transition : ZLinkAuthorityGenerationTransition.values()) {
            var provider =
                    systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                            .createEmpty();
            var repository = new ZLinkProviderLocationRepository(provider);
            var owner =
                    assertInstanceOf(
                                    ZLinkOwnerLeaseClaimed.class,
                                    repository
                                            .claimOwnerLease("marker-owner", Duration.ofHours(1))
                                            .toCompletableFuture()
                                            .join())
                            .token();
            // The relocation stays on this node, so the target needs room for the reserved
            // bundle next to the Spot's own slot.
            var descriptor = capacityDescriptor(owner, "game", RoutingId.from("capacity-node"), 2);
            assertEquals(
                    ZLinkLocationWriteStatus.STORED,
                    repository
                            .updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                            .toCompletableFuture()
                            .join()
                            .status());
            String key = ZLinkAuthorityKeyCodec.spot("marker-spot");
            var reservation =
                    assertInstanceOf(
                                    ZLinkObjectReserved.class,
                                    repository
                                            .reserve(
                                                    capacityRequest(key, descriptor, owner),
                                                    () -> false)
                                            .toCompletableFuture()
                                            .join())
                            .reservation();
            byte[] payload =
                    new systems.zlink.framework.runtime.locations
                                    .ZLinkServiceAuthorityPayloadCodec()
                            .encodeUser(
                                    systems.zlink.framework.runtime.locations
                                            .ZLinkServiceAuthorityPayloadCodec.State.READY,
                                    "room",
                                    "marker-spot",
                                    owner.ownerId(),
                                    owner.leaseGeneration(),
                                    descriptor.meshName(),
                                    descriptor.rid(),
                                    descriptor.lifecycleGeneration());
            assertEquals(
                    ZLinkObjectCommitResult.COMMITTED,
                    repository
                            .commit(reservation, payload, null, () -> false)
                            .toCompletableFuture()
                            .join());
            var current =
                    assertInstanceOf(
                            ZLinkAuthoritySnapshot.class,
                            repository.read(key, () -> false).toCompletableFuture().join());
            var rowKey = authorityKey(key);
            var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
            var base =
                    mapper.readTree(
                            assertInstanceOf(
                                            ZLinkStoreReadFound.class,
                                            provider.read(rowKey, () -> false)
                                                    .toCompletableFuture()
                                                    .join())
                                    .value()
                                    .bytes());
            byte[] root = goldenRoot();
            var envelope = ZLinkRelocationStreamFixture.decode(root);
            var request =
                    new ZLinkAggregateRelocationCoordinator.Request(
                            new UUID(envelope.relocationHigh(), envelope.relocationLow()),
                            1,
                            1,
                            List.of(
                                    new ZLinkAggregateRelocationCoordinator.Participant(
                                            key,
                                            ZLinkPlacementObjectKind.USER_SPOT,
                                            current.objectGeneration(),
                                            current.authorityOwnerGeneration(),
                                            current.storeVersion(),
                                            transition,
                                            payload,
                                            new byte[] {'[', ']'})),
                            ZLinkRelocationStreamFixture.receive(root),
                            reservation.targetDescriptor(),
                            descriptor.lifecycleGeneration(),
                            ZLinkPlacementCapacityBundle.spot(
                                    ZLinkPlacementObjectKind.USER_SPOT, "room", 1),
                            owner,
                            current.storeVersion());
            var prepared =
                    new ZLinkAggregateRelocationCoordinator(repository, ignored -> true)
                            .prepare(request, () -> false)
                            .toCompletableFuture()
                            .join();
            byte[] publishedPayload = payload.clone();
            long targetGeneration =
                    current.authorityOwnerGeneration()
                            + (transition == ZLinkAuthorityGenerationTransition.NEW_OWNER ? 1 : 0);
            // Node encodeAuthorityRecord preserves this field order and uses decimal strings.
            var nodeMarker =
                    mapper.readTree(
                            """
                            {"aggregateId":"%s",
                             "aggregateGeneration":"1","index":0,"expectedStoreVersion":"%s",
                             "ownerTransition":"%s","targetAuthorityOwnerGeneration":"%s",
                             "authorityPayloadSha256":"%s","membershipMutationSha256":"%s"}
                            """
                                    .formatted(
                                            request.aggregateId(),
                                            current.storeVersion(),
                                            transition
                                                            == ZLinkAuthorityGenerationTransition
                                                                    .NEW_OWNER
                                                    ? "newOwner"
                                                    : "preserve",
                                            targetGeneration,
                                            HexFormat.of()
                                                    .formatHex(
                                                            ZLinkAggregateInventoryStore.sha256(
                                                                    publishedPayload)),
                                            HexFormat.of()
                                                    .formatHex(
                                                            ZLinkAggregateInventoryStore.sha256(
                                                                    new byte[] {'[', ']'}))));
            var relocation =
                    mapper.readTree(
                            """
                            {"relocationId":"%s","phase":"prepared",
                             "source":{"nodeRid":"%s","nodeGeneration":"%s","ownerId":"%s","ownerLeaseGeneration":"%s"},
                             "target":{"nodeRid":"%s","nodeGeneration":"%s","ownerId":"%s","ownerLeaseGeneration":"%s","attemptGeneration":"1"},
                             "coordinator":{"nodeRid":"%s","nodeGeneration":"%s","ownerId":"%s","ownerLeaseGeneration":"%s","expectedStoreVersion":"%s"},
                             "sourceInventorySha256":"%s","applicationVersion":"%s"}
                            """
                                    .formatted(
                                            request.aggregateId(),
                                            current.allocation().descriptor().rid().toHex(),
                                            Long.toUnsignedString(
                                                    current.allocation()
                                                            .descriptorLifecycleGeneration()),
                                            current.ownerId(),
                                            Long.toUnsignedString(current.ownerLeaseGeneration()),
                                            request.targetDescriptor().rid().toHex(),
                                            Long.toUnsignedString(
                                                    request.targetDescriptorLifecycleGeneration()),
                                            request.targetOwner().ownerId(),
                                            Long.toUnsignedString(
                                                    request.targetOwner().leaseGeneration()),
                                            current.allocation().descriptor().rid().toHex(),
                                            Long.toUnsignedString(
                                                    current.allocation()
                                                            .descriptorLifecycleGeneration()),
                                            current.ownerId(),
                                            Long.toUnsignedString(current.ownerLeaseGeneration()),
                                            current.storeVersion(),
                                            HexFormat.of().formatHex(prepared.inventoryDigest()),
                                            Long.toUnsignedString(envelope.applicationVersion())));
            ((com.fasterxml.jackson.databind.node.ObjectNode) nodeMarker)
                    .set("relocation", relocation);
            var expected = (com.fasterxml.jackson.databind.node.ObjectNode) base;
            expected.set("aggregate", nodeMarker);
            expected.put("visibleStoreVersion", current.storeVersion());
            byte[] nodeBytes = mapper.writeValueAsBytes(expected);
            var marked =
                    assertInstanceOf(
                            ZLinkStoreReadFound.class,
                            provider.read(rowKey, () -> false).toCompletableFuture().join());
            // Location §3.4 permits JSON member order differences; every member must match.
            assertEquals(mapper.readTree(nodeBytes), mapper.readTree(marked.value().bytes()));
            // Replacing the row with the independently assembled Node envelope exercises decode.
            provider.write(
                            new ZLinkStoreWriteRequest(
                                    List.of(), List.of(new ZLinkStorePut(rowKey, nodeBytes, null))),
                            () -> false)
                    .toCompletableFuture()
                    .join();
            var pending =
                    assertInstanceOf(
                            ZLinkAuthoritySnapshot.class,
                            repository.read(key, () -> false).toCompletableFuture().join());
            assertEquals(current.storeVersion(), pending.storeVersion());
            assertArrayEquals(payload, pending.payload());
            assertEquals(
                    ZLinkAggregateCommitResult.COMMITTED,
                    repository
                            .commitAggregate(
                                    prepared.fence(),
                                    java.util.List.of(),
                                    () -> false,
                                    key,
                                    1,
                                    current.storeVersion())
                            .toCompletableFuture()
                            .join());
            var published =
                    assertInstanceOf(
                            ZLinkAuthoritySnapshot.class,
                            repository.read(key, () -> false).toCompletableFuture().join());
            assertArrayEquals(publishedPayload, published.payload());
            assertEquals(
                    null, ZLinkCanonicalRelocationAuthorityStateCodec.decode(published.payload()));
            ((com.fasterxml.jackson.databind.node.ObjectNode) relocation).put("phase", "committed");
            assertEquals(relocation, published.relocation().json());
            assertEquals(targetGeneration, published.authorityOwnerGeneration());
        }
    }

    @Test
    void reservationIdentityIsStableAcrossProviderConflict() throws Exception {
        var inner =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                        .createEmpty();
        var key = authorityKey(ZLinkAuthorityKeyCodec.spot("1304-stable-reservation"));
        var identities = new ArrayList<String>();
        ZLinkLocationStore provider =
                new ZLinkLocationStore() {
                    @Override
                    public CompletionStage<ZLinkStoreReadResult> read(
                            ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
                        return inner.read(key, cancellation);
                    }

                    @Override
                    public CompletionStage<ZLinkStoreWriteResult> write(
                            ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
                        for (var mutation : request.mutations()) {
                            if (mutation instanceof ZLinkStorePut put && put.key().equals(key)) {
                                try {
                                    identities.add(
                                            new com.fasterxml.jackson.databind.ObjectMapper()
                                                    .readTree(put.bytes())
                                                    .path("pendingCreation")
                                                    .path("reservationId")
                                                    .asText());
                                } catch (java.io.IOException failure) {
                                    return CompletableFuture.failedFuture(failure);
                                }
                                if (identities.size() == 1) {
                                    return CompletableFuture.completedFuture(
                                            new systems.zlink.framework.locationprovider
                                                    .ZLinkStoreWriteConflict(Instant.now()));
                                }
                            }
                        }
                        return inner.write(request, cancellation);
                    }

                    @Override
                    public CompletionStage<ZLinkStoreScanResult> scan(
                            ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
                        return inner.scan(request, cancellation);
                    }
                };
        var owners = new ZLinkProviderOwnerLeaseRepository(provider);
        var owner =
                ((ZLinkOwnerLeaseClaimed)
                                owners.claim("1304-stable-owner", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var descriptors = new ZLinkProviderDescriptorRepository(provider);
        var descriptor = capacityDescriptor(owner);
        descriptors
                .updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get();
        var repository = new ZLinkProviderAuthorityRepository(provider, descriptors);
        var request =
                capacityRequest(
                        ZLinkAuthorityKeyCodec.spot("1304-stable-reservation"), descriptor, owner);
        var reservation =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                repository
                                        .reserve(request, () -> false)
                                        .toCompletableFuture()
                                        .get())
                        .reservation();
        assertEquals(2, identities.size());
        assertTrue(!identities.get(0).isEmpty());
        assertEquals(identities.get(0), identities.get(1));
        assertEquals(identities.get(0), reservation.reservationVersion());
    }

    @Test
    void creationCompletionRejectsExpiredOwnerWithoutConsumingReservedCapacity() throws Exception {
        var provider =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                        .createEmpty();
        var owners = new ZLinkProviderOwnerLeaseRepository(provider);
        var owner =
                ((ZLinkOwnerLeaseClaimed)
                                owners.claim("1304-expired-owner", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var descriptors = new ZLinkProviderDescriptorRepository(provider);
        var descriptor = capacityDescriptor(owner);
        descriptors
                .updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get();
        var repository = new ZLinkProviderAuthorityRepository(provider, descriptors);
        var request =
                capacityRequest(
                        ZLinkAuthorityKeyCodec.spot("1304-expired-spot"), descriptor, owner);
        var reservation =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                repository
                                        .reserve(request, () -> false)
                                        .toCompletableFuture()
                                        .get())
                        .reservation();
        owners.release(owner).toCompletableFuture().get();
        assertEquals(
                ZLinkObjectCommitResult.STALE,
                repository
                        .commit(reservation, new byte[] {2}, null, () -> false)
                        .toCompletableFuture()
                        .get());
        assertEquals(
                ZLinkObjectAbortResult.STALE,
                repository.abort(reservation, () -> false).toCompletableFuture().get());
        var authority =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        repository
                                .read(request.authorityKey(), () -> false)
                                .toCompletableFuture()
                                .get());
        assertEquals(reservation.storeVersion(), authority.storeVersion());
        assertTrue(authority.pendingCreation().isPresent());
    }

    @Test
    void opaqueProviderCapacityIsReservedCommittedAndReleasedAtomically() throws Exception {
        var provider =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                        .createEmpty();
        var owners = new ZLinkProviderOwnerLeaseRepository(provider);
        var owner =
                ((ZLinkOwnerLeaseClaimed)
                                owners.claim("owner-capacity", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var descriptors = new ZLinkProviderDescriptorRepository(provider);
        var descriptor = capacityDescriptor(owner);
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                descriptors
                        .updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());
        provider.write(
                        new ZLinkStoreWriteRequest(
                                List.of(),
                                List.of(
                                        new ZLinkStorePut(
                                                new ZLinkStoreKey("zlink:v12:generation-floor"),
                                                new byte[] {'1', '7'},
                                                null))),
                        () -> false)
                .toCompletableFuture()
                .get();
        var repository = new ZLinkProviderAuthorityRepository(provider, descriptors);
        var first = capacityRequest(ZLinkAuthorityKeyCodec.spot("spot-a"), descriptor, owner);
        var second = capacityRequest(ZLinkAuthorityKeyCodec.spot("spot-b"), descriptor, owner);

        var reservation =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                repository.reserve(first, () -> false).toCompletableFuture().get())
                        .reservation();
        assertEquals(17, reservation.objectGeneration());
        assertEquals(17, reservation.authorityOwnerGeneration());
        String objectCounter = generationKey(OBJECT_COUNTER_KEY, first.authorityKey());
        String ownerCounter = generationKey(AUTHORITY_OWNER_COUNTER_KEY, first.authorityKey());
        assertCounterValue(provider, objectCounter, "18");
        assertCounterValue(provider, ownerCounter, "18");
        assertInstanceOf(
                ZLinkPlacementCapacityExhausted.class,
                repository.reserve(second, () -> false).toCompletableFuture().get());
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                repository
                        .commit(
                                reservation,
                                roomPayload(
                                        reservation, ZLinkServiceAuthorityPayloadCodec.State.READY),
                                null,
                                () -> false)
                        .toCompletableFuture()
                        .get());
        assertInstanceOf(
                ZLinkPlacementCapacityExhausted.class,
                repository.reserve(second, () -> false).toCompletableFuture().get());

        var current =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        repository
                                .read(ZLinkAuthorityKeyCodec.spot("spot-a"), () -> false)
                                .toCompletableFuture()
                                .get());
        assertInstanceOf(
                ZLinkAuthorityDeleted.class,
                repository
                        .compareExchange(
                                ZLinkAuthorityKeyCodec.spot("spot-a"),
                                new ZLinkAuthorityExpectFound(current.storeVersion()),
                                new ZLinkAuthorityDelete(),
                                () -> false)
                        .toCompletableFuture()
                        .get());
        assertCounterValue(provider, objectCounter, "18");
        assertCounterValue(provider, ownerCounter, "18");
        assertInstanceOf(
                ZLinkObjectReserved.class,
                repository.reserve(second, () -> false).toCompletableFuture().get());
    }

    @Test
    void expiredOwnerLeaseWithMatchingGenerationReclaimsReservedAuthority() throws Exception {
        var provider =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                        .createEmpty();
        var owners = new ZLinkProviderOwnerLeaseRepository(provider);
        var staleOwner =
                ((ZLinkOwnerLeaseClaimed)
                                owners.claim("expired-reservation-owner", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var replacementOwner =
                ((ZLinkOwnerLeaseClaimed)
                                owners.claim("replacement-reservation-owner", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var descriptors = new ZLinkProviderDescriptorRepository(provider);
        var staleDescriptor =
                capacityDescriptor(staleOwner, "mesh", RoutingId.from("expired-reservation-node"));
        var replacementDescriptor =
                capacityDescriptor(
                        replacementOwner, "mesh", RoutingId.from("replacement-reservation-node"));
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                descriptors
                        .updateMeshNode(staleDescriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                descriptors
                        .updateMeshNode(replacementDescriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());
        String authorityKey = ZLinkAuthorityKeyCodec.actor("expired-reservation");
        var reserved =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                new ZLinkProviderAuthorityRepository(provider, descriptors)
                                        .reserve(
                                                capacityRequest(
                                                        authorityKey, staleDescriptor, staleOwner),
                                                () -> false)
                                        .toCompletableFuture()
                                        .get())
                        .reservation();

        var replacement =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                new ZLinkProviderAuthorityRepository(
                                                new OwnerLeaseExpiryStore(
                                                        provider, staleOwner.ownerId(), true),
                                                descriptors)
                                        .reserve(
                                                capacityRequest(
                                                        authorityKey,
                                                        replacementDescriptor,
                                                        replacementOwner),
                                                () -> false)
                                        .toCompletableFuture()
                                        .get())
                        .reservation();

        assertTrue(replacement.objectGeneration() > reserved.objectGeneration());
        assertEquals(replacementOwner, replacement.targetOwner());
    }

    @Test
    void liveOwnerLeaseWithMatchingGenerationProtectsReservedAuthority() throws Exception {
        var provider =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                        .createEmpty();
        var owners = new ZLinkProviderOwnerLeaseRepository(provider);
        var liveOwner =
                ((ZLinkOwnerLeaseClaimed)
                                owners.claim("live-reservation-owner", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var otherOwner =
                ((ZLinkOwnerLeaseClaimed)
                                owners.claim("other-reservation-owner", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var descriptors = new ZLinkProviderDescriptorRepository(provider);
        var liveDescriptor =
                capacityDescriptor(liveOwner, "mesh", RoutingId.from("live-reservation-node"));
        var otherDescriptor =
                capacityDescriptor(otherOwner, "mesh", RoutingId.from("other-reservation-node"));
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                descriptors
                        .updateMeshNode(liveDescriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                descriptors
                        .updateMeshNode(otherDescriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());
        String authorityKey = ZLinkAuthorityKeyCodec.actor("live-reservation");
        assertInstanceOf(
                ZLinkObjectReserved.class,
                new ZLinkProviderAuthorityRepository(provider, descriptors)
                        .reserve(
                                capacityRequest(authorityKey, liveDescriptor, liveOwner),
                                () -> false)
                        .toCompletableFuture()
                        .get());

        var conflict =
                assertInstanceOf(
                        ZLinkObjectConflict.class,
                        new ZLinkProviderAuthorityRepository(
                                        new OwnerLeaseExpiryStore(
                                                provider, liveOwner.ownerId(), false),
                                        descriptors)
                                .reserve(
                                        capacityRequest(authorityKey, otherDescriptor, otherOwner),
                                        () -> false)
                                .toCompletableFuture()
                                .get());
        var existing = assertInstanceOf(ZLinkAuthoritySnapshot.class, conflict.current());

        assertEquals(liveOwner.ownerId(), existing.ownerId());
        assertEquals(liveOwner.leaseGeneration(), existing.ownerLeaseGeneration());
    }

    @Test
    void endedSpotIsReleasedWhereItsTypeIsNotRegistered() throws Exception {
        var provider =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                        .createEmpty();
        var owners = new ZLinkProviderOwnerLeaseRepository(provider);
        var oldOwner =
                ((ZLinkOwnerLeaseClaimed)
                                owners.claim("zone-node-old", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var descriptors = new ZLinkProviderDescriptorRepository(provider);
        var oldDescriptor = capacityDescriptor(oldOwner, "mesh", RoutingId.from("zone-rid-old"));
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                descriptors
                        .updateMeshNode(oldDescriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());
        var repository = new ZLinkProviderAuthorityRepository(provider, descriptors);
        String authorityKey = ZLinkAuthorityKeyCodec.spot("zone-nw");
        var oldReservation =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                repository
                                        .reserve(
                                                capacityRequest(
                                                        authorityKey, oldDescriptor, oldOwner),
                                                () -> false)
                                        .toCompletableFuture()
                                        .get())
                        .reservation();
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                repository
                        .commit(
                                oldReservation,
                                roomPayload(
                                        oldReservation,
                                        ZLinkServiceAuthorityPayloadCodec.State.READY),
                                null,
                                () -> false)
                        .toCompletableFuture()
                        .get());
        assertEquals(
                ZLinkOwnerLeaseReleaseResult.RELEASED,
                owners.release(oldOwner).toCompletableFuture().get());

        var replacementOwner =
                ((ZLinkOwnerLeaseClaimed)
                                owners.claim("zone-node-replacement", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var replacementDescriptor =
                capacityDescriptor(
                        replacementOwner,
                        "mesh",
                        RoutingId.from("zone-rid-replacement"),
                        1,
                        List.of());
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                descriptors
                        .updateMeshNode(replacementDescriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());

        var result =
                repository
                        .reserve(
                                capacityRequest(
                                        authorityKey, replacementDescriptor, replacementOwner),
                                () -> false)
                        .toCompletableFuture()
                        .get();
        assertInstanceOf(
                ZLinkAuthorityMissing.class,
                assertInstanceOf(ZLinkObjectConflict.class, result).current());
        assertInstanceOf(
                ZLinkAuthorityMissing.class,
                repository.read(authorityKey, () -> false).toCompletableFuture().get());
    }

    @Test
    void endedAuthorityWithoutCapacityIsDataLost() throws Exception {
        var provider =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                        .createEmpty();
        var owners = new ZLinkProviderOwnerLeaseRepository(provider);
        var oldOwner =
                ((ZLinkOwnerLeaseClaimed)
                                owners.claim("zone-node-old", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var descriptors = new ZLinkProviderDescriptorRepository(provider);
        var oldDescriptor = capacityDescriptor(oldOwner, "mesh", RoutingId.from("zone-rid-old"));
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                descriptors
                        .updateMeshNode(oldDescriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());
        var repository = new ZLinkProviderAuthorityRepository(provider, descriptors);
        String authorityKey = ZLinkAuthorityKeyCodec.spot("bot-se-y");
        var oldReservation =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                repository
                                        .reserve(
                                                capacityRequest(
                                                        authorityKey, oldDescriptor, oldOwner),
                                                () -> false)
                                        .toCompletableFuture()
                                        .get())
                        .reservation();
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                repository
                        .commit(
                                oldReservation,
                                roomPayload(
                                        oldReservation,
                                        ZLinkServiceAuthorityPayloadCodec.State.READY),
                                null,
                                () -> false)
                        .toCompletableFuture()
                        .get());
        assertEquals(
                ZLinkOwnerLeaseReleaseResult.RELEASED,
                owners.release(oldOwner).toCompletableFuture().get());
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                descriptors
                        .removeMeshNode(
                                new ZLinkMeshNodeDescriptorKey(
                                        oldDescriptor.meshName(), oldDescriptor.rid()),
                                oldOwner)
                        .toCompletableFuture()
                        .get());
        provider.write(
                        new ZLinkStoreWriteRequest(
                                List.of(),
                                List.of(
                                        new ZLinkStoreDelete(
                                                spotCapacityKey(
                                                        "mesh", "zone-rid-old", "active")))),
                        () -> false)
                .toCompletableFuture()
                .get();

        var replacementOwner =
                ((ZLinkOwnerLeaseClaimed)
                                owners.claim("zone-node-replacement", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var replacementDescriptor =
                capacityDescriptor(
                        replacementOwner,
                        "mesh",
                        RoutingId.from("zone-rid-replacement"),
                        1,
                        List.of());
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                descriptors
                        .updateMeshNode(replacementDescriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());

        assertDataLostActiveAuthority(
                repository,
                authorityKey,
                oldReservation,
                () ->
                        repository
                                .reserve(
                                        capacityRequest(
                                                authorityKey,
                                                replacementDescriptor,
                                                replacementOwner),
                                        () -> false)
                                .toCompletableFuture()
                                .get());
    }

    @Test
    void endedAuthorityWithEmptyCapacityIsDataLost() throws Exception {
        var provider =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                        .createEmpty();
        var owners = new ZLinkProviderOwnerLeaseRepository(provider);
        var descriptors = new ZLinkProviderDescriptorRepository(provider);
        var repository = new ZLinkProviderAuthorityRepository(provider, descriptors);
        String authorityKey = ZLinkAuthorityKeyCodec.spot("bot-se-x");
        var oldOwner =
                ((ZLinkOwnerLeaseClaimed)
                                owners.claim("zone-node-old", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var oldDescriptor = capacityDescriptor(oldOwner, "mesh", RoutingId.from("zone-rid-old"));
        var oldReservation =
                commitStaleAuthority(
                        repository, descriptors, oldDescriptor, oldOwner, authorityKey);
        // The dead owner's capacity row was recreated from zero by the
        // replacement, so it no longer accounts for the committed allocation.
        // Decrementing it would underflow, which used to abort the reclaim.
        zeroCapacityRow(provider, spotCapacityKey("mesh", "zone-rid-old", "active"));
        assertEquals(
                ZLinkOwnerLeaseReleaseResult.RELEASED,
                owners.release(oldOwner).toCompletableFuture().get());

        var replacementOwner =
                ((ZLinkOwnerLeaseClaimed)
                                owners.claim("zone-node-replacement", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var replacementDescriptor =
                capacityDescriptor(
                        replacementOwner,
                        "mesh",
                        RoutingId.from("zone-rid-replacement"),
                        1,
                        List.of());
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                descriptors
                        .updateMeshNode(replacementDescriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());

        assertDataLostActiveAuthority(
                repository,
                authorityKey,
                oldReservation,
                () ->
                        repository
                                .reserve(
                                        capacityRequest(
                                                authorityKey,
                                                replacementDescriptor,
                                                replacementOwner),
                                        () -> false)
                                .toCompletableFuture()
                                .get());
    }

    @Test
    void underflowingCapacityRowNeverReclaimsAuthorityFromALiveOwner() throws Exception {
        var provider =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                        .createEmpty();
        var owners = new ZLinkProviderOwnerLeaseRepository(provider);
        var descriptors = new ZLinkProviderDescriptorRepository(provider);
        var repository = new ZLinkProviderAuthorityRepository(provider, descriptors);
        String authorityKey = ZLinkAuthorityKeyCodec.actor("bot-se-x");
        var liveOwner =
                ((ZLinkOwnerLeaseClaimed)
                                owners.claim("zone-node-live", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var liveDescriptor = capacityDescriptor(liveOwner, "mesh", RoutingId.from("zone-rid-live"));
        commitStaleAuthority(repository, descriptors, liveDescriptor, liveOwner, authorityKey);
        zeroCapacityRow(provider, actorCapacityKey("mesh", "zone-rid-live", "active"));

        var otherOwner =
                ((ZLinkOwnerLeaseClaimed)
                                owners.claim("zone-node-other", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var otherDescriptor =
                capacityDescriptor(otherOwner, "mesh", RoutingId.from("zone-rid-other"));
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                descriptors
                        .updateMeshNode(otherDescriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());

        // The owner lease is still current, so the row is not an orphan and the
        // authority must stay exactly where it is.
        var existing =
                assertInstanceOf(
                                ZLinkObjectAlreadyExists.class,
                                repository
                                        .reserve(
                                                capacityRequest(
                                                        authorityKey, otherDescriptor, otherOwner),
                                                () -> false)
                                        .toCompletableFuture()
                                        .get())
                        .current();
        assertEquals(liveDescriptor.rid(), existing.allocation().descriptor().rid());
    }

    @Test
    void capacityCountersUseCanonicalHexKeyAndDecimalValue() throws Exception {
        var provider =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                        .createEmpty();
        var owner =
                ((ZLinkOwnerLeaseClaimed)
                                new ZLinkProviderOwnerLeaseRepository(provider)
                                        .claim("owner-canonical-capacity", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var descriptors = new ZLinkProviderDescriptorRepository(provider);
        var descriptor = capacityDescriptor(owner, "mesh /한", RoutingId.from("node /#?"));
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                descriptors
                        .updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());

        var repository = new ZLinkProviderAuthorityRepository(provider, descriptors);
        var reservation =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                repository
                                        .reserve(
                                                capacityRequest(
                                                        ZLinkAuthorityKeyCodec.spot(
                                                                "spot-canonical"),
                                                        descriptor,
                                                        owner),
                                                () -> false)
                                        .toCompletableFuture()
                                        .get())
                        .reservation();
        String prefix = "zlink:v12:capacity\0mesh /한\0" + "6e6f6465202f233f\0";
        assertCounterValue(provider, prefix + "spots\0pending", "1");
        assertCounterValue(provider, prefix + "spot-type\0userSpot\0room\0pending", "1");

        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                repository
                        .commit(
                                reservation,
                                roomPayload(
                                        reservation, ZLinkServiceAuthorityPayloadCodec.State.READY),
                                null,
                                () -> false)
                        .toCompletableFuture()
                        .get());
        assertCounterValue(provider, prefix + "spots\0pending", "0");
        assertCounterValue(provider, prefix + "spots\0active", "1");
        assertCounterValue(provider, prefix + "spot-type\0userSpot\0room\0pending", "0");
        assertCounterValue(provider, prefix + "spot-type\0userSpot\0room\0active", "1");
    }

    @Test
    void exhaustedObjectCounterReturnsTypedResultWithoutChangingIt() throws Exception {
        var provider =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                        .createEmpty();
        var owners = new ZLinkProviderOwnerLeaseRepository(provider);
        var owner =
                ((ZLinkOwnerLeaseClaimed)
                                owners.claim("owner-exhausted", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var descriptors = new ZLinkProviderDescriptorRepository(provider);
        var descriptor = capacityDescriptor(owner);
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                descriptors
                        .updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());
        ZLinkStoreKey counterKey =
                new ZLinkStoreKey(
                        generationKey(
                                OBJECT_COUNTER_KEY, ZLinkAuthorityKeyCodec.spot("spot-exhausted")));
        provider.write(
                        new ZLinkStoreWriteRequest(
                                List.of(),
                                List.of(
                                        new ZLinkStorePut(
                                                counterKey,
                                                Long.toString(Long.MAX_VALUE)
                                                        .getBytes(
                                                                java.nio.charset.StandardCharsets
                                                                        .UTF_8),
                                                null))),
                        () -> false)
                .toCompletableFuture()
                .get();

        var result =
                new ZLinkProviderAuthorityRepository(provider, descriptors)
                        .reserve(
                                capacityRequest(
                                        ZLinkAuthorityKeyCodec.spot("spot-exhausted"),
                                        descriptor,
                                        owner),
                                () -> false)
                        .toCompletableFuture()
                        .get();

        assertInstanceOf(ZLinkObjectGenerationExhausted.class, result);
        var counter =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        provider.read(counterKey, () -> false).toCompletableFuture().get());
        assertEquals(
                Long.toString(Long.MAX_VALUE),
                new String(counter.value().bytes(), java.nio.charset.StandardCharsets.UTF_8));
    }

    @Test
    void reserveRejectsNonCanonicalObjectAndOwnerCounterRecords() throws Exception {
        for (String counterName : List.of(OBJECT_COUNTER_KEY, AUTHORITY_OWNER_COUNTER_KEY)) {
            for (String invalid : List.of("01", "+1", "0", "", " 1")) {
                var provider =
                        systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                                .createEmpty();
                var owner =
                        ((ZLinkOwnerLeaseClaimed)
                                        new ZLinkProviderOwnerLeaseRepository(provider)
                                                .claim("owner-counter", Duration.ofMinutes(1))
                                                .toCompletableFuture()
                                                .get())
                                .token();
                var descriptors = new ZLinkProviderDescriptorRepository(provider);
                var descriptor = capacityDescriptor(owner);
                assertEquals(
                        ZLinkLocationWriteStatus.STORED,
                        descriptors
                                .updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                                .toCompletableFuture()
                                .get()
                                .status());
                provider.write(
                                new ZLinkStoreWriteRequest(
                                        List.of(),
                                        List.of(
                                                new ZLinkStorePut(
                                                        new ZLinkStoreKey(
                                                                generationKey(
                                                                        counterName,
                                                                        ZLinkAuthorityKeyCodec.spot(
                                                                                "spot-counter"))),
                                                        invalid.getBytes(
                                                                java.nio.charset.StandardCharsets
                                                                        .UTF_8),
                                                        null))),
                                () -> false)
                        .toCompletableFuture()
                        .get();

                var failure =
                        assertThrows(
                                java.util.concurrent.ExecutionException.class,
                                () ->
                                        new ZLinkProviderAuthorityRepository(provider, descriptors)
                                                .reserve(
                                                        capacityRequest(
                                                                ZLinkAuthorityKeyCodec.spot(
                                                                        "spot-counter"),
                                                                descriptor,
                                                                owner),
                                                        () -> false)
                                                .toCompletableFuture()
                                                .get());
                assertEquals(
                        ZLinkFrameworkErrorKind.DATA_LOST,
                        assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
                assertEquals("Location Store counter is invalid", failure.getCause().getMessage());
            }
        }
    }

    @Test
    void replyScanKeepsHealthyRowsWhenOneRowIsUnreadable() {
        var provider =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                        .createEmpty();
        var repository = new ZLinkProviderAuthorityRepository(provider);
        var id = new UUID(1, 2);
        var source = new ZLinkRelocationReplyRow.Source("source", 1, "61", 1);
        String badOperation = "00000000000000000000000000000001";
        String goodOperation = "00000000000000000000000000000002";
        var bad = ZLinkRelocationReplyRow.key(id, source, badOperation);
        var good = ZLinkRelocationReplyRow.key(id, source, goodOperation);
        byte[] damaged = {'{'};
        byte[] row =
                """
                {"formatVersion":"1","objectKey":"zla1:a:5:actor","operationId":"00000000000000000000000000000002","relocationId":"00000000-0000-0001-0000-000000000002","replyRouteId":"1","source":{"leaseGeneration":"1","nodeGeneration":"1","nodeRid":"61","ownerId":"source"},"state":"accepted","writer":{"leaseGeneration":"1","ownerId":"writer"}}"""
                        .getBytes(java.nio.charset.StandardCharsets.UTF_8);

        provider.write(
                        new ZLinkStoreWriteRequest(
                                List.of(),
                                List.of(
                                        new ZLinkStorePut(bad, damaged, Duration.ofHours(1)),
                                        new ZLinkStorePut(good, row, Duration.ofHours(1)))),
                        () -> false)
                .toCompletableFuture()
                .join();
        var before =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        provider.read(bad, () -> false).toCompletableFuture().join());

        var failure =
                assertThrows(
                        java.util.concurrent.CompletionException.class,
                        () ->
                                repository
                                        .readRelocationReply(id, source, badOperation, () -> false)
                                        .toCompletableFuture()
                                        .join());
        assertEquals(
                ZLinkFrameworkErrorKind.DATA_LOST,
                assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
        var active =
                repository
                        .readActiveRelocationReplies(id, () -> false)
                        .toCompletableFuture()
                        .join();
        assertEquals(List.of(good), active.stream().map(entry -> entry.row().key()).toList());
        var after =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        provider.read(bad, () -> false).toCompletableFuture().join());
        assertEquals(before.value().version(), after.value().version());
        assertArrayEquals(damaged, after.value().bytes());
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(ints = {0, 1, 3})
    void targetCommitCreatesTheAcceptedReplyRows(int requests) {
        var clock = new ZLinkProviderCreationTerminalTest.StoreClock();
        var fixture =
                preparedFixture(
                        1,
                        new UUID(0, 42),
                        1,
                        ZLinkAuthorityGenerationTransition.NEW_OWNER,
                        systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                                .createEmpty(clock));
        var prepared = prepareReplyFixture(fixture);
        var rows = replyRows(fixture, requests);
        assertEquals(
                ZLinkAggregateCommitResult.COMMITTED,
                fixture.repository()
                        .commitAggregate(
                                prepared.fence(),
                                rows,
                                () -> false,
                                fixture.request().participants().getFirst().authorityKey(),
                                1,
                                fixture.request().participants().getFirst().expectedStoreVersion())
                        .toCompletableFuture()
                        .join());
        for (var row : rows) {
            var found =
                    assertInstanceOf(
                            ZLinkStoreReadFound.class,
                            fixture.store()
                                    .read(row.key(), () -> false)
                                    .toCompletableFuture()
                                    .join());
            assertEquals(
                    State.ACCEPTED,
                    ZLinkRelocationReplyRow.decode(row.key(), found.value().bytes()).state());
            assertEquals(
                    Duration.ofHours(24),
                    Duration.between(found.value().storeNow(), found.value().expiresAt()));
        }
        assertTrue(
                new ZLinkProviderLocationRepository(fixture.store())
                                .readActiveRelocationReplies(
                                        prepared.fence().aggregateId(), () -> false)
                                .toCompletableFuture()
                                .join()
                                .stream()
                                .noneMatch(stored -> stored.row().state() == State.PENDING));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"2048, 6", "1750, 800"})
    void oversizedReplyCommitLeavesOwnerAndRowsUnchanged(int count, int ownerLength) {
        var fixture =
                preparedFixture(
                        1, new UUID(0, 42), 1, ZLinkAuthorityGenerationTransition.NEW_OWNER);
        var prepared = prepareReplyFixture(fixture);
        var rows = replyRows(fixture, count, "x".repeat(ownerLength));
        var failure =
                assertThrows(
                        java.util.concurrent.CompletionException.class,
                        () ->
                                fixture.repository()
                                        .commitAggregate(
                                                prepared.fence(),
                                                rows,
                                                () -> false,
                                                fixture.request()
                                                        .participants()
                                                        .getFirst()
                                                        .authorityKey(),
                                                1,
                                                fixture.request()
                                                        .participants()
                                                        .getFirst()
                                                        .expectedStoreVersion())
                                        .toCompletableFuture()
                                        .join());
        assertEquals(
                ZLinkFrameworkErrorKind.INTERNAL_FAILURE,
                assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
        assertInstanceOf(
                ZLinkStoreReadMissing.class,
                fixture.store()
                        .read(rows.getFirst().key(), () -> false)
                        .toCompletableFuture()
                        .join());
        assertTrue(
                fixture.repository()
                        .readAggregateProgress(prepared.fence(), () -> false)
                        .toCompletableFuture()
                        .join()
                        .isEmpty());
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
            value = State.class,
            names = {"TERMINAL_RECEIVED", "ALREADY_TERMINAL", "SOURCE_LEASE_EXPIRED"})
    void persistsThenExpiresOneTerminalAfterALostCasResponse(State terminal) {
        var clock = new ZLinkProviderCreationTerminalTest.StoreClock();
        var fixture =
                preparedFixture(
                        1,
                        new UUID(0, 42),
                        1,
                        ZLinkAuthorityGenerationTransition.NEW_OWNER,
                        systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                                .createEmpty(clock));
        var prepared = prepareReplyFixture(fixture);
        var rows = replyRows(fixture, 2);
        assertEquals(
                ZLinkAggregateCommitResult.COMMITTED,
                fixture.repository()
                        .commitAggregate(
                                prepared.fence(),
                                rows,
                                () -> false,
                                fixture.request().participants().getFirst().authorityKey(),
                                1,
                                fixture.request().participants().getFirst().expectedStoreVersion())
                        .toCompletableFuture()
                        .join());
        var original = rows.getFirst();
        var result =
                new ZLinkRelocationReplyRow(
                        original.relocationId(),
                        original.objectKey(),
                        original.source(),
                        original.operationId(),
                        original.replyRouteId(),
                        original.writer(),
                        State.PENDING,
                        new byte[] {1, 2, 3});
        var dropped = new LostReplyWriteStore(fixture.store());
        var repository = new ZLinkProviderAuthorityRepository(dropped);
        var stored =
                repository.updateRelocationReply(result, () -> false).toCompletableFuture().join();
        assertEquals(1, dropped.writes);
        assertEquals(State.PENDING, stored.state());
        assertArrayEquals(result.reply(), stored.reply());
        assertEquals(
                1,
                new ZLinkProviderLocationRepository(dropped)
                                .readActiveRelocationReplies(result.relocationId(), () -> false)
                                .toCompletableFuture()
                                .join()
                                .stream()
                                .filter(entry -> entry.row().state() == State.PENDING)
                                .count());
        var next =
                repository
                        .updateRelocationReply(result.withState(terminal), () -> false)
                        .toCompletableFuture()
                        .join();
        assertEquals(terminal, next.state());
        assertArrayEquals(result.reply(), next.reply());
        var repeated =
                repository
                        .updateRelocationReply(result.withState(terminal), () -> false)
                        .toCompletableFuture()
                        .join();
        assertEquals(terminal, repeated.state());
        assertArrayEquals(result.reply(), repeated.reply());
        assertEquals(2, dropped.writes);
        var other =
                terminal == State.TERMINAL_RECEIVED
                        ? State.ALREADY_TERMINAL
                        : State.TERMINAL_RECEIVED;
        var duplicate =
                repository
                        .updateRelocationReply(result.withState(other), () -> false)
                        .toCompletableFuture()
                        .join();
        assertEquals(terminal, duplicate.state());
        assertEquals(2, dropped.writes);
        assertTrue(
                new ZLinkProviderLocationRepository(dropped)
                                .readActiveRelocationReplies(result.relocationId(), () -> false)
                                .toCompletableFuture()
                                .join()
                                .stream()
                                .noneMatch(entry -> entry.row().state() == State.PENDING));
        clock.advance(Duration.ofMinutes(5).minusNanos(1));
        assertInstanceOf(
                ZLinkStoreReadFound.class,
                fixture.store().read(result.key(), () -> false).toCompletableFuture().join());
        clock.advance(Duration.ofNanos(1));
        assertInstanceOf(
                ZLinkStoreReadMissing.class,
                fixture.store().read(result.key(), () -> false).toCompletableFuture().join());
        assertInstanceOf(
                ZLinkStoreReadFound.class,
                fixture.store()
                        .read(rows.getLast().key(), () -> false)
                        .toCompletableFuture()
                        .join());
    }

    @Test
    void activeRowsRenewWithStoreTimeAndRejectAnExpiredWriter() {
        var clock = new ZLinkProviderCreationTerminalTest.StoreClock();
        var fixture =
                preparedFixture(
                        1,
                        new UUID(0, 42),
                        1,
                        ZLinkAuthorityGenerationTransition.NEW_OWNER,
                        systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                                .createEmpty(clock));
        var prepared = prepareReplyFixture(fixture);
        var rows = replyRows(fixture, 2);
        assertEquals(
                ZLinkAggregateCommitResult.COMMITTED,
                fixture.repository()
                        .commitAggregate(
                                prepared.fence(),
                                rows,
                                () -> false,
                                fixture.request().participants().getFirst().authorityKey(),
                                1,
                                fixture.request().participants().getFirst().expectedStoreVersion())
                        .toCompletableFuture()
                        .join());
        var lease = new ZLinkProviderOwnerLeaseRepository(fixture.store());
        lease.renew(fixture.request().targetOwner(), Duration.ofHours(24))
                .toCompletableFuture()
                .join();
        var row = rows.getFirst();
        clock.advance(Duration.ofHours(12));
        fixture.repository().updateRelocationReply(row, () -> false).toCompletableFuture().join();
        var found =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        fixture.store().read(row.key(), () -> false).toCompletableFuture().join());
        assertEquals(
                Duration.ofHours(24),
                Duration.between(found.value().storeNow(), found.value().expiresAt()));
        clock.advance(Duration.ofHours(12));
        var failure =
                assertThrows(
                        java.util.concurrent.CompletionException.class,
                        () ->
                                fixture.repository()
                                        .updateRelocationReply(row, () -> false)
                                        .toCompletableFuture()
                                        .join());
        assertEquals(
                ZLinkFrameworkErrorKind.DATA_LOST,
                assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
        assertInstanceOf(
                ZLinkStoreReadMissing.class,
                fixture.store()
                        .read(rows.getLast().key(), () -> false)
                        .toCompletableFuture()
                        .join());
    }

    private static final class LostReplyWriteStore implements ZLinkLocationStore {
        private final ZLinkLocationStore delegate;
        private int writes;

        LostReplyWriteStore(ZLinkLocationStore delegate) {
            this.delegate = delegate;
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            return delegate.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            var application = delegate.write(request, cancellation);
            return ++writes == 1
                    ? application.thenCompose(
                            ignored ->
                                    CompletableFuture.failedFuture(
                                            new java.io.IOException("row CAS response lost")))
                    : application;
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            return delegate.scan(request, cancellation);
        }
    }

    private static ZLinkAuthoritySnapshot readCommitRepresentative(
            ZLinkProviderAuthorityRepository repository, ZLinkAggregatePrepareRequest request) {
        var representative = request.participants().get(request.representativeIndex());
        return assertInstanceOf(
                ZLinkAuthoritySnapshot.class,
                repository
                        .read(representative.authorityKey(), () -> false)
                        .toCompletableFuture()
                        .join());
    }

    private static ZLinkAggregatePrepared prepareReplyFixture(AggregateFixture fixture) {
        return assertInstanceOf(
                ZLinkAggregatePrepared.class,
                fixture.repository()
                        .prepareAggregate(
                                withPreparedAttempt(
                                        fixture.request(),
                                        readCommitRepresentative(
                                                fixture.repository(), fixture.request())),
                                () -> false)
                        .toCompletableFuture()
                        .join());
    }

    private static List<ZLinkRelocationReplyRow> replyRows(AggregateFixture fixture, int count) {
        return replyRows(fixture, count, "source");
    }

    private static List<ZLinkRelocationReplyRow> replyRows(
            AggregateFixture fixture, int count, String owner) {
        var request = fixture.request();
        return java.util.stream.IntStream.rangeClosed(1, count)
                .mapToObj(
                        index ->
                                new ZLinkRelocationReplyRow(
                                        request.aggregateId(),
                                        request.participants().getFirst().authorityKey(),
                                        new ZLinkRelocationReplyRow.Source(owner, 1, "01", 1),
                                        "%032x".formatted(index),
                                        Integer.toString(index),
                                        request.targetOwner(),
                                        State.ACCEPTED,
                                        null))
                .toList();
    }

    @Test
    void aggregateIssuesTheLastAvailableGenerationIndependentlyForEachId() throws Exception {
        var fixture =
                preparedFixture(
                        2, new UUID(0, 12), 1, ZLinkAuthorityGenerationTransition.NEW_OWNER);
        for (var participant : fixture.request().participants()) {
            putCounter(
                    fixture.store(),
                    aggregateOwnerCounter(participant.authorityKey()),
                    Long.MAX_VALUE - 1);
        }

        var prepared =
                assertInstanceOf(
                        ZLinkAggregatePrepared.class,
                        fixture.repository()
                                .prepareAggregate(
                                        withPreparedAttempt(
                                                fixture.request(),
                                                readCommitRepresentative(
                                                        fixture.repository(), fixture.request())),
                                        () -> false)
                                .toCompletableFuture()
                                .join());
        assertEquals(
                ZLinkAggregateCommitResult.COMMITTED,
                fixture.repository()
                        .commitAggregate(
                                prepared.fence(),
                                java.util.List.of(),
                                () -> false,
                                fixture.request().participants().getFirst().authorityKey(),
                                1,
                                fixture.request().participants().getFirst().expectedStoreVersion())
                        .toCompletableFuture()
                        .join());

        for (var participant : fixture.request().participants()) {
            var committed =
                    assertInstanceOf(
                            ZLinkAuthoritySnapshot.class,
                            fixture.repository()
                                    .read(participant.authorityKey(), () -> false)
                                    .toCompletableFuture()
                                    .join());
            assertEquals(Long.MAX_VALUE - 1, committed.authorityOwnerGeneration());
            assertCounterValue(
                    fixture.store(),
                    aggregateOwnerCounter(participant.authorityKey()).value(),
                    Long.toString(Long.MAX_VALUE));
        }
    }

    @Test
    void aggregateMarkerRoundTripPreservesCompletionCounters() {
        var fixture = preparedFixture(2, new UUID(0, 9), 7);
        var prepared =
                assertInstanceOf(
                        ZLinkAggregatePrepared.class,
                        fixture.repository()
                                .prepareAggregate(fixture.request(), () -> false)
                                .toCompletableFuture()
                                .join());
        assertEquals(fixture.request().aggregateId(), prepared.fence().aggregateId());
        assertEquals(7, prepared.fence().aggregateGeneration());
        var repeated =
                assertInstanceOf(
                        ZLinkAggregateAlreadyPrepared.class,
                        fixture.repository()
                                .prepareAggregate(fixture.request(), () -> false)
                                .toCompletableFuture()
                                .join());
        assertEquals(prepared.fence(), repeated.fence());
    }

    @Test
    void stagingMarkerStoresMetadataInsteadOfParticipantPayloads() {
        var fixture = preparedFixture(2050, new UUID(0, 10), 8);
        try (var paused =
                new PausedParticipantStore(
                        fixture.store(),
                        authorityKey(fixture.request().participants().get(0).authorityKey()))) {
            paused.start(fixture.request());
            var staged =
                    assertInstanceOf(
                            ZLinkStoreReadFound.class,
                            fixture.store()
                                    .read(aggregateKey(fixture.request()), () -> false)
                                    .toCompletableFuture()
                                    .join());
            assertTrue(staged.value().bytes().length < 1024);
            assertTrue(paused.entered);
            var prepared =
                    assertInstanceOf(
                            ZLinkAggregatePrepared.class,
                            fixture.repository()
                                    .prepareAggregate(fixture.request(), () -> false)
                                    .toCompletableFuture()
                                    .join());
            assertEquals(fixture.request().aggregateId(), prepared.fence().aggregateId());
            // Every participant is installed, rather than merely counting the input list.
            for (var participant : fixture.request().participants()) {
                var visible =
                        assertInstanceOf(
                                ZLinkAuthoritySnapshot.class,
                                fixture.repository()
                                        .read(participant.authorityKey(), () -> false)
                                        .toCompletableFuture()
                                        .join());
                var stored =
                        assertInstanceOf(
                                ZLinkStoreReadFound.class,
                                fixture.store()
                                        .read(authorityKey(participant.authorityKey()), () -> false)
                                        .toCompletableFuture()
                                        .join());
                assertEquals(participant.expectedStoreVersion(), visible.storeVersion());
                assertFalse(stored.value().version().value().equals(visible.storeVersion()));
            }
            var original = fixture.request();
            var truncated =
                    new ZLinkAggregatePrepareRequest(
                            original.aggregateId(),
                            original.aggregateGeneration(),
                            original.participants().subList(0, 2049),
                            original.targetDescriptor(),
                            original.targetDescriptorLifecycleGeneration(),
                            original.capacityBundle(),
                            original.targetOwner());
            assertInstanceOf(
                    ZLinkAggregateConflict.class,
                    fixture.repository()
                            .prepareAggregate(truncated, () -> false)
                            .toCompletableFuture()
                            .join());
        }
    }

    @Test
    void ownerCleanupRetainsReservationAfterOwnerLeaseReplacement() {
        var store =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                        .createEmpty();
        var repository = new ZLinkProviderLocationRepository(store);
        var owner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                repository
                                        .claimOwnerLease("sweep-owner", Duration.ofHours(1))
                                        .toCompletableFuture()
                                        .join())
                        .token();
        var descriptor = capacityDescriptor(owner, "game", RoutingId.from("sweep-node"));
        repository
                .updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .join();
        String key = ZLinkAuthorityKeyCodec.spot("sweep-reservation");
        var reservation =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                repository
                                        .reserve(
                                                capacityRequest(key, descriptor, owner),
                                                () -> false)
                                        .toCompletableFuture()
                                        .join())
                        .reservation();
        assertEquals(
                ZLinkOwnerLeaseReleaseResult.RELEASED,
                repository.releaseOwnerLease(owner).toCompletableFuture().join());
        assertInstanceOf(
                ZLinkOwnerLeaseClaimed.class,
                repository
                        .claimOwnerLease(owner.ownerId(), Duration.ofHours(1))
                        .toCompletableFuture()
                        .join());
        assertEquals(0L, repository.removeAllByOwner(owner).toCompletableFuture().join());
        assertEquals(
                reservation.storeVersion(),
                assertInstanceOf(
                                ZLinkAuthoritySnapshot.class,
                                repository.read(key, () -> false).toCompletableFuture().join())
                        .storeVersion());
    }

    @Test
    void ownerCleanupContinuesAfterTheFirstProviderScanPage() {
        var store =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                        .createEmpty();
        var repository = new ZLinkProviderLocationRepository(store);
        var owner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                repository
                                        .claimOwnerLease("owner-a", Duration.ofHours(1))
                                        .toCompletableFuture()
                                        .join())
                        .token();
        var descriptor = capacityDescriptor(owner, "game", RoutingId.from("node-a"), 1_001);
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                repository
                        .updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .join()
                        .status());
        for (int index = 0; index < 1_001; index++) {
            var reservation =
                    assertInstanceOf(
                                    ZLinkObjectReserved.class,
                                    repository
                                            .reserve(
                                                    capacityRequest(
                                                            ZLinkAuthorityKeyCodec.spot(
                                                                    "authority-" + index),
                                                            descriptor,
                                                            owner),
                                                    () -> false)
                                            .toCompletableFuture()
                                            .join())
                            .reservation();
            assertEquals(
                    ZLinkObjectCommitResult.COMMITTED,
                    repository
                            .commit(
                                    reservation,
                                    roomPayload(
                                            reservation,
                                            ZLinkServiceAuthorityPayloadCodec.State.READY),
                                    () -> false)
                            .toCompletableFuture()
                            .join());
        }

        long removed = repository.removeAllByOwner(owner).toCompletableFuture().join();

        assertEquals(1_001L, removed);
        var remaining =
                (ZLinkStoreScanPageResult)
                        store.scan(
                                        new ZLinkStoreScanRequest("authority\0", null, 1_000),
                                        () -> false)
                                .toCompletableFuture()
                                .join();
        assertTrue(remaining.value().items().isEmpty());
        var capacity =
                repository
                        .listMeshNodes(
                                "game",
                                systems.zlink.framework.locations.ZLinkPageRequest.firstPage())
                        .toCompletableFuture()
                        .join()
                        .items()
                        .getFirst()
                        .capacity();
        assertEquals(0, capacity.spots().active());
        assertEquals(0, capacity.spots().reserved());
    }

    @Test
    void rollbackDoesNotRemoveAnExistingParticipantMarker() {
        String authorityAContractKey = ZLinkAuthorityKeyCodec.actor("authority-a");
        String authorityBContractKey = ZLinkAuthorityKeyCodec.actor("authority-b");
        var delegate =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                        .createEmpty();
        var store = new FailingParticipantStore(delegate, authorityBContractKey);
        var ownerLeases = new ZLinkProviderOwnerLeaseRepository(store);
        var owner =
                (ZLinkOwnerLeaseClaimed)
                        ownerLeases
                                .claim("owner-a", Duration.ofHours(1))
                                .toCompletableFuture()
                                .join();
        publishAggregateTarget(delegate, owner.token());
        var authorityA = authorityKey(authorityAContractKey);
        var authorityB = authorityKey(authorityBContractKey);
        var seed = encodedAuthorityRecord();
        var seeded =
                (systems.zlink.framework.locationprovider.ZLinkStoreWriteApplied)
                        delegate.write(
                                        new ZLinkStoreWriteRequest(
                                                List.of(),
                                                List.of(
                                                        new ZLinkStorePut(authorityA, seed, null),
                                                        new ZLinkStorePut(authorityB, seed, null))),
                                        () -> false)
                                .toCompletableFuture()
                                .join();
        String versionA = seeded.putVersions().get(authorityA).value();
        String versionB = seeded.putVersions().get(authorityB).value();
        var participantA =
                participant(authorityAContractKey, versionA, new byte[] {11}, new byte[] {12});
        var participantB =
                participant(authorityBContractKey, versionB, new byte[] {21}, new byte[] {22});
        var request =
                new ZLinkAggregatePrepareRequest(
                        new UUID(0, 11),
                        1,
                        List.of(participantA, participantB),
                        new ZLinkMeshNodeDescriptorKey("game", RoutingId.from("node-a")),
                        1,
                        ZLinkPlacementCapacityBundle.actor(1),
                        new ZLinkLocationOwnerToken(
                                owner.token().ownerId(), owner.token().leaseGeneration()));

        try (var paused = new PausedParticipantStore(delegate, authorityB)) {
            paused.start(request);
            byte[] installed =
                    assertInstanceOf(
                                    ZLinkStoreReadFound.class,
                                    delegate.read(authorityA, () -> false)
                                            .toCompletableFuture()
                                            .join())
                            .value()
                            .bytes();
            var repository = new ZLinkProviderAuthorityRepository(store);
            var result =
                    repository.prepareAggregate(request, () -> false).toCompletableFuture().join();

            assertTrue(
                    store.failingWrites > 0,
                    () -> "participant write was not intercepted; result=" + result);
            assertEquals(
                    ZLinkAggregateConflict.class,
                    result.getClass(),
                    () -> "unexpected prepare result: " + result);
            var retained =
                    assertInstanceOf(
                            ZLinkStoreReadFound.class,
                            delegate.read(authorityA, () -> false).toCompletableFuture().join());
            assertArrayEquals(installed, retained.value().bytes());
            var visible =
                    assertInstanceOf(
                            ZLinkAuthoritySnapshot.class,
                            repository
                                    .read(authorityAContractKey, () -> false)
                                    .toCompletableFuture()
                                    .join());
            assertEquals(versionA, visible.storeVersion());
            assertFalse(retained.value().version().value().equals(visible.storeVersion()));
        }
    }

    @Test
    void aggregatePrepareAdoptsPeerMarkerAfterAuthorityCounterCasConflict() {
        String authorityContractKey = ZLinkAuthorityKeyCodec.actor("authority-counter-race");
        var delegate =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                        .createEmpty();
        var store = new CounterContentionStore(delegate);
        var owner =
                (ZLinkOwnerLeaseClaimed)
                        new ZLinkProviderOwnerLeaseRepository(store)
                                .claim("owner-a", Duration.ofHours(1))
                                .toCompletableFuture()
                                .join();
        publishAggregateTarget(delegate, owner.token());
        ZLinkStoreKey authority = authorityKey(authorityContractKey);
        putCounter(delegate, aggregateOwnerCounter(authorityContractKey), 2);
        var seeded =
                (systems.zlink.framework.locationprovider.ZLinkStoreWriteApplied)
                        delegate.write(
                                        new ZLinkStoreWriteRequest(
                                                List.of(),
                                                List.of(
                                                        new ZLinkStorePut(
                                                                authority,
                                                                encodedAuthorityRecord(),
                                                                null))),
                                        () -> false)
                                .toCompletableFuture()
                                .join();
        var participant =
                new ZLinkAggregateParticipant(
                        authorityContractKey,
                        1,
                        1,
                        seeded.putVersions().get(authority).value(),
                        ZLinkAuthorityGenerationTransition.NEW_OWNER,
                        sourceActorPayload(
                                ZLinkAuthorityKeyCodec.decode(authorityContractKey).id(),
                                owner.token(),
                                new ZLinkMeshNodeDescriptorKey("game", RoutingId.from("node-a")),
                                1),
                        new byte[] {12});
        var request =
                new ZLinkAggregatePrepareRequest(
                        new UUID(0, 12),
                        1,
                        List.of(participant),
                        new ZLinkMeshNodeDescriptorKey("game", RoutingId.from("node-a")),
                        1,
                        ZLinkPlacementCapacityBundle.actor(1),
                        owner.token());

        var result =
                new ZLinkProviderAuthorityRepository(store)
                        .prepareAggregate(request, () -> false)
                        .toCompletableFuture()
                        .join();

        assertTrue(
                store.publishedPeerMarker, "test store did not publish the contended marker write");
        assertTrue(
                result instanceof ZLinkAggregatePrepared
                        || result instanceof ZLinkAggregateAlreadyPrepared,
                () -> "marker CAS contention did not converge: " + result);
        var aggregate =
                (ZLinkStoreReadFound)
                        delegate.read(aggregateKey(request), () -> false)
                                .toCompletableFuture()
                                .join();
        assertInstanceOf(
                ZLinkAggregateAlreadyPrepared.class,
                new ZLinkProviderAuthorityRepository(store)
                        .prepareAggregate(request, () -> false)
                        .toCompletableFuture()
                        .join());
    }

    @Test
    void aggregatePrepareIgnoresAnotherIdsExhaustedCounter() throws Exception {
        var fixture =
                preparedFixture(
                        1, new UUID(0, 13), 1, ZLinkAuthorityGenerationTransition.NEW_OWNER);
        var actual =
                aggregateOwnerCounter(fixture.request().participants().getFirst().authorityKey());
        var unrelated = aggregateOwnerCounter(ZLinkAuthorityKeyCodec.actor("unrelated"));
        putCounter(fixture.store(), unrelated, Long.MAX_VALUE);

        var prepared =
                assertInstanceOf(
                        ZLinkAggregatePrepared.class,
                        fixture.repository()
                                .prepareAggregate(fixture.request(), () -> false)
                                .toCompletableFuture()
                                .join());

        assertCounterValue(fixture.store(), actual.value(), "3");
        assertCounterValue(fixture.store(), unrelated.value(), Long.toString(Long.MAX_VALUE));
        var repeated =
                assertInstanceOf(
                        ZLinkAggregateAlreadyPrepared.class,
                        fixture.repository()
                                .prepareAggregate(fixture.request(), () -> false)
                                .toCompletableFuture()
                                .join());
        assertEquals(prepared.fence(), repeated.fence());
    }

    @Test
    void aggregatePrepareLeavesExhaustedParticipantUnchanged() throws Exception {
        var fixture =
                preparedFixture(
                        1, new UUID(0, 15), 1, ZLinkAuthorityGenerationTransition.NEW_OWNER);
        var participant = fixture.request().participants().getFirst();
        var counter = aggregateOwnerCounter(participant.authorityKey());
        putCounter(fixture.store(), counter, Long.MAX_VALUE);

        assertInstanceOf(
                ZLinkAggregateGenerationExhausted.class,
                fixture.repository()
                        .prepareAggregate(fixture.request(), () -> false)
                        .toCompletableFuture()
                        .join());
        var current =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        fixture.store()
                                .read(authorityKey(participant.authorityKey()), () -> false)
                                .toCompletableFuture()
                                .join());
        assertEquals(participant.expectedStoreVersion(), current.value().version().value());
        assertCounterValue(fixture.store(), counter.value(), Long.toString(Long.MAX_VALUE));
    }

    @Test
    void adoptedAggregatePrepareClearsParticipantMarkerAfterLaterParticipantExhaustion()
            throws Exception {
        var fixture =
                preparedFixture(
                        2, new UUID(0, 16), 1, ZLinkAuthorityGenerationTransition.NEW_OWNER);
        var first = fixture.request().participants().getFirst();
        var second = fixture.request().participants().getLast();
        var firstKey = authorityKey(first.authorityKey());
        putCounter(fixture.store(), aggregateOwnerCounter(second.authorityKey()), Long.MAX_VALUE);

        try (var paused = new PausedParticipantStore(fixture.store(), firstKey)) {
            paused.start(fixture.request());
            assertInstanceOf(
                    ZLinkAggregateGenerationExhausted.class,
                    fixture.repository()
                            .prepareAggregate(fixture.request(), () -> false)
                            .toCompletableFuture()
                            .join());
            var current =
                    assertInstanceOf(
                            ZLinkStoreReadFound.class,
                            fixture.store()
                                    .read(firstKey, () -> false)
                                    .toCompletableFuture()
                                    .join());
            var visible =
                    assertInstanceOf(
                            ZLinkAuthoritySnapshot.class,
                            fixture.repository()
                                    .read(first.authorityKey(), () -> false)
                                    .toCompletableFuture()
                                    .join());
            assertEquals(current.value().version().value(), visible.storeVersion());
            assertEquals(
                    first.sourceAuthorityOwnerGeneration(), visible.authorityOwnerGeneration());
            assertCounterValue(
                    fixture.store(), aggregateOwnerCounter(first.authorityKey()).value(), "3");
        }
    }

    @Test
    void aggregatePrepareConflictsWhenTheParticipantFenceChangesDuringCounterContention() {
        var fixture =
                preparedFixture(
                        1, new UUID(0, 14), 1, ZLinkAuthorityGenerationTransition.NEW_OWNER);
        var participant = fixture.request().participants().getFirst();
        var store =
                new IndependentCounterContentionStore(
                        fixture.store(),
                        authorityKey(participant.authorityKey()),
                        "3",
                        encodedAuthorityRecord(),
                        aggregateOwnerCounter(participant.authorityKey()));

        var result =
                new ZLinkProviderAuthorityRepository(store)
                        .prepareAggregate(fixture.request(), () -> false)
                        .toCompletableFuture()
                        .join();

        assertTrue(store.bumpedCounter);
        assertInstanceOf(ZLinkAggregateConflict.class, result);
    }

    @RepeatedTest(20)
    void malformedParticipantFailsAggregateCommitWithoutStoreWrites() {
        var store =
                new FailingParticipantStore(
                        systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                                .createEmpty(),
                        null);
        var fixture =
                preparedFixture(
                        1,
                        UUID.randomUUID(),
                        1,
                        ZLinkAuthorityGenerationTransition.PRESERVE,
                        store);
        var valid = fixture.request();
        var participant = valid.participants().getFirst();
        var request =
                new ZLinkAggregatePrepareRequest(
                        valid.aggregateId(),
                        valid.aggregateGeneration(),
                        List.of(
                                new ZLinkAggregateParticipant(
                                        participant.authorityKey(),
                                        participant.objectGeneration(),
                                        participant.sourceAuthorityOwnerGeneration(),
                                        participant.expectedStoreVersion(),
                                        participant.ownerTransition(),
                                        new byte[] {1},
                                        participant.membershipMutation())),
                        valid.targetDescriptor(),
                        valid.targetDescriptorLifecycleGeneration(),
                        valid.capacityBundle(),
                        valid.targetOwner());
        var repository = fixture.repository();
        var prepared =
                assertInstanceOf(
                        ZLinkAggregatePrepared.class,
                        repository
                                .prepareAggregate(
                                        withPreparedAttempt(
                                                request,
                                                readCommitRepresentative(repository, request)),
                                        () -> false)
                                .toCompletableFuture()
                                .join());
        long writesBeforeCommit = store.writeAttempts;

        var failure =
                assertThrows(
                        java.util.concurrent.CompletionException.class,
                        () ->
                                repository
                                        .commitAggregate(
                                                prepared.fence(),
                                                List.of(),
                                                () -> false,
                                                fixture.request()
                                                        .participants()
                                                        .getFirst()
                                                        .authorityKey(),
                                                1,
                                                fixture.request()
                                                        .participants()
                                                        .getFirst()
                                                        .expectedStoreVersion())
                                        .toCompletableFuture()
                                        .join());

        assertAll(
                () ->
                        assertEquals(
                                ZLinkFrameworkErrorKind.DATA_LOST,
                                assertInstanceOf(ZLinkFrameworkException.class, failure.getCause())
                                        .kind()),
                () -> assertEquals(writesBeforeCommit, store.writeAttempts),
                () ->
                        assertEquals(
                                ZLinkAggregateAbortResult.ABORTED,
                                repository
                                        .abortAggregate(prepared.fence(), () -> false)
                                        .toCompletableFuture()
                                        .join()));
    }

    // The overlapping abort runs either while the first one still reads the inventory of the
    // prepared record, or once the first one is about to clear a marker.
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void overlappingAbortsBothFinishTheSameAggregate(boolean clearingMarker) {
        var fixture = preparedFixture(2, new UUID(0, 741), 1);
        var fence = prepareReplyFixture(fixture).fence();
        var overlapping = new ArrayList<ZLinkAggregateAbortResult>();
        var store =
                new OvertakenStore(
                        fixture.store(),
                        clearingMarker
                                ? firstRow(fixture)
                                : ZLinkAggregateInventoryStore.rootKey(fence),
                        () -> overlapping.add(abortAggregate(fixture.store(), fence, () -> false)));

        var first = abortAggregate(store, fence, () -> false);

        assertEquals(List.of(ZLinkAggregateAbortResult.ABORTED), overlapping);
        assertEquals(ZLinkAggregateAbortResult.ALREADY_ABORTED, first);
        for (var participant : fixture.request().participants()) {
            assertNull(
                    storedAuthority(fixture.store(), authorityKey(participant.authorityKey()))
                            .aggregate());
        }
        // One prefix covers the aggregate record and its inventory.
        var remaining =
                assertInstanceOf(
                        ZLinkStoreScanPageResult.class,
                        fixture.store()
                                .scan(
                                        new ZLinkStoreScanRequest("zlink:v11:aggregate", null, 10),
                                        () -> false)
                                .toCompletableFuture()
                                .join());
        assertEquals(List.of(), remaining.value().items());
    }

    @Test
    void abortClearsTheMarkerFromARowAnotherWriterChanged() {
        var fixture = preparedFixture(1, new UUID(0, 742), 1);
        var fence = prepareReplyFixture(fixture).fence();
        var row = firstRow(fixture);
        byte[] payload = changedPayload(fixture);
        var store =
                new OvertakenStore(
                        fixture.store(), row, () -> changePayload(fixture.store(), row, payload));

        assertEquals(ZLinkAggregateAbortResult.ABORTED, abortAggregate(store, fence, () -> false));

        var after = storedAuthority(fixture.store(), row);
        assertNull(after.aggregate());
        assertArrayEquals(payload, after.payload());
        assertEquals(2, store.writes);
    }

    @Test
    void abortDoesNotRetryTheMarkerAfterCancellation() {
        var fixture = preparedFixture(1, new UUID(0, 743), 1);
        var fence = prepareReplyFixture(fixture).fence();
        var row = firstRow(fixture);
        byte[] payload = changedPayload(fixture);
        var store =
                new OvertakenStore(
                        fixture.store(), row, () -> changePayload(fixture.store(), row, payload));

        // The cancellation is requested once the first marker write has conflicted.
        assertEquals(
                ZLinkAggregateAbortResult.STALE,
                abortAggregate(store, fence, () -> store.writes > 0));

        var after = storedAuthority(fixture.store(), row);
        assertNotNull(after.aggregate());
        assertArrayEquals(payload, after.payload());
        assertEquals(1, store.writes);
    }

    // A row that became unreadable is skipped, as the marker scan does. A readable row behind an
    // isolation marker rejects every write, so the abort must end instead of retrying.
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void abortEndsWhenTheMarkerRowIsIsolated(boolean readableAgain) {
        var fixture = preparedFixture(1, new UUID(0, 744), 1);
        var fence = prepareReplyFixture(fixture).fence();
        var row = firstRow(fixture);
        var authority = fixture.request().participants().getFirst().authorityKey();
        byte[] marked = storedValue(fixture.store(), row).bytes();
        byte[] broken = {'{'};
        var store =
                new OvertakenStore(
                        fixture.store(),
                        row,
                        () -> {
                            putRow(fixture.store(), row, broken);
                            if (!readableAgain) return;
                            assertUnreadable(
                                    "authority-0000",
                                    fixture.repository().read(authority, () -> false));
                            putRow(fixture.store(), row, marked);
                        });

        assertEquals(
                readableAgain ? ZLinkAggregateAbortResult.STALE : ZLinkAggregateAbortResult.ABORTED,
                abortAggregate(store, fence, () -> false));

        assertArrayEquals(
                readableAgain ? marked : broken, storedValue(fixture.store(), row).bytes());
        assertEquals(readableAgain ? 2 : 1, store.writes);
    }

    // Each cleanup ends after the read took the row and just before it reads the aggregate record
    // or, for "payload", the participant payload of the committed record.
    @ParameterizedTest
    @CsvSource({"aborted,false,1", "aborted,true,1", "committed,false,2", "payload,false,2"})
    void readResolvesTheRowAgainAfterAnOvertakingCleanup(
            String cleanup, boolean listed, long ownerGeneration) {
        var fixture =
                preparedFixture(
                        1, new UUID(0, 692), 1, ZLinkAuthorityGenerationTransition.NEW_OWNER);
        var fence = prepareReplyFixture(fixture).fence();
        var aggregate = aggregateKey(fixture.request());
        var store =
                switch (cleanup) {
                    case "aborted" ->
                            new OvertakenStore(
                                    fixture.store(), aggregate, () -> finishAbort(fixture, fence));
                    case "committed" ->
                            new OvertakenStore(
                                    fixture.store(),
                                    aggregate,
                                    () -> {
                                        commitFirst(fixture, fence);
                                        removeCommitted(fixture, fence);
                                    });
                    default ->
                            new OvertakenStore(
                                    new OvertakenStore(
                                            fixture.store(),
                                            aggregate,
                                            () -> commitFirst(fixture, fence)),
                                    firstPayloadKey(fence),
                                    () -> removeCommitted(fixture, fence));
                };

        var current = readFirst(store, fixture, listed).orElseThrow();

        assertEquals(ownerGeneration, current.authorityOwnerGeneration());
        assertEquals(0, current.aggregateGeneration());
        assertEquals(
                storedValue(fixture.store(), firstRow(fixture)).version().value(),
                current.storeVersion());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void readReportsMissingWhenTheRowIsDeletedAfterAnOvertakingCleanup(boolean listed) {
        var fixture = preparedFixture(1, new UUID(0, 693), 1);
        var fence = prepareReplyFixture(fixture).fence();
        var store =
                new OvertakenStore(
                        fixture.store(),
                        aggregateKey(fixture.request()),
                        () -> {
                            finishAbort(fixture, fence);
                            deleteRow(fixture.store(), firstRow(fixture));
                        });

        assertEquals(Optional.empty(), readFirst(store, fixture, listed));
    }

    // The row is deleted before the reservation resolves the current owner, or after that while it
    // reads the owner lease.
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void reserveConflictsWithMissingWhenTheRowIsDeletedAfterAnOvertakingCleanup(boolean ownerRead) {
        var fixture = preparedFixture(1, new UUID(0, 694), 1);
        var fence = prepareReplyFixture(fixture).fence();
        var store =
                new OvertakenStore(
                        fixture.store(),
                        ownerRead ? targetOwnerKey(fixture) : aggregateKey(fixture.request()),
                        () -> {
                            finishAbort(fixture, fence);
                            deleteRow(fixture.store(), firstRow(fixture));
                        });

        var conflict = assertInstanceOf(ZLinkObjectConflict.class, reserveFirst(store, fixture));

        assertInstanceOf(ZLinkAuthorityMissing.class, conflict.current());
    }

    // Another claim takes the missing row before the reservation writes it. The conflict then finds
    // that row relocating, and it is cleaned up and deleted before it is resolved.
    @Test
    void reserveSucceedsWhenTheConflictingRowIsDeletedAfterAnOvertakingCleanup() {
        var fixture = preparedFixture(1, new UUID(0, 696), 1);
        var fence = prepareReplyFixture(fixture).fence();
        var row = firstRow(fixture);
        byte[] marked = storedValue(fixture.store(), row).bytes();
        deleteRow(fixture.store(), row);
        var store =
                new OvertakenStore(
                        new OvertakenStore(
                                fixture.store(),
                                targetOwnerKey(fixture),
                                () -> putRow(fixture.store(), row, marked)),
                        aggregateKey(fixture.request()),
                        () -> {
                            finishAbort(fixture, fence);
                            deleteRow(fixture.store(), row);
                        });

        assertInstanceOf(ZLinkObjectReserved.class, reserveFirst(store, fixture));
    }

    // The row is readable again, but still isolated, when the read resolves it a second time.
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void readHidesTheRowIsolatedAfterAnOvertakingCleanup(boolean listed) {
        var fixture = preparedFixture(2, new UUID(0, 697), 1);
        var fence = prepareReplyFixture(fixture).fence();
        var row = firstRow(fixture);
        var participants = fixture.request().participants();
        var first = participants.getFirst().authorityKey();
        var store =
                new OvertakenStore(
                        fixture.store(),
                        aggregateKey(fixture.request()),
                        () -> {
                            finishAbort(fixture, fence);
                            byte[] readable = storedValue(fixture.store(), row).bytes();
                            putRow(fixture.store(), row, new byte[] {'{'});
                            assertUnreadable(
                                    "authority-0000",
                                    fixture.repository().read(first, () -> false));
                            putRow(fixture.store(), row, readable);
                        });

        if (listed) {
            assertEquals(
                    List.of(participants.getLast().authorityKey()),
                    listActors(store).stream().map(ZLinkAuthorityEntry::key).toList());
        } else {
            assertUnreadable(
                    "authority-0000",
                    new ZLinkProviderAuthorityRepository(store).read(first, () -> false));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void readFailsWhenAnAggregateValueIsLostBehindAnUnchangedRow(boolean payload)
            throws IOException {
        var fixture = preparedFixture(1, new UUID(0, 695), 1);
        var fence = prepareReplyFixture(fixture).fence();
        var aggregate = aggregateKey(fixture.request());
        if (payload) {
            var root =
                    (com.fasterxml.jackson.databind.node.ObjectNode)
                            new com.fasterxml.jackson.databind.ObjectMapper()
                                    .readTree(storedValue(fixture.store(), aggregate).bytes());
            root.put("state", "committed");
            putRow(fixture.store(), aggregate, ZLinkAggregateInventoryStore.canonical(root));
        }
        deleteRow(fixture.store(), payload ? firstPayloadKey(fence) : aggregate);

        for (boolean listed : List.of(false, true)) {
            var failure =
                    assertThrows(
                            java.util.concurrent.CompletionException.class,
                            () -> readFirst(fixture.store(), fixture, listed));
            assertEquals(
                    payload
                            ? ZLinkAggregateRelocationCoordinator.RelocationDataLostException.class
                            : IllegalStateException.class,
                    failure.getCause().getClass());
        }
    }

    private static Optional<ZLinkAuthoritySnapshot> readFirst(
            ZLinkLocationStore store, AggregateFixture fixture, boolean listed) {
        if (listed) {
            return listActors(store).stream().map(ZLinkAuthorityEntry::snapshot).findFirst();
        }
        var read =
                new ZLinkProviderAuthorityRepository(store)
                        .read(
                                fixture.request().participants().getFirst().authorityKey(),
                                () -> false)
                        .toCompletableFuture()
                        .join();
        return read instanceof ZLinkAuthoritySnapshot snapshot
                ? Optional.of(snapshot)
                : Optional.empty();
    }

    private static List<ZLinkAuthorityEntry> listActors(ZLinkLocationStore store) {
        return assertInstanceOf(
                        ZLinkAuthorityPage.class,
                        new ZLinkProviderAuthorityRepository(store)
                                .list("zla1:a:", Optional.empty(), 10, () -> false)
                                .toCompletableFuture()
                                .join())
                .items();
    }

    /** Reserves the first participant's Actor on a node of its own that accepts the Actor type. */
    private static ZLinkObjectReserveResult reserveFirst(
            ZLinkLocationStore store, AggregateFixture fixture) {
        var owner = fixture.request().targetOwner();
        var participant = fixture.request().participants().getFirst();
        var target =
                capacityDescriptor(
                        owner,
                        "game",
                        RoutingId.from("reserving-node"),
                        1,
                        List.of(
                                new ZLinkObjectCapability(
                                        ZLinkPlacementObjectKind.ACTOR,
                                        "actor",
                                        ZLinkObjectMaintenancePolicyKind.DISABLED,
                                        false,
                                        0)));
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                new ZLinkProviderDescriptorRepository(fixture.store())
                        .updateMeshNode(target, ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .join()
                        .status());
        return new ZLinkProviderAuthorityRepository(store)
                .reserve(
                        new ZLinkObjectReservationRequest(
                                ZLinkPlacementObjectKind.ACTOR,
                                participant.authorityKey(),
                                "actor",
                                systems.zlink.framework.testing.ZLinkTestCreationOperations.next(),
                                new ZLinkMeshNodeDescriptorKey(target.meshName(), target.rid()),
                                target.lifecycleGeneration(),
                                owner,
                                participant.authorityPayload(),
                                ZLinkPlacementCapacityBundle.actor(1)),
                        () -> false)
                .toCompletableFuture()
                .join();
    }

    private static ZLinkStoreKey targetOwnerKey(AggregateFixture fixture) {
        return ZLinkOwnerLeaseRecordCodec.key(fixture.request().targetOwner().ownerId());
    }

    private static void finishAbort(AggregateFixture fixture, ZLinkAggregateFence fence) {
        assertEquals(
                ZLinkAggregateAbortResult.ABORTED,
                abortAggregate(fixture.store(), fence, () -> false));
    }

    private static void commitFirst(AggregateFixture fixture, ZLinkAggregateFence fence) {
        var participant = fixture.request().participants().getFirst();
        assertEquals(
                ZLinkAggregateCommitResult.COMMITTED,
                fixture.repository()
                        .commitAggregate(
                                fence,
                                List.of(),
                                () -> false,
                                participant.authorityKey(),
                                1,
                                participant.expectedStoreVersion())
                        .toCompletableFuture()
                        .join());
    }

    private static void removeCommitted(AggregateFixture fixture, ZLinkAggregateFence fence) {
        assertTrue(
                fixture.repository()
                        .removeAggregateProgress(
                                fence,
                                storedValue(fixture.store(), aggregateKey(fixture.request()))
                                        .version()
                                        .value(),
                                () -> false)
                        .toCompletableFuture()
                        .join());
    }

    private static ZLinkStoreKey firstPayloadKey(ZLinkAggregateFence fence) {
        return new ZLinkStoreKey(
                "zlink:v11:aggregate-inventory:"
                        + fence.aggregateId()
                        + ":"
                        + fence.aggregateGeneration()
                        + ":participant:0:authorityPayload");
    }

    private static ZLinkAggregateAbortResult abortAggregate(
            ZLinkLocationStore store,
            ZLinkAggregateFence fence,
            java.util.function.BooleanSupplier cancelled) {
        return new ZLinkProviderAuthorityRepository(store)
                .abortAggregate(fence, cancelled::getAsBoolean)
                .toCompletableFuture()
                .join();
    }

    private static ZLinkStoreKey firstRow(AggregateFixture fixture) {
        return authorityKey(fixture.request().participants().getFirst().authorityKey());
    }

    private static ZLinkProviderAuthorityRepository.AuthorityRecord storedAuthority(
            ZLinkLocationStore store, ZLinkStoreKey row) {
        return ZLinkProviderAuthorityRepository.decode(storedValue(store, row).bytes());
    }

    private static byte[] changedPayload(AggregateFixture fixture) {
        var request = fixture.request();
        return sourceActorPayload(
                "authority-0000", request.targetOwner(), request.targetDescriptor(), 2);
    }

    private static void changePayload(ZLinkLocationStore store, ZLinkStoreKey row, byte[] payload) {
        putRow(store, row, authorityRecordWithPayload(storedValue(store, row).bytes(), payload));
    }

    private static void putRow(ZLinkLocationStore store, ZLinkStoreKey row, byte[] bytes) {
        assertInstanceOf(
                ZLinkStoreWriteApplied.class,
                store.write(
                                new ZLinkStoreWriteRequest(
                                        List.of(), List.of(new ZLinkStorePut(row, bytes, null))),
                                () -> false)
                        .toCompletableFuture()
                        .join());
    }

    private static void deleteRow(ZLinkLocationStore store, ZLinkStoreKey row) {
        assertInstanceOf(
                ZLinkStoreWriteApplied.class,
                store.write(
                                new ZLinkStoreWriteRequest(
                                        List.of(), List.of(new ZLinkStoreDelete(row))),
                                () -> false)
                        .toCompletableFuture()
                        .join());
    }

    /** Runs {@code overtake} to its end just before the first read or write of the key. */
    private static final class OvertakenStore implements ZLinkLocationStore {
        private final ZLinkLocationStore delegate;
        private final ZLinkStoreKey key;
        private Runnable overtake;
        private int writes;

        private OvertakenStore(ZLinkLocationStore delegate, ZLinkStoreKey key, Runnable overtake) {
            this.delegate = delegate;
            this.key = key;
            this.overtake = overtake;
        }

        private void overtakeOnce() {
            var first = overtake;
            overtake = () -> {};
            first.run();
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey requested, ZLinkStoreCancellation cancellation) {
            if (requested.equals(key)) overtakeOnce();
            return delegate.read(requested, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            if (request.mutations().stream().noneMatch(mutation -> mutation.key().equals(key))) {
                return delegate.write(request, cancellation);
            }
            overtakeOnce();
            return delegate.write(request, cancellation)
                    .thenApply(
                            result -> {
                                writes++;
                                return result;
                            });
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return delegate.scan(request, cancellation);
        }
    }

    @Test
    void aggregateCommitRetriesAConditionalWriteConflict() throws IOException {
        assertAggregateCommitRetriesAConditionalWriteConflict(false);
    }

    @RepeatedTest(20)
    void aggregateCommitStoresApplicationPayloadForWrappedPreservedParticipant()
            throws IOException {
        assertAggregateCommitRetriesAConditionalWriteConflict(true);
    }

    private static void assertAggregateCommitRetriesAConditionalWriteConflict(boolean wrapped)
            throws IOException {
        var delegate =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                        .createEmpty();
        var store = new FailingParticipantStore(delegate, null, true);
        var owner =
                (ZLinkOwnerLeaseClaimed)
                        new ZLinkProviderOwnerLeaseRepository(store)
                                .claim("owner-a", Duration.ofHours(1))
                                .toCompletableFuture()
                                .join();
        String authorityAContractKey = ZLinkAuthorityKeyCodec.actor("authority-a");
        var authorityKey = authorityKey(authorityAContractKey);
        var basePayload =
                new ZLinkActorAuthorityPayloadCodec()
                        .encode(
                                ZLinkActorAuthorityPayloadCodec.State.READY,
                                "Actor",
                                "actor-a",
                                "spot-a",
                                1,
                                1,
                                owner.token().ownerId(),
                                owner.token().leaseGeneration(),
                                "game",
                                RoutingId.from("node-a"),
                                1);
        var seed =
                (systems.zlink.framework.locationprovider.ZLinkStoreWriteApplied)
                        delegate.write(
                                        new ZLinkStoreWriteRequest(
                                                List.of(),
                                                List.of(
                                                        new ZLinkStorePut(
                                                                authorityKey,
                                                                encodedAuthorityRecord(basePayload),
                                                                null))),
                                        () -> false)
                                .toCompletableFuture()
                                .join();
        String version = seed.putVersions().get(authorityKey).value();
        var relocationRequest =
                new ZLinkAggregateRelocationCoordinator.Request(
                        new UUID(0, 9),
                        1,
                        2,
                        List.of(
                                new ZLinkAggregateRelocationCoordinator.Participant(
                                        authorityAContractKey,
                                        ZLinkPlacementObjectKind.ACTOR,
                                        1,
                                        1,
                                        version,
                                        ZLinkAuthorityGenerationTransition.PRESERVE,
                                        basePayload,
                                        new byte[0])),
                        ZLinkRelocationStreamFixture.receive(goldenRoot()),
                        new ZLinkMeshNodeDescriptorKey("game", RoutingId.from("node-a")),
                        1,
                        ZLinkPlacementCapacityBundle.actor(1),
                        owner.token(),
                        version);
        byte[] sealedPayload =
                wrapped
                        ? ZLinkLegacyRelocationAuthorityFixture.publish(
                                basePayload,
                                relocationRequest,
                                ZLinkAuthorityGenerationTransition.PRESERVE)
                        : basePayload;
        var participant =
                new ZLinkAggregateParticipant(
                        authorityAContractKey,
                        1,
                        1,
                        version,
                        ZLinkAuthorityGenerationTransition.PRESERVE,
                        sealedPayload,
                        new byte[] {'[', ']'});
        var request =
                new ZLinkAggregatePrepareRequest(
                        relocationRequest.aggregateId(),
                        relocationRequest.aggregateGeneration(),
                        List.of(participant),
                        relocationRequest.targetDescriptor(),
                        relocationRequest.targetDescriptorLifecycleGeneration(),
                        relocationRequest.capacityBundle(),
                        relocationRequest.targetOwner());
        publishAggregateTarget(delegate, owner.token(), 2);
        var repository = new ZLinkProviderAuthorityRepository(store);
        assertInstanceOf(
                ZLinkAggregatePrepared.class,
                repository
                        .prepareAggregate(
                                withPreparedAttempt(
                                        request, readCommitRepresentative(repository, request)),
                                () -> false)
                        .toCompletableFuture()
                        .join());
        var result =
                new ZLinkProviderAuthorityRepository(store)
                        .commitAggregate(
                                new ZLinkAggregateFence(
                                        request.aggregateId(), request.aggregateGeneration()),
                                java.util.List.of(),
                                () -> false,
                                authorityAContractKey,
                                1,
                                version)
                        .toCompletableFuture()
                        .join();

        assertEquals(ZLinkAggregateCommitResult.COMMITTED, result);
        assertEquals(1, store.failingCommits);
        assertEquals(
                ZLinkAggregateCommitResult.ALREADY_COMMITTED,
                repository
                        .commitAggregate(
                                new ZLinkAggregateFence(
                                        request.aggregateId(), request.aggregateGeneration()),
                                java.util.List.of(),
                                () -> false,
                                authorityAContractKey,
                                1,
                                version)
                        .toCompletableFuture()
                        .join());
        var visible =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        repository
                                .read(authorityAContractKey, () -> false)
                                .toCompletableFuture()
                                .join());
        var stored =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        delegate.read(authorityKey, () -> false).toCompletableFuture().join());
        var record =
                new com.fasterxml.jackson.databind.ObjectMapper().readTree(stored.value().bytes());
        assertArrayEquals(basePayload, record.path("payload").binaryValue());
        assertArrayEquals(basePayload, visible.payload());
    }

    @RepeatedTest(20)
    void committedAggregateReadProjectsSealedSourcePayloadBeforeNormalization() {
        assertAll(
                () ->
                        assertCommittedAggregateReadProjectsSealedSourcePayload(
                                ZLinkPlacementObjectKind.USER_SPOT),
                () ->
                        assertCommittedAggregateReadProjectsSealedSourcePayload(
                                ZLinkPlacementObjectKind.ACTOR));
    }

    @Test
    void committedMarkerSurvivesStoreFailureAndRepeatedStoreVersionConflicts() {
        assertCommittedAggregateReadProjectsSealedSourcePayload(
                ZLinkPlacementObjectKind.USER_SPOT, true);
    }

    private static void assertCommittedAggregateReadProjectsSealedSourcePayload(
            ZLinkPlacementObjectKind kind) {
        assertCommittedAggregateReadProjectsSealedSourcePayload(kind, false);
    }

    @Test
    void hostCommitReturnsBeforeTheFirstMarkerWrite() {
        assertCommittedAggregateReadProjectsSealedSourcePayload(
                ZLinkPlacementObjectKind.USER_SPOT, false, true);
    }

    @Test
    void lostCommitReplyStillAllowsPhysicalMarkerRemoval() {
        assertCommittedAggregateReadProjectsSealedSourcePayload(
                ZLinkPlacementObjectKind.USER_SPOT, true, true);
    }

    private static void assertCommittedAggregateReadProjectsSealedSourcePayload(
            ZLinkPlacementObjectKind kind, boolean injectFailure) {
        assertCommittedAggregateReadProjectsSealedSourcePayload(kind, injectFailure, false);
    }

    private static void assertCommittedAggregateReadProjectsSealedSourcePayload(
            ZLinkPlacementObjectKind kind, boolean injectFailure, boolean host) {
        var store =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                        .createEmpty();
        var repository = new ZLinkProviderLocationRepository(store);
        var sourceOwner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                repository
                                        .claimOwnerLease("source-owner", Duration.ofHours(1))
                                        .toCompletableFuture()
                                        .join())
                        .token();
        var targetOwner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                repository
                                        .claimOwnerLease("target-owner", Duration.ofHours(1))
                                        .toCompletableFuture()
                                        .join())
                        .token();
        boolean actor = kind == ZLinkPlacementObjectKind.ACTOR;
        String type = actor ? "actor" : "room";
        String id = "moving-object";
        String key = actor ? ZLinkAuthorityKeyCodec.actor(id) : ZLinkAuthorityKeyCodec.spot(id);
        var capability =
                new ZLinkObjectCapability(
                        kind,
                        type,
                        ZLinkObjectMaintenancePolicyKind.DISABLED,
                        false,
                        actor ? 0 : 1);
        var source =
                capacityDescriptor(
                        sourceOwner, "game", RoutingId.from("source"), 1, List.of(capability));
        var target =
                capacityDescriptor(
                        targetOwner, "game", RoutingId.from("target"), 1, List.of(capability));
        for (var node : List.of(source, target)) {
            assertEquals(
                    ZLinkLocationWriteStatus.STORED,
                    repository
                            .updateMeshNode(node, ZLinkLocationWriteIntent.NEW_CLAIM)
                            .toCompletableFuture()
                            .join()
                            .status());
        }
        var sourceDescriptor = new ZLinkMeshNodeDescriptorKey(source.meshName(), source.rid());
        var targetDescriptor = new ZLinkMeshNodeDescriptorKey(target.meshName(), target.rid());
        var bundle =
                actor
                        ? ZLinkPlacementCapacityBundle.actor(1)
                        : ZLinkPlacementCapacityBundle.spot(kind, type, 1);
        byte[] payload =
                actor
                        ? sourceActorPayload(
                                id, sourceOwner, sourceDescriptor, source.lifecycleGeneration())
                        : new ZLinkServiceAuthorityPayloadCodec()
                                .encodeUser(
                                        ZLinkServiceAuthorityPayloadCodec.State.READY,
                                        type,
                                        id,
                                        sourceOwner.ownerId(),
                                        sourceOwner.leaseGeneration(),
                                        source.meshName(),
                                        source.rid(),
                                        source.lifecycleGeneration());
        var reservation =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                repository
                                        .reserve(
                                                new ZLinkObjectReservationRequest(
                                                        kind,
                                                        key,
                                                        type,
                                                        systems.zlink.framework.testing
                                                                .ZLinkTestCreationOperations
                                                                .forKind(kind),
                                                        sourceDescriptor,
                                                        source.lifecycleGeneration(),
                                                        sourceOwner,
                                                        payload,
                                                        bundle),
                                                () -> false)
                                        .toCompletableFuture()
                                        .join())
                        .reservation();
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                repository
                        .commit(reservation, payload, null, () -> false)
                        .toCompletableFuture()
                        .join());
        var current =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        repository.read(key, () -> false).toCompletableFuture().join());
        var request =
                new ZLinkAggregatePrepareRequest(
                        UUID.randomUUID(),
                        1,
                        List.of(
                                new ZLinkAggregateParticipant(
                                        key,
                                        current.objectGeneration(),
                                        current.authorityOwnerGeneration(),
                                        current.storeVersion(),
                                        ZLinkAuthorityGenerationTransition.NEW_OWNER,
                                        payload,
                                        new byte[] {'[', ']'})),
                        targetDescriptor,
                        target.lifecycleGeneration(),
                        bundle,
                        targetOwner);
        var prepared =
                assertInstanceOf(
                        ZLinkAggregatePrepared.class,
                        repository
                                .prepareAggregate(
                                        withPreparedAttempt(request, current), () -> false)
                                .toCompletableFuture()
                                .join());
        assertArrayEquals(
                payload,
                assertInstanceOf(
                                ZLinkAuthoritySnapshot.class,
                                repository.read(key, () -> false).toCompletableFuture().join())
                        .payload());

        var conflicts = new AtomicLong();
        var normalizationEntered = new CompletableFuture<Void>();
        var releaseNormalization = new CompletableFuture<Void>();
        var rowKey = authorityKey(key);
        var loseReply = new java.util.concurrent.atomic.AtomicBoolean(host && injectFailure);
        var heldStore =
                new ZLinkLocationStore() {
                    @Override
                    public CompletionStage<ZLinkStoreReadResult> read(
                            ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
                        return store.read(key, cancellation);
                    }

                    @Override
                    public CompletionStage<ZLinkStoreWriteResult> write(
                            ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
                        if (loseReply.compareAndSet(true, false)) {
                            return store.write(request, cancellation)
                                    .thenApply(
                                            result -> {
                                                assertInstanceOf(
                                                        ZLinkStoreWriteApplied.class, result);
                                                throw new IllegalStateException(
                                                        "Commit reply lost");
                                            });
                        }
                        if (request.mutations().stream()
                                .anyMatch(
                                        mutation ->
                                                mutation instanceof ZLinkStorePut put
                                                        && put.key().equals(rowKey))) {
                            normalizationEntered.complete(null);
                            if (host || !injectFailure) {
                                return releaseNormalization.thenCompose(
                                        ignored -> store.write(request, cancellation));
                            }
                            if (conflicts.getAndIncrement() == 0) {
                                return releaseNormalization.thenCompose(
                                        ignored ->
                                                CompletableFuture.failedFuture(
                                                        new IllegalStateException(
                                                                "Marker write unavailable")));
                            }
                            if (conflicts.get() <= 12) {
                                return CompletableFuture.completedFuture(
                                        new ZLinkStoreWriteConflict(Instant.now()));
                            }
                        }
                        return store.write(request, cancellation);
                    }

                    @Override
                    public CompletionStage<ZLinkStoreScanResult> scan(
                            ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
                        return store.scan(request, cancellation);
                    }
                };
        if (host) {
            var targetStore = new ZLinkProviderLocationRepository(heldStore);
            try {
                CompletableFuture<Void> cleanup;
                if (injectFailure) {
                    var coordinator =
                            new ZLinkAggregateRelocationCoordinator(targetStore, ignored -> true);
                    var participant =
                            new ZLinkAggregateRelocationCoordinator.Participant(
                                    key,
                                    kind,
                                    current.objectGeneration(),
                                    current.authorityOwnerGeneration(),
                                    current.storeVersion(),
                                    ZLinkAuthorityGenerationTransition.NEW_OWNER,
                                    payload,
                                    new byte[] {'[', ']'});
                    var move =
                            new ZLinkAggregateRelocationCoordinator.Request(
                                    request.aggregateId(),
                                    request.aggregateGeneration(),
                                    1,
                                    List.of(participant),
                                    ZLinkRelocationStreamFixture.receive(goldenRoot()),
                                    targetDescriptor,
                                    target.lifecycleGeneration(),
                                    bundle,
                                    targetOwner,
                                    current.storeVersion());
                    var attempt =
                            new ZLinkAggregateRelocationCoordinator.Prepared(
                                    prepared.fence(), move, request.inventoryDigest());
                    var published =
                            coordinator
                                    .commit(attempt, List.of(), () -> false)
                                    .toCompletableFuture()
                                    .orTimeout(5, TimeUnit.SECONDS)
                                    .join();
                    assertEquals(prepared.fence(), published.fence());
                    assertFalse(loseReply.get());
                    var snapshot =
                            assertInstanceOf(
                                    ZLinkAuthoritySnapshot.class,
                                    targetStore
                                            .read(key, () -> false)
                                            .toCompletableFuture()
                                            .join());
                    assertEquals(targetOwner.ownerId(), snapshot.ownerId());
                    assertTargetPayload(actor, snapshot.payload(), target);
                    assertNotNull(storedAuthority(store, rowKey).aggregate());
                    cleanup =
                            coordinator
                                    .normalizePublished(attempt, () -> false)
                                    .toCompletableFuture();
                } else {
                    var outcomes =
                            List.of(
                                    ZLinkAggregateCommitResult.COMMITTED,
                                    ZLinkAggregateCommitResult.ALREADY_COMMITTED);
                    for (var expected : outcomes) {
                        var result =
                                targetStore.commitAggregate(
                                        prepared.fence(),
                                        List.of(),
                                        () -> false,
                                        key,
                                        1,
                                        current.storeVersion());
                        var committed = result.toCompletableFuture().orTimeout(5, TimeUnit.SECONDS);
                        assertEquals(expected, committed.join());
                        assertNotNull(storedAuthority(store, rowKey).aggregate());
                    }
                    cleanup =
                            targetStore
                                    .normalizeCommittedMarker(prepared.fence(), key, () -> false)
                                    .toCompletableFuture();
                }
                normalizationEntered.orTimeout(5, TimeUnit.SECONDS).join();
                assertFalse(cleanup.isDone());
                releaseNormalization.complete(null);
                cleanup.orTimeout(5, TimeUnit.SECONDS).join();
                assertNull(storedAuthority(store, rowKey).aggregate());
            } finally {
                releaseNormalization.complete(null);
            }
            return;
        }
        var committing = new ZLinkProviderAuthorityRepository(heldStore);
        var commit =
                committing
                        .commitAggregate(
                                prepared.fence(),
                                List.of(),
                                () -> false,
                                key,
                                1,
                                current.storeVersion())
                        .toCompletableFuture();
        try {
            normalizationEntered.orTimeout(5, TimeUnit.SECONDS).join();
            assertFalse(commit.isDone());
            var projected =
                    assertInstanceOf(
                            ZLinkAuthoritySnapshot.class,
                            committing.read(key, () -> false).toCompletableFuture().join());
            assertEquals(targetOwner.ownerId(), projected.ownerId());
            assertEquals(targetDescriptor, projected.allocation().descriptor());
            if (injectFailure) {
                releaseNormalization.complete(null);
                assertEquals(
                        ZLinkAggregateCommitResult.COMMITTED,
                        commit.orTimeout(5, TimeUnit.SECONDS).join());
                assertMarkerRecovery(committing, prepared, key, conflicts);
                var clean =
                        assertInstanceOf(
                                ZLinkAuthoritySnapshot.class,
                                committing.read(key, () -> false).toCompletableFuture().join());
                assertTargetPayload(actor, clean.payload(), target);
                return;
            }
            assertAll(
                    () -> assertTargetPayload(actor, projected.payload(), target),
                    () -> {
                        var reopened = new ZLinkProviderAuthorityRepository(store);
                        assertEquals(
                                ZLinkAggregateCommitResult.ALREADY_COMMITTED,
                                reopened.commitAggregate(
                                                prepared.fence(),
                                                List.of(),
                                                () -> false,
                                                key,
                                                1,
                                                current.storeVersion())
                                        .toCompletableFuture()
                                        .join());
                        var normalized =
                                assertInstanceOf(
                                        ZLinkAuthoritySnapshot.class,
                                        reopened.read(key, () -> false)
                                                .toCompletableFuture()
                                                .join());
                        assertTargetPayload(actor, normalized.payload(), target);
                    });
        } finally {
            releaseNormalization.complete(null);
        }
        assertEquals(
                ZLinkAggregateCommitResult.COMMITTED, commit.orTimeout(5, TimeUnit.SECONDS).join());
    }

    private static void assertMarkerRecovery(
            ZLinkProviderAuthorityRepository committing,
            ZLinkAggregatePrepared prepared,
            String key,
            AtomicLong conflicts) {
        for (int attempt = 0; attempt < 11; attempt++) {
            assertThrows(
                    java.util.concurrent.CompletionException.class,
                    () ->
                            committing
                                    .normalizeCommittedMarker(prepared.fence(), key, () -> false)
                                    .toCompletableFuture()
                                    .join());
        }
        committing
                .normalizeCommittedMarker(prepared.fence(), key, () -> false)
                .toCompletableFuture()
                .join();
        assertEquals(13, conflicts.get());
        committing
                .normalizeCommittedMarker(prepared.fence(), key, () -> false)
                .toCompletableFuture()
                .join();
        assertEquals(13, conflicts.get());
    }

    private static void assertTargetPayload(
            boolean actor, byte[] payload, ZLinkMeshNodeDescriptor target) {
        if (actor) {
            var decoded = new ZLinkActorAuthorityPayloadCodec().decode(payload).orElseThrow();
            assertAll(
                    "Actor authority payload",
                    () -> assertEquals(target.ownerId(), decoded.ownerId()),
                    () -> assertEquals(target.leaseGeneration(), decoded.ownerLeaseGeneration()),
                    () -> assertEquals(target.meshName(), decoded.meshName()),
                    () -> assertEquals(target.rid(), decoded.nodeRid()),
                    () -> assertEquals(target.lifecycleGeneration(), decoded.nodeGeneration()));
        } else {
            var decoded = new ZLinkServiceAuthorityPayloadCodec().decode(payload).orElseThrow();
            assertAll(
                    "UserSpot authority payload",
                    () -> assertEquals(target.ownerId(), decoded.ownerId()),
                    () -> assertEquals(target.leaseGeneration(), decoded.ownerLeaseGeneration()),
                    () -> assertEquals(target.meshName(), decoded.meshName()),
                    () -> assertEquals(target.rid(), decoded.nodeRid()),
                    () -> assertEquals(target.lifecycleGeneration(), decoded.nodeGeneration()));
        }
    }

    @Test
    void aggregateCommitDoesNotBecomeStaleAfterMoreThanSixtyFourTemporaryConflicts() {
        assertAggregateCommitSurvivesTemporaryConflicts(65, Duration.ZERO);
    }

    @Test
    void aggregateCommitDoesNotBecomeStaleAfterFiveSecondsOfProviderLatency() {
        assertAggregateCommitSurvivesTemporaryConflicts(1, Duration.ofMillis(5100));
    }

    private static void assertAggregateCommitSurvivesTemporaryConflicts(
            int conflictCount, Duration providerLatency) {
        var store =
                new TemporaryCommitConflictStore(
                        systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                                .createEmpty());
        var repository = new ZLinkProviderLocationRepository(store);
        var owner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                repository
                                        .claimOwnerLease("commit-owner", Duration.ofHours(1))
                                        .toCompletableFuture()
                                        .join())
                        .token();
        // The relocation stays on this node, so the target needs room for the reserved bundle
        // next to the Spot's own slot.
        var descriptor = capacityDescriptor(owner, "game", RoutingId.from("capacity-node"), 2);
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                repository
                        .updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .join()
                        .status());
        String key = ZLinkAuthorityKeyCodec.spot("temporary-conflict-spot");
        var reservation =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                repository
                                        .reserve(
                                                capacityRequest(key, descriptor, owner),
                                                () -> false)
                                        .toCompletableFuture()
                                        .join())
                        .reservation();
        byte[] payload =
                new systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec()
                        .encodeUser(
                                systems.zlink.framework.runtime.locations
                                        .ZLinkServiceAuthorityPayloadCodec.State.READY,
                                "room",
                                "temporary-conflict-spot",
                                owner.ownerId(),
                                owner.leaseGeneration(),
                                descriptor.meshName(),
                                descriptor.rid(),
                                descriptor.lifecycleGeneration());
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                repository
                        .commit(reservation, payload, null, () -> false)
                        .toCompletableFuture()
                        .join());
        var current =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        repository.read(key, () -> false).toCompletableFuture().join());
        var request =
                new ZLinkAggregateRelocationCoordinator.Request(
                        new UUID(0, 9),
                        1,
                        1,
                        List.of(
                                new ZLinkAggregateRelocationCoordinator.Participant(
                                        key,
                                        ZLinkPlacementObjectKind.USER_SPOT,
                                        current.objectGeneration(),
                                        current.authorityOwnerGeneration(),
                                        current.storeVersion(),
                                        ZLinkAuthorityGenerationTransition.PRESERVE,
                                        payload,
                                        new byte[] {'[', ']'})),
                        ZLinkRelocationStreamFixture.receive(goldenRoot()),
                        reservation.targetDescriptor(),
                        descriptor.lifecycleGeneration(),
                        ZLinkPlacementCapacityBundle.spot(
                                ZLinkPlacementObjectKind.USER_SPOT, "room", 1),
                        owner,
                        current.storeVersion());
        var coordinator = new ZLinkAggregateRelocationCoordinator(repository, ignored -> true);
        var prepared = coordinator.prepare(request, () -> false).toCompletableFuture().join();
        store.remainingConflicts = conflictCount;
        store.providerLatency = providerLatency;
        assertEquals(
                ZLinkAggregateCommitResult.COMMITTED,
                repository
                        .commitAggregate(
                                prepared.fence(),
                                java.util.List.of(),
                                () -> false,
                                key,
                                1,
                                prepared.expectedStoreVersion(key))
                        .toCompletableFuture()
                        .join());
        assertEquals(conflictCount, store.conflictsReturned);
    }

    private static final class TemporaryCommitConflictStore implements ZLinkLocationStore {
        private final ZLinkLocationStore delegate;
        private int remainingConflicts;
        private int conflictsReturned;
        private Duration providerLatency = Duration.ZERO;
        private java.util.function.Function<ZLinkStoreKey, CompletionStage<?>> beforeRead;

        private TemporaryCommitConflictStore(ZLinkLocationStore delegate) {
            this.delegate = delegate;
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            var callback = beforeRead;
            return callback == null
                    ? delegate.read(key, cancellation)
                    : callback.apply(key).thenCompose(ignored -> delegate.read(key, cancellation));
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            if (remainingConflicts == 0) {
                return delegate.write(request, cancellation);
            }
            remainingConflicts--;
            conflictsReturned++;
            if (providerLatency.isZero()) {
                return CompletableFuture.completedFuture(
                        new systems.zlink.framework.locationprovider.ZLinkStoreWriteConflict(
                                Instant.now()));
            }
            var result = new CompletableFuture<ZLinkStoreWriteResult>();
            CompletableFuture.delayedExecutor(
                            providerLatency.toMillis(), java.util.concurrent.TimeUnit.MILLISECONDS)
                    .execute(
                            () ->
                                    result.complete(
                                            new systems.zlink.framework.locationprovider
                                                    .ZLinkStoreWriteConflict(Instant.now())));
            return result;
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return delegate.scan(request, cancellation);
        }
    }

    private static byte[] encodedAuthorityRecord() {
        var descriptor = new ZLinkMeshNodeDescriptorKey("game", RoutingId.from("node-a"));
        return encodedAuthorityRecord(
                sourceActorPayload(
                        "seed", new ZLinkLocationOwnerToken("owner-a", 1), descriptor, 1));
    }

    static ZLinkObjectReservationRequest capacityRequest(
            String authorityKey,
            ZLinkMeshNodeDescriptor descriptor,
            ZLinkLocationOwnerToken owner) {
        return new ZLinkObjectReservationRequest(
                ZLinkPlacementObjectKind.USER_SPOT,
                authorityKey,
                "room",
                systems.zlink.framework.testing.ZLinkTestCreationOperations.next(),
                new ZLinkMeshNodeDescriptorKey(descriptor.meshName(), descriptor.rid()),
                descriptor.lifecycleGeneration(),
                owner,
                new ZLinkServiceAuthorityPayloadCodec()
                        .encodeUser(
                                ZLinkServiceAuthorityPayloadCodec.State.CREATING,
                                "room",
                                ZLinkAuthorityKeyCodec.decode(authorityKey).id(),
                                owner.ownerId(),
                                owner.leaseGeneration(),
                                descriptor.meshName(),
                                descriptor.rid(),
                                descriptor.lifecycleGeneration()),
                ZLinkPlacementCapacityBundle.spot(ZLinkPlacementObjectKind.USER_SPOT, "room", 1));
    }

    private static byte[] roomPayload(
            ZLinkObjectReservation reservation, ZLinkServiceAuthorityPayloadCodec.State state) {
        var owner = reservation.targetOwner();
        var target = reservation.targetDescriptor();
        return new ZLinkServiceAuthorityPayloadCodec()
                .encodeUser(
                        state,
                        "room",
                        ZLinkAuthorityKeyCodec.decode(reservation.authorityKey()).id(),
                        owner.ownerId(),
                        owner.leaseGeneration(),
                        target.meshName(),
                        target.rid(),
                        reservation.targetDescriptorLifecycleGeneration());
    }

    private static void assertCounterValue(ZLinkLocationStore provider, String key, String expected)
            throws Exception {
        var found =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        provider.read(new ZLinkStoreKey(key), () -> false)
                                .toCompletableFuture()
                                .get());
        assertEquals(
                expected,
                new String(found.value().bytes(), java.nio.charset.StandardCharsets.UTF_8));
    }

    private static ZLinkObjectReservation commitStaleAuthority(
            ZLinkProviderAuthorityRepository repository,
            ZLinkProviderDescriptorRepository descriptors,
            ZLinkMeshNodeDescriptor descriptor,
            ZLinkLocationOwnerToken owner,
            String authorityKey)
            throws Exception {
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                descriptors
                        .updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());
        var reservation =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                repository
                                        .reserve(
                                                capacityRequest(authorityKey, descriptor, owner),
                                                () -> false)
                                        .toCompletableFuture()
                                        .get())
                        .reservation();
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                repository
                        .commit(
                                reservation,
                                roomPayload(
                                        reservation, ZLinkServiceAuthorityPayloadCodec.State.READY),
                                null,
                                () -> false)
                        .toCompletableFuture()
                        .get());
        return reservation;
    }

    private static void assertDataLostActiveAuthority(
            ZLinkProviderAuthorityRepository repository,
            String authorityKey,
            ZLinkObjectReservation original,
            java.util.concurrent.Callable<ZLinkObjectReserveResult> result)
            throws Exception {
        // Location runtime §6.1: missing or underflowing capacity is DataLost.
        var failure = assertThrows(java.util.concurrent.ExecutionException.class, result::call);
        assertEquals(
                systems.zlink.framework.errors.ZLinkFrameworkErrorKind.DATA_LOST,
                assertInstanceOf(
                                systems.zlink.framework.errors.ZLinkFrameworkException.class,
                                failure.getCause())
                        .kind());
        var observed =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        repository.read(authorityKey, () -> false).toCompletableFuture().get());
        assertEquals(original.objectGeneration(), observed.objectGeneration());
        assertEquals(original.targetOwner().ownerId(), observed.ownerId());
        assertEquals(original.targetOwner().leaseGeneration(), observed.ownerLeaseGeneration());
        assertEquals(original.targetDescriptor(), observed.allocation().descriptor());
        assertArrayEquals(
                roomPayload(original, ZLinkServiceAuthorityPayloadCodec.State.READY),
                observed.payload());
    }

    private static void zeroCapacityRow(ZLinkLocationStore provider, ZLinkStoreKey key)
            throws Exception {
        provider.write(
                        new ZLinkStoreWriteRequest(
                                List.of(), List.of(new ZLinkStorePut(key, new byte[] {'0'}, null))),
                        () -> false)
                .toCompletableFuture()
                .get();
    }

    private static ZLinkMeshNodeDescriptor capacityDescriptor(ZLinkLocationOwnerToken owner) {
        return capacityDescriptor(owner, "game", RoutingId.from("capacity-node"));
    }

    private static ZLinkMeshNodeDescriptor capacityDescriptor(
            ZLinkLocationOwnerToken owner, String meshName, RoutingId nodeRid) {
        return capacityDescriptor(owner, meshName, nodeRid, 1);
    }

    private static ZLinkMeshNodeDescriptor capacityDescriptor(
            ZLinkLocationOwnerToken owner, String meshName, RoutingId nodeRid, int limit) {
        return capacityDescriptor(
                owner,
                meshName,
                nodeRid,
                limit,
                List.of(
                        new ZLinkObjectCapability(
                                ZLinkPlacementObjectKind.USER_SPOT,
                                "room",
                                ZLinkObjectMaintenancePolicyKind.DISABLED,
                                false,
                                limit)));
    }

    static ZLinkMeshNodeDescriptor capacityDescriptor(
            ZLinkLocationOwnerToken owner,
            String meshName,
            RoutingId nodeRid,
            int limit,
            List<ZLinkObjectCapability> capabilities) {
        return new ZLinkMeshNodeDescriptor(
                meshName,
                nodeRid,
                1,
                1,
                "tcp://127.0.0.1:7100",
                Map.of(),
                1,
                capabilities,
                ZLinkMeshNodeObjectRole.SERVER,
                Optional.of("capacity-node-entry-00000000-0000-4000-8000-000000000001"),
                100,
                new ZLinkPlacementCapacity(
                        new ZLinkCapacityUsage(0, 0, limit),
                        new ZLinkCapacityUsage(0, 0, limit),
                        List.of()),
                new ZLinkActivationConcurrency(0, 64),
                Optional.empty(),
                ZLinkFrameworkRuntimeState.SERVING,
                "capacity-security",
                owner.ownerId(),
                owner.leaseGeneration(),
                Instant.parse("2026-08-06T00:00:00Z"));
    }

    /** The relocation target ("game", node-a, lifecycle 1) that aggregate fixtures prepare to. */
    private static void publishAggregateTarget(
            ZLinkLocationStore provider, ZLinkLocationOwnerToken owner) {
        publishAggregateTarget(provider, owner, 1);
    }

    private static void publishAggregateTarget(
            ZLinkLocationStore provider, ZLinkLocationOwnerToken owner, int limit) {
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                new ZLinkProviderDescriptorRepository(provider)
                        .updateMeshNode(
                                capacityDescriptor(owner, "game", RoutingId.from("node-a"), limit),
                                ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .join()
                        .status());
    }

    private static byte[] encodedAuthorityRecord(byte[] payload) {
        var allocation =
                new ZLinkPlacementAllocation(
                        ZLinkPlacementAllocationState.ACTIVE,
                        ZLinkPlacementObjectKind.ACTOR,
                        "actor",
                        new ZLinkMeshNodeDescriptorKey("game", RoutingId.from("node-a")),
                        1,
                        ZLinkPlacementCapacityBundle.actor(1));
        return ZLinkProviderAuthorityRepository.encode(
                new ZLinkProviderAuthorityRepository.AuthorityRecord(
                        payload, 1, 1, "owner-a", 1, allocation, Optional.empty()));
    }

    record AggregateFixture(
            ZLinkLocationStore store,
            ZLinkProviderAuthorityRepository repository,
            ZLinkAggregatePrepareRequest request) {}

    private static ZLinkStoreKey aggregateOwnerCounter(String authorityKey) {
        return new ZLinkStoreKey(generationKey(AUTHORITY_OWNER_COUNTER_KEY, authorityKey));
    }

    private static void putCounter(ZLinkLocationStore store, ZLinkStoreKey key, long count) {
        assertInstanceOf(
                ZLinkStoreWriteApplied.class,
                store.write(
                                new ZLinkStoreWriteRequest(
                                        List.of(),
                                        List.of(
                                                new ZLinkStorePut(
                                                        key,
                                                        Long.toString(count)
                                                                .getBytes(
                                                                        java.nio.charset
                                                                                .StandardCharsets
                                                                                .UTF_8),
                                                        null))),
                                () -> false)
                        .toCompletableFuture()
                        .join());
    }

    static AggregateFixture preparedFixture(int count, UUID id, long generation) {
        return preparedFixture(count, id, generation, ZLinkAuthorityGenerationTransition.PRESERVE);
    }

    private static AggregateFixture preparedFixture(
            int count, UUID id, long generation, ZLinkAuthorityGenerationTransition transition) {
        return preparedFixture(
                count,
                id,
                generation,
                transition,
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                        .createEmpty(),
                encodedAuthorityRecord());
    }

    private static AggregateFixture preparedFixture(
            int count,
            UUID id,
            long generation,
            ZLinkAuthorityGenerationTransition transition,
            ZLinkLocationStore store) {
        return preparedFixture(count, id, generation, transition, store, encodedAuthorityRecord());
    }

    private static AggregateFixture preparedFixture(
            int count,
            UUID id,
            long generation,
            ZLinkAuthorityGenerationTransition transition,
            byte[] seed) {
        return preparedFixture(
                count,
                id,
                generation,
                transition,
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                        .createEmpty(),
                seed);
    }

    private static AggregateFixture preparedFixture(
            int count,
            UUID id,
            long generation,
            ZLinkAuthorityGenerationTransition transition,
            ZLinkLocationStore store,
            byte[] seed) {
        var owner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                new ZLinkProviderOwnerLeaseRepository(store)
                                        .claim("owner-a", Duration.ofHours(1))
                                        .toCompletableFuture()
                                        .join())
                        .token();
        publishAggregateTarget(store, owner, count * 2);
        var target = new ZLinkMeshNodeDescriptorKey("game", RoutingId.from("node-a"));
        putCounter(
                store,
                actorCapacityKey(target.meshName(), target.rid().toString(), "active"),
                count);
        var participants = new ArrayList<ZLinkAggregateParticipant>();
        for (int index = 0; index < count; index++) {
            String actorId = "authority-%04d".formatted(index);
            String key = ZLinkAuthorityKeyCodec.actor(actorId);
            byte[] authorityPayload = sourceActorPayload(actorId, owner, target, 1);
            var stored =
                    assertInstanceOf(
                            systems.zlink.framework.locationprovider.ZLinkStoreWriteApplied.class,
                            store.write(
                                            new ZLinkStoreWriteRequest(
                                                    List.of(),
                                                    List.of(
                                                            new ZLinkStorePut(
                                                                    authorityKey(key),
                                                                    authorityRecordWithPayload(
                                                                            seed, authorityPayload),
                                                                    null))),
                                            () -> false)
                                    .toCompletableFuture()
                                    .join());
            if (transition == ZLinkAuthorityGenerationTransition.NEW_OWNER) {
                putCounter(store, aggregateOwnerCounter(key), 2);
            }
            participants.add(
                    new ZLinkAggregateParticipant(
                            key,
                            1,
                            1,
                            stored.putVersions().get(authorityKey(key)).value(),
                            transition,
                            authorityPayload,
                            new byte[] {12}));
        }
        return new AggregateFixture(
                store,
                new ZLinkProviderAuthorityRepository(store),
                new ZLinkAggregatePrepareRequest(
                        id,
                        generation,
                        participants,
                        target,
                        1,
                        ZLinkPlacementCapacityBundle.actor(count),
                        owner));
    }

    private static byte[] authorityRecordWithPayload(byte[] seed, byte[] payload) {
        var json = new com.fasterxml.jackson.databind.ObjectMapper();
        try {
            var record = (com.fasterxml.jackson.databind.node.ObjectNode) json.readTree(seed);
            var payloadRecord =
                    (com.fasterxml.jackson.databind.node.ObjectNode)
                            json.readTree(encodedAuthorityRecord(payload));
            record.set("payload", payloadRecord.path("payload"));
            return json.writeValueAsBytes(record);
        } catch (java.io.IOException failure) {
            throw new IllegalStateException(
                    "aggregate fixture authority payload is invalid", failure);
        }
    }

    private static final class PausedParticipantStore implements ZLinkLocationStore, AutoCloseable {
        private final ZLinkLocationStore delegate;
        private final ZLinkStoreKey pauseKey;
        private final CompletableFuture<ZLinkStoreWriteResult> release = new CompletableFuture<>();
        private CompletableFuture<ZLinkAggregatePrepareResult> prepare;
        private boolean entered;
        private final CompletableFuture<Void> entrySignal = new CompletableFuture<>();

        private PausedParticipantStore(ZLinkLocationStore delegate, ZLinkStoreKey pauseKey) {
            this.delegate = delegate;
            this.pauseKey = pauseKey;
        }

        private void start(ZLinkAggregatePrepareRequest request) {
            prepare =
                    new ZLinkProviderAuthorityRepository(this)
                            .prepareAggregate(request, () -> false)
                            .toCompletableFuture();
            entrySignal.orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
            assertTrue(entered, "prepare did not reach the participant write boundary");
            assertFalse(prepare.isDone());
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            return delegate.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            if (!entered
                    && request.mutations().stream()
                            .anyMatch(
                                    mutation ->
                                            mutation instanceof ZLinkStorePut put
                                                    && put.key().equals(pauseKey))) {
                entered = true;
                entrySignal.complete(null);
                return release;
            }
            return delegate.write(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return delegate.scan(request, cancellation);
        }

        @Override
        public void close() {
            release.complete(
                    new systems.zlink.framework.locationprovider.ZLinkStoreWriteConflict(
                            Instant.now()));
            if (prepare != null) prepare.orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        }
    }

    private static ZLinkAggregateParticipant participant(
            String key, String version, byte[] authorityPayload, byte[] membershipMutation) {
        return new ZLinkAggregateParticipant(
                key,
                3,
                5,
                version,
                ZLinkAuthorityGenerationTransition.PRESERVE,
                authorityPayload,
                membershipMutation);
    }

    private static byte[] sourceActorPayload(
            String actorId,
            ZLinkLocationOwnerToken owner,
            ZLinkMeshNodeDescriptorKey descriptor,
            long nodeGeneration) {
        return new ZLinkActorAuthorityPayloadCodec()
                .encode(
                        ZLinkActorAuthorityPayloadCodec.State.READY,
                        "actor",
                        actorId,
                        "spot",
                        1,
                        1,
                        owner.ownerId(),
                        owner.leaseGeneration(),
                        descriptor.meshName(),
                        descriptor.rid(),
                        nodeGeneration);
    }

    // Mirrors the production ZLinkProviderAuthorityRepository.authorityKey()
    // canonical preimage (21-location-runtime.md#2.4) so direct-seeded rows
    // land where the aggregate/reserve/commit code paths actually look.
    private static ZLinkStoreKey authorityKey(String key) {
        var identity = ZLinkAuthorityKeyCodec.decode(key);
        return new ZLinkStoreKey("authority\0" + identity.kind() + "\0" + identity.id());
    }

    static ZLinkStoreKey aggregateKey(ZLinkAggregatePrepareRequest request) {
        return new ZLinkStoreKey(
                "zlink:v11:aggregate:"
                        + request.aggregateId()
                        + ":"
                        + request.aggregateGeneration());
    }

    static byte[] goldenRoot() {
        return ZLinkCanonicalRelocationAuthorityStateCodecTestAccess.goldenRoot(new UUID(0, 9));
    }

    private static final class OwnerLeaseExpiryStore implements ZLinkLocationStore {
        private final ZLinkLocationStore delegate;
        private final ZLinkStoreKey ownerKey;
        private final boolean expired;

        private OwnerLeaseExpiryStore(
                ZLinkLocationStore delegate, String ownerId, boolean expired) {
            this.delegate = delegate;
            this.ownerKey = ZLinkOwnerLeaseRecordCodec.key(ownerId);
            this.expired = expired;
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            return delegate.read(key, cancellation)
                    .thenApply(
                            read -> {
                                if (!key.equals(ownerKey)
                                        || !(read instanceof ZLinkStoreReadFound found)) {
                                    return read;
                                }
                                var value = found.value();
                                return new ZLinkStoreReadFound(
                                        new ZLinkStoreValue(
                                                value.bytes(),
                                                value.version(),
                                                expired
                                                        ? value.storeNow()
                                                        : value.storeNow()
                                                                .plus(Duration.ofMinutes(1)),
                                                value.storeNow()));
                            });
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            return delegate.write(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return delegate.scan(request, cancellation);
        }
    }

    private static final class FailingParticipantStore implements ZLinkLocationStore {
        private final ZLinkLocationStore delegate;
        private final ZLinkStoreKey failingKey;
        private boolean failCommitOnce;
        private int failingWrites;
        private int failingCommits;
        private long writeAttempts;

        private FailingParticipantStore(ZLinkLocationStore delegate, String failingAuthority) {
            this(delegate, failingAuthority, false);
        }

        private FailingParticipantStore(
                ZLinkLocationStore delegate, String failingAuthority, boolean failCommitOnce) {
            this.delegate = delegate;
            this.failingKey = failingAuthority == null ? null : authorityKey(failingAuthority);
            this.failCommitOnce = failCommitOnce;
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            return delegate.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            writeAttempts++;
            boolean writesFailingParticipant =
                    failingKey != null
                            && request.mutations().stream()
                                    .anyMatch(
                                            mutation ->
                                                    mutation instanceof ZLinkStorePut put
                                                            && put.key().equals(failingKey));
            boolean writesCommittedAggregate =
                    failCommitOnce
                            && request.mutations().stream()
                                    .anyMatch(
                                            mutation ->
                                                    mutation instanceof ZLinkStorePut put
                                                            && put.bytes().length > 0
                                                            && put.key()
                                                                    .value()
                                                                    .startsWith(
                                                                            "zlink:v11:aggregate:")
                                                            && new String(
                                                                            put.bytes(),
                                                                            java.nio.charset
                                                                                    .StandardCharsets
                                                                                    .UTF_8)
                                                                    .contains(
                                                                            "\"state\":\"committed\""));
            if (writesFailingParticipant || writesCommittedAggregate) {
                if (writesFailingParticipant) {
                    failingWrites++;
                }
                if (writesCommittedAggregate) failingCommits++;
                failCommitOnce = false;
                return CompletableFuture.completedFuture(
                        new systems.zlink.framework.locationprovider.ZLinkStoreWriteConflict(
                                Instant.now()));
            }
            return delegate.write(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return delegate.scan(request, cancellation);
        }
    }

    private static final class CounterContentionStore implements ZLinkLocationStore {
        private final ZLinkLocationStore delegate;
        private boolean publishedPeerMarker;

        private CounterContentionStore(ZLinkLocationStore delegate) {
            this.delegate = delegate;
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            return delegate.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            boolean reservesAuthorityOwnerGeneration =
                    !publishedPeerMarker
                            && request.mutations().stream()
                                    .anyMatch(
                                            mutation ->
                                                    mutation instanceof ZLinkStorePut put
                                                            && put.key()
                                                                    .value()
                                                                    .startsWith(
                                                                            AUTHORITY_OWNER_COUNTER_KEY
                                                                                    + '\0'));
            if (!reservesAuthorityOwnerGeneration) {
                return delegate.write(request, cancellation);
            }
            publishedPeerMarker = true;
            return delegate.write(request, cancellation)
                    .thenApply(
                            applied -> {
                                assertInstanceOf(ZLinkStoreWriteApplied.class, applied);
                                return new systems.zlink.framework.locationprovider
                                        .ZLinkStoreWriteConflict(Instant.now());
                            });
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return delegate.scan(request, cancellation);
        }
    }

    private static final class IndependentCounterContentionStore implements ZLinkLocationStore {
        private final ZLinkStoreKey counterKey;

        private final ZLinkLocationStore delegate;
        private final ZLinkStoreKey authorityKey;
        private final String counterValue;
        private final byte[] changedParticipant;
        private boolean bumpedCounter;

        private IndependentCounterContentionStore(
                ZLinkLocationStore delegate,
                ZLinkStoreKey authorityKey,
                String counterValue,
                byte[] changedParticipant,
                ZLinkStoreKey counterKey) {
            this.counterKey = counterKey;
            this.delegate = delegate;
            this.authorityKey = authorityKey;
            this.counterValue = counterValue;
            this.changedParticipant = changedParticipant;
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            return delegate.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            boolean writesCounterAndParticipant =
                    !bumpedCounter
                            && request.mutations().stream()
                                    .filter(ZLinkStorePut.class::isInstance)
                                    .map(ZLinkStorePut.class::cast)
                                    .map(ZLinkStorePut::key)
                                    .anyMatch(counterKey::equals)
                            && request.mutations().stream()
                                    .filter(ZLinkStorePut.class::isInstance)
                                    .map(ZLinkStorePut.class::cast)
                                    .map(ZLinkStorePut::key)
                                    .anyMatch(authorityKey::equals);
            if (!writesCounterAndParticipant) {
                return delegate.write(request, cancellation);
            }
            bumpedCounter = true;
            var mutations =
                    new ArrayList<systems.zlink.framework.locationprovider.ZLinkStoreMutation>();
            mutations.add(
                    new ZLinkStorePut(
                            counterKey,
                            counterValue.getBytes(java.nio.charset.StandardCharsets.UTF_8),
                            null));
            if (changedParticipant != null) {
                mutations.add(new ZLinkStorePut(authorityKey, changedParticipant, null));
            }
            return delegate.write(new ZLinkStoreWriteRequest(List.of(), mutations), cancellation)
                    .thenCompose(ignored -> delegate.write(request, cancellation));
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return delegate.scan(request, cancellation);
        }
    }
}
