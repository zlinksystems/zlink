package systems.zlink.framework.runtime.internal.locations;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreDelete;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreReadFound;
import systems.zlink.framework.locationprovider.ZLinkStoreReadMissing;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreVersionCondition;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteConflict;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.locations.ZLinkObjectCapability;
import systems.zlink.framework.locations.ZLinkObjectMaintenancePolicyKind;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.internal.service.ZLinkRelocationStreamFixture;
import systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryProviderLocationStore;
import systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec;
import systems.zlink.framework.spots.ZLinkSpotKind;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicBoolean;

final class ZLinkAggregateRelocationAttemptTest {
    static final ZLinkStoreCancellation OPEN = () -> false;
    static final ZLinkAggregateFence FENCE = new ZLinkAggregateFence(new UUID(0, 9), 1);
    static final String PRIMARY = ZLinkAuthorityKeyCodec.spot("attempt-a");
    static final String MEMBER = ZLinkAuthorityKeyCodec.actor("attempt-b");

    @RepeatedTest(20)
    void provider() {
        exercise(
                () ->
                        new ZLinkProviderLocationRepository(
                                new ZLinkInMemoryProviderLocationStore()));
    }

    @RepeatedTest(20)
    void inMemory() {
        exercise(ZLinkInMemoryLocationStore::new);
    }

    @Test
    void providerCommitLosesToAttemptReplacementAfterReadingTheRepresentative() {
        var provider = new PausedCommitProvider();
        var fixture = new Fixture(new ZLinkProviderLocationRepository(provider));
        var first = fixture.prepare(1, fixture.captured, fixture.target).join();
        var observed = fixture.read(PRIMARY);
        provider.pauseNextMarkerWrite.set(true);
        var staleCommit = fixture.coordinator.commit(first, List.of(), OPEN).toCompletableFuture();
        try {
            CompletableFuture.anyOf(provider.entered, staleCommit).join();
            assertTrue(provider.entered.isDone());
            var second = fixture.prepare(2, observed, fixture.target).join();
            provider.resume.complete(null);
            assertConflict(staleCommit::join);
            fixture.coordinator.commit(second, List.of(), OPEN).toCompletableFuture().join();
        } finally {
            provider.resume.complete(null);
        }
    }

    static final class PausedCommitProvider implements ZLinkLocationStore {
        private final ZLinkLocationStore delegate;

        PausedCommitProvider() {
            this(new ZLinkInMemoryProviderLocationStore());
        }

        PausedCommitProvider(ZLinkLocationStore delegate) {
            this.delegate = delegate;
        }

        private final AtomicBoolean pauseNextMarkerWrite = new AtomicBoolean();
        private final AtomicBoolean failInventoryDelete = new AtomicBoolean();
        private final AtomicBoolean failSourceRemoval = new AtomicBoolean();
        ZLinkStoreKey pauseRow;
        ZLinkStoreKey failRow;
        final CompletableFuture<ZLinkStoreWriteResult> resumedWrite = new CompletableFuture<>();
        private final CompletableFuture<ZLinkStoreWriteRequest> entered = new CompletableFuture<>();
        private final CompletableFuture<Void> resume = new CompletableFuture<>();

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            return delegate.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            return delegate.scan(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            for (var mutation : request.mutations()) {
                if (mutation instanceof ZLinkStoreDelete delete
                        && delete.key().value().startsWith("zlink:v11:aggregate-inventory:")
                        && failInventoryDelete.compareAndSet(true, false)) {
                    return CompletableFuture.failedFuture(
                            new IllegalStateException("inventory cleanup failed"));
                }
                if (!(mutation instanceof ZLinkStorePut put)) continue;
                if (put.key().equals(ZLinkProviderAuthorityRepository.authorityKey(PRIMARY))
                        && failSourceRemoval.compareAndSet(true, false)) {
                    return CompletableFuture.failedFuture(
                            new IllegalStateException("source progress removal failed"));
                }
                if (put.key().equals(failRow)) {
                    failRow = null;
                    return CompletableFuture.failedFuture(
                            new IllegalStateException("normalization stopped"));
                }
                if (put.key().equals(pauseRow)
                        || (put.key().equals(ZLinkProviderAuthorityRepository.aggregateKey(FENCE))
                                && pauseNextMarkerWrite.compareAndSet(true, false))) {
                    pauseRow = null;
                    entered.complete(request);
                    return resume.thenCompose(ignored -> delegate.write(request, cancellation))
                            .whenComplete(
                                    (result, failure) -> {
                                        if (failure == null) resumedWrite.complete(result);
                                        else resumedWrite.completeExceptionally(failure);
                                    });
                }
            }
            return delegate.write(request, cancellation);
        }
    }

    /** Relocation §4.4: only the owner's abort lets the source resume its retained work. */
    @Test
    void onlyTheOwnerAbortsItsRelocation() {
        for (ZLinkLocationRepository store :
                List.of(
                        new ZLinkInMemoryLocationStore(),
                        new ZLinkProviderLocationRepository(
                                new ZLinkInMemoryProviderLocationStore()))) {
            var fixture = new Fixture(store);
            var prepared = fixture.prepare(1, fixture.captured, fixture.target).join();
            fixture.coordinator.commit(prepared, List.of(), OPEN).toCompletableFuture().join();

            var failure =
                    assertThrows(
                            CompletionException.class,
                            () -> abortSource(fixture).join(),
                            "a source that lost its ownership cannot abort");
            assertInstanceOf(
                    ZLinkAggregateRelocationCoordinator.AuthorityConflictException.class,
                    failure.getCause());
            assertEquals(fixture.targetOwner.ownerId(), fixture.read(fixture.primary).ownerId());
        }
    }

    @Test
    void ownerAbortsItsRelocationAgainAndAfterItsRemoval() {
        var fixture = new Fixture(new ZLinkInMemoryLocationStore());
        abortSource(fixture).join();
        abortSource(fixture).join();
        assertTrue(fixture.read(fixture.primary).relocation().aborted());

        fixture.coordinator
                .clearStandaloneSourceProgress(
                        primary(fixture),
                        FENCE.aggregateId(),
                        fixture.owner.ownerId(),
                        fixture.owner.leaseGeneration(),
                        OPEN)
                .toCompletableFuture()
                .join();
        abortSource(fixture).join();
        assertEquals(null, fixture.read(fixture.primary).relocation());
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(
            strings = {"same relocation", "removed", "new owner", "unchanged version"})
    void sourceCleanupRechecksTheAuthorityAfterAWriteConflict(String concurrentChange) {
        var store = new ZLinkInMemoryLocationStore();
        var conflict = new java.util.concurrent.atomic.AtomicBoolean();
        var writes = new java.util.concurrent.atomic.AtomicInteger();
        var storeWithConflict =
                (ZLinkLocationRepository)
                        java.lang.reflect.Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, args) -> {
                                    if (conflict.get()
                                            && method.getName().equals("compareExchange")
                                            && writes.incrementAndGet() == 1) {
                                        var fixtureAuthority =
                                                (ZLinkAuthoritySnapshot)
                                                        store.read(PRIMARY, OPEN)
                                                                .toCompletableFuture()
                                                                .join();
                                        if (!concurrentChange.equals("unchanged version")) {
                                            var relocation =
                                                    concurrentChange.equals("removed")
                                                            ? null
                                                            : fixtureAuthority.relocation();
                                            store.compareExchange(
                                                            PRIMARY,
                                                            new ZLinkAuthorityExpectFound(
                                                                    fixtureAuthority
                                                                            .storeVersion()),
                                                            ZLinkAuthorityPut.relocation(
                                                                    fixtureAuthority.payload(),
                                                                    relocation),
                                                            OPEN)
                                                    .toCompletableFuture()
                                                    .join();
                                        }
                                        return CompletableFuture.completedFuture(
                                                new ZLinkAuthorityConflict(
                                                        (ZLinkAuthoritySnapshot)
                                                                store.read(PRIMARY, OPEN)
                                                                        .toCompletableFuture()
                                                                        .join()));
                                    }
                                    if (conflict.get()
                                            && writes.get() == 1
                                            && concurrentChange.equals("new owner")
                                            && method.getName().equals("read")) {
                                        var current =
                                                (ZLinkAuthoritySnapshot)
                                                        store.read(PRIMARY, OPEN)
                                                                .toCompletableFuture()
                                                                .join();
                                        return CompletableFuture.completedFuture(
                                                new ZLinkAuthoritySnapshot(
                                                        current.storeVersion(),
                                                        current.payload(),
                                                        current.objectGeneration(),
                                                        current.authorityOwnerGeneration(),
                                                        "new-owner",
                                                        current.ownerLeaseGeneration(),
                                                        current.allocation(),
                                                        current.pendingCreation(),
                                                        current.storeNow(),
                                                        current.relocation(),
                                                        current.aggregateGeneration(),
                                                        current.decodedAuthority()));
                                    }
                                    try {
                                        return method.invoke(store, args);
                                    } catch (java.lang.reflect.InvocationTargetException failure) {
                                        throw failure.getCause();
                                    }
                                });
        var fixture = new Fixture(storeWithConflict);
        abortSource(fixture).join();
        conflict.set(true);
        var cleanup =
                fixture.coordinator
                        .clearStandaloneSourceProgress(
                                primary(fixture),
                                FENCE.aggregateId(),
                                fixture.owner.ownerId(),
                                fixture.owner.leaseGeneration(),
                                OPEN)
                        .toCompletableFuture();
        if (concurrentChange.equals("unchanged version")) {
            var failure = assertThrows(CompletionException.class, cleanup::join);
            assertInstanceOf(
                    ZLinkAggregateRelocationCoordinator.AuthorityConflictException.class,
                    failure.getCause());
            assertEquals(1, writes.get());
            assertTrue(fixture.read(fixture.primary).relocation().aborted());
            return;
        }
        cleanup.join();
        assertEquals(
                concurrentChange.equals("same relocation") ? 2 : 1, writes.get(), concurrentChange);
        var current =
                (ZLinkAuthoritySnapshot) store.read(PRIMARY, OPEN).toCompletableFuture().join();
        if (concurrentChange.equals("new owner")) assertTrue(current.relocation().aborted());
        else assertEquals(null, current.relocation());
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
        "inMemory, clear",
        "inMemory, abort",
        "provider, clear",
        "provider, abort"
    })
    void expiredOwnerStopsSourceTerminalAfterOneWrite(String storeKind, String operation) {
        var now = new java.util.concurrent.atomic.AtomicReference<>(Instant.now());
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
        ZLinkLocationRepository store =
                storeKind.equals("inMemory")
                        ? new ZLinkInMemoryLocationStore(clock)
                        : new ZLinkProviderLocationRepository(
                                new ZLinkInMemoryProviderLocationStore(clock));
        var expired = new java.util.concurrent.atomic.AtomicBoolean();
        var writes = new java.util.concurrent.atomic.AtomicInteger();
        var tracked =
                (ZLinkLocationRepository)
                        java.lang.reflect.Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, args) -> {
                                    if (expired.get()
                                            && method.getName().equals("compareExchange")
                                            && writes.incrementAndGet() > 1) {
                                        return CompletableFuture.failedFuture(
                                                new AssertionError(
                                                        "source terminal repeated a write for the"
                                                                + " same authority version"));
                                    }
                                    try {
                                        return method.invoke(store, args);
                                    } catch (java.lang.reflect.InvocationTargetException failure) {
                                        throw failure.getCause();
                                    }
                                });
        var fixture = new Fixture(tracked);
        if (operation.equals("clear")) abortSource(fixture).join();
        now.set(now.get().plus(Duration.ofHours(2)));
        expired.set(true);
        var terminal =
                (operation.equals("clear")
                                ? fixture.coordinator.clearStandaloneSourceProgress(
                                        primary(fixture),
                                        FENCE.aggregateId(),
                                        fixture.owner.ownerId(),
                                        fixture.owner.leaseGeneration(),
                                        OPEN)
                                : fixture.coordinator.abortSourceProgress(
                                        primary(fixture),
                                        FENCE.aggregateId(),
                                        fixture.owner.ownerId(),
                                        fixture.owner.leaseGeneration(),
                                        OPEN))
                        .toCompletableFuture();
        var failure = assertThrows(CompletionException.class, terminal::join);
        var conflict =
                assertInstanceOf(
                        ZLinkAggregateRelocationCoordinator.AuthorityConflictException.class,
                        failure.getCause());
        var rejected = assertInstanceOf(ZLinkAuthorityConflict.class, conflict.result());
        assertEquals(
                systems.zlink.framework.errors.ZLinkFrameworkErrorKind.UNAVAILABLE,
                rejected.membershipFailure());
        assertEquals(1, writes.get());
        assertEquals(
                operation.equals("clear"), fixture.read(fixture.primary).relocation().aborted());
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"clear", "abort"})
    void missingRecordConflictFollowsFirstDecision(String operation) {
        var store = new ZLinkInMemoryLocationStore();
        var inject = new java.util.concurrent.atomic.AtomicBoolean();
        var missing = new java.util.concurrent.atomic.AtomicBoolean();
        var writes = new java.util.concurrent.atomic.AtomicInteger();
        var tracked =
                (ZLinkLocationRepository)
                        java.lang.reflect.Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, args) -> {
                                    if (inject.get()
                                            && method.getName().equals("compareExchange")
                                            && writes.incrementAndGet() == 1) {
                                        missing.set(true);
                                        return CompletableFuture.completedFuture(
                                                new ZLinkAuthorityConflict(
                                                        new ZLinkAuthorityMissing(Instant.now())));
                                    }
                                    if (missing.get()
                                            && method.getName().equals("read")
                                            && PRIMARY.equals(args[0])) {
                                        return CompletableFuture.completedFuture(
                                                new ZLinkAuthorityMissing(Instant.now()));
                                    }
                                    try {
                                        return method.invoke(store, args);
                                    } catch (java.lang.reflect.InvocationTargetException failure) {
                                        throw failure.getCause();
                                    }
                                });
        var fixture = new Fixture(tracked);
        if (operation.equals("clear")) abortSource(fixture).join();
        inject.set(true);
        var terminal =
                (operation.equals("clear")
                                ? fixture.coordinator.clearStandaloneSourceProgress(
                                        primary(fixture),
                                        FENCE.aggregateId(),
                                        fixture.owner.ownerId(),
                                        fixture.owner.leaseGeneration(),
                                        OPEN)
                                : fixture.coordinator.abortSourceProgress(
                                        primary(fixture),
                                        FENCE.aggregateId(),
                                        fixture.owner.ownerId(),
                                        fixture.owner.leaseGeneration(),
                                        OPEN))
                        .toCompletableFuture();
        if (operation.equals("clear")) {
            terminal.join();
        } else {
            var failure = assertThrows(CompletionException.class, terminal::join);
            var conflict =
                    assertInstanceOf(
                            ZLinkAggregateRelocationCoordinator.AuthorityConflictException.class,
                            failure.getCause());
            assertInstanceOf(ZLinkAuthorityMissing.class, conflict.result());
        }
        assertEquals(1, writes.get());
    }

    @Test
    void sourceTerminalReadsAgainWhenOnlyTheRelocationChanged() {
        var store = new ZLinkInMemoryLocationStore();
        var writes = new java.util.concurrent.atomic.AtomicInteger();
        var inject = new java.util.concurrent.atomic.AtomicBoolean();
        var tracked =
                (ZLinkLocationRepository)
                        java.lang.reflect.Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, args) -> {
                                    if (inject.get()
                                            && method.getName().equals("compareExchange")
                                            && writes.incrementAndGet() == 1) {
                                        // A prepared aggregate reports the version it had before.
                                        var current =
                                                (ZLinkAuthoritySnapshot)
                                                        store.read(PRIMARY, OPEN)
                                                                .toCompletableFuture()
                                                                .join();
                                        return CompletableFuture.completedFuture(
                                                new ZLinkAuthorityConflict(
                                                        new ZLinkAuthoritySnapshot(
                                                                current.storeVersion(),
                                                                current.payload(),
                                                                current.objectGeneration(),
                                                                current.authorityOwnerGeneration(),
                                                                current.ownerId(),
                                                                current.ownerLeaseGeneration(),
                                                                current.allocation(),
                                                                current.pendingCreation(),
                                                                current.storeNow(),
                                                                current.relocation()
                                                                        .phase("preparing"),
                                                                current.aggregateGeneration(),
                                                                current.decodedAuthority())));
                                    }
                                    try {
                                        return method.invoke(store, args);
                                    } catch (java.lang.reflect.InvocationTargetException failure) {
                                        throw failure.getCause();
                                    }
                                });
        var fixture = new Fixture(tracked);
        inject.set(true);
        abortSource(fixture).join();
        assertEquals(2, writes.get());
        assertTrue(fixture.read(fixture.primary).relocation().aborted());
    }

    private static ZLinkAggregateRelocationCoordinator.ExpectedParticipant primary(
            Fixture fixture) {
        return new ZLinkAggregateRelocationCoordinator.ExpectedParticipant(
                fixture.primary,
                fixture.captured.objectGeneration(),
                fixture.captured.authorityOwnerGeneration());
    }

    private static CompletableFuture<Void> abortSource(Fixture fixture) {
        return fixture.coordinator
                .abortSourceProgress(
                        primary(fixture),
                        FENCE.aggregateId(),
                        fixture.owner.ownerId(),
                        fixture.owner.leaseGeneration(),
                        OPEN)
                .toCompletableFuture();
    }

    @RepeatedTest(20)
    void inventoryCleanupFailureLeavesSameFenceRecordsAfterProgressRemoval() {
        assertInventoryDeleteFailureLeavesRecords(new ZLinkInMemoryProviderLocationStore());
    }

    static void assertInventoryDeleteFailureLeavesRecords(ZLinkLocationStore store) {
        var provider = new PausedCommitProvider(store);
        var fixture = new Fixture(new ZLinkProviderLocationRepository(provider));
        var sealFence = ZLinkAggregateFence.markerlessRelocation(FENCE.aggregateId());
        var records = inventoryItems(provider.delegate, sealFence);
        assertFalse(records.isEmpty());
        var primary =
                new ZLinkAggregateRelocationCoordinator.ExpectedParticipant(
                        fixture.primary,
                        fixture.captured.objectGeneration(),
                        fixture.captured.authorityOwnerGeneration());
        fixture.coordinator
                .abortSourceProgress(
                        primary,
                        FENCE.aggregateId(),
                        fixture.owner.ownerId(),
                        fixture.owner.leaseGeneration(),
                        OPEN)
                .toCompletableFuture()
                .join();

        provider.failInventoryDelete.set(true);
        fixture.coordinator
                .clearSourceProgress(
                        primary,
                        sealFence,
                        fixture.owner.ownerId(),
                        fixture.owner.leaseGeneration(),
                        OPEN)
                .toCompletableFuture()
                .join();

        assertFalse(provider.failInventoryDelete.get());
        assertEquals(null, fixture.read(fixture.primary).relocation());
        assertEquals(records.size(), inventoryItems(provider.delegate, sealFence).size());
    }

    @RepeatedTest(20)
    void clearingProgressAfterSealWithoutAggregateRecordDeletesSameFenceInventory() {
        var inMemory = new ZLinkInMemoryLocationStore();
        var provider = new ZLinkInMemoryProviderLocationStore();
        assertAll(
                () -> assertClearsSameFenceInventory(inMemory, inMemory),
                () ->
                        assertClearsSameFenceInventory(
                                new ZLinkProviderLocationRepository(provider), provider));
    }

    static void assertClearsSameFenceInventory(
            ZLinkLocationRepository repository, ZLinkLocationStore store) {
        var fixture = new Fixture(repository);
        var sealFence = ZLinkAggregateFence.markerlessRelocation(FENCE.aggregateId());
        assertEquals(FENCE.aggregateGeneration(), sealFence.aggregateGeneration());
        assertFalse(inventoryItems(store, sealFence).isEmpty());
        var primary =
                new ZLinkAggregateRelocationCoordinator.ExpectedParticipant(
                        fixture.primary,
                        fixture.captured.objectGeneration(),
                        fixture.captured.authorityOwnerGeneration());

        fixture.coordinator
                .abortSourceProgress(
                        primary,
                        FENCE.aggregateId(),
                        fixture.owner.ownerId(),
                        fixture.owner.leaseGeneration(),
                        OPEN)
                .toCompletableFuture()
                .join();
        fixture.coordinator
                .clearSourceProgress(
                        primary,
                        sealFence,
                        fixture.owner.ownerId(),
                        fixture.owner.leaseGeneration(),
                        OPEN)
                .toCompletableFuture()
                .join();

        assertTrue(inventoryItems(store, sealFence).isEmpty());
    }

    @RepeatedTest(20)
    void aggregateRecordKeepsInventoryUntilTerminalCleanup() {
        assertAggregateRecordKeepsInventory(new ZLinkInMemoryProviderLocationStore());
    }

    static void assertAggregateRecordKeepsInventory(ZLinkLocationStore store) {
        var fixture = new Fixture(new ZLinkProviderLocationRepository(store));
        fixture.prepare(1, fixture.captured, fixture.target).join();
        var records = inventoryItems(store, FENCE);
        assertFalse(records.isEmpty());
        var primary =
                new ZLinkAggregateRelocationCoordinator.ExpectedParticipant(
                        fixture.primary,
                        fixture.captured.objectGeneration(),
                        fixture.captured.authorityOwnerGeneration());
        fixture.coordinator
                .abortSourceProgress(
                        primary,
                        FENCE.aggregateId(),
                        fixture.owner.ownerId(),
                        fixture.owner.leaseGeneration(),
                        OPEN)
                .toCompletableFuture()
                .join();
        fixture.coordinator
                .clearSourceProgress(
                        primary,
                        FENCE,
                        fixture.owner.ownerId(),
                        fixture.owner.leaseGeneration(),
                        OPEN)
                .toCompletableFuture()
                .join();

        assertEquals(null, fixture.read(fixture.primary).relocation());
        assertEquals(records.size(), inventoryItems(store, FENCE).size());
        fixture.coordinator.abortPreparedFence(FENCE, OPEN).toCompletableFuture().join();
        assertTrue(inventoryItems(store, FENCE).isEmpty());
    }

    private static List<?> inventoryItems(ZLinkLocationStore provider, ZLinkAggregateFence fence) {
        return ((systems.zlink.framework.locationprovider.ZLinkStoreScanPageResult)
                        provider.scan(
                                        new ZLinkStoreScanRequest(
                                                "zlink:v11:aggregate-inventory:"
                                                        + fence.aggregateId()
                                                        + ":"
                                                        + fence.aggregateGeneration()
                                                        + ":",
                                                null,
                                                1_000),
                                        () -> false)
                                .toCompletableFuture()
                                .join())
                .value()
                .items();
    }

    @RepeatedTest(20)
    void sourceProgressRemovalFailurePropagates() {
        var provider = new PausedCommitProvider();
        var fixture = new Fixture(new ZLinkProviderLocationRepository(provider));
        fixture.prepare(1, fixture.captured, fixture.target).join();
        var primary =
                new ZLinkAggregateRelocationCoordinator.ExpectedParticipant(
                        fixture.primary,
                        fixture.captured.objectGeneration(),
                        fixture.captured.authorityOwnerGeneration());
        fixture.coordinator
                .abortSourceProgress(
                        primary,
                        FENCE.aggregateId(),
                        fixture.owner.ownerId(),
                        fixture.owner.leaseGeneration(),
                        OPEN)
                .toCompletableFuture()
                .join();

        provider.failSourceRemoval.set(true);
        var failure =
                assertThrows(
                        CompletionException.class,
                        () ->
                                fixture.coordinator
                                        .clearSourceProgress(
                                                primary,
                                                FENCE,
                                                fixture.owner.ownerId(),
                                                fixture.owner.leaseGeneration(),
                                                OPEN)
                                        .toCompletableFuture()
                                        .join());
        var unavailable =
                assertInstanceOf(ZLinkLocationStoreFailureException.class, failure.getCause());
        assertEquals("source progress removal failed", unavailable.getCause().getMessage());

        assertFalse(provider.failSourceRemoval.get());
        assertTrue(fixture.read(fixture.primary).relocation().aborted());
    }

    @Test
    void abortedAggregateClearsMatchingRelocationAndInventory() {
        var provider = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(provider);
        var fixture = new Fixture(repository);
        fixture.prepare(1, fixture.captured, fixture.target).join();

        ZLinkStoreKey aggregateKey = ZLinkProviderAuthorityRepository.aggregateKey(FENCE);
        var found =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        provider.read(aggregateKey, () -> false).toCompletableFuture().join());
        byte[] abortedBytes =
                new String(found.value().bytes(), java.nio.charset.StandardCharsets.UTF_8)
                        .replace("\"state\":\"prepared\"", "\"state\":\"aborted\"")
                        .getBytes(java.nio.charset.StandardCharsets.UTF_8);
        provider.write(
                        new ZLinkStoreWriteRequest(
                                List.of(
                                        new ZLinkStoreVersionCondition(
                                                aggregateKey, found.value().version())),
                                List.of(new ZLinkStorePut(aggregateKey, abortedBytes, null))),
                        () -> false)
                .toCompletableFuture()
                .join();

        // §8.2: aborted aggregate hides both marker and matching aggregate.relocation.
        var projected = fixture.read(fixture.primary);
        assertEquals(null, projected.relocation());

        // Cleanup removes marker + matching relocation in the same write, then inventory and
        // aggregate record.
        assertEquals(
                ZLinkAggregateAbortResult.ABORTED,
                repository.abortAggregate(FENCE, OPEN).toCompletableFuture().join());

        var rawPrimary =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        provider.read(
                                        ZLinkProviderAuthorityRepository.authorityKey(
                                                fixture.primary),
                                        () -> false)
                                .toCompletableFuture()
                                .join());
        String rawJson =
                new String(rawPrimary.value().bytes(), java.nio.charset.StandardCharsets.UTF_8);
        assertFalse(rawJson.contains("\"aggregate\""), rawJson);
        assertFalse(rawJson.contains("\"relocation\""), rawJson);
        assertTrue(inventoryItems(provider, FENCE).isEmpty());
        assertInstanceOf(
                ZLinkStoreReadMissing.class,
                provider.read(aggregateKey, () -> false).toCompletableFuture().join());

        // clearSourceProgress still finishes cleanly after marker+relocation removal.
        var primary =
                new ZLinkAggregateRelocationCoordinator.ExpectedParticipant(
                        fixture.primary,
                        fixture.captured.objectGeneration(),
                        fixture.captured.authorityOwnerGeneration());
        fixture.coordinator
                .clearSourceProgress(
                        primary,
                        FENCE,
                        fixture.owner.ownerId(),
                        fixture.owner.leaseGeneration(),
                        OPEN)
                .toCompletableFuture()
                .join();
        assertTrue(inventoryItems(provider, FENCE).isEmpty());
    }

    @Test
    void commitAndAttemptReplacementConvergeWhenCleanupRetiresInventory() {
        // 1. Concurrent cleanup during commit -> STALE (not DATA_LOST).
        {
            var backing = new ZLinkInMemoryProviderLocationStore();
            var rootKey = ZLinkAggregateInventoryStore.rootKey(FENCE);
            var cleanupTriggered = new AtomicBoolean();
            var repositoryRef =
                    new java.util.concurrent.atomic.AtomicReference<
                            ZLinkProviderLocationRepository>();
            ZLinkLocationStore intercept =
                    new ZLinkLocationStore() {
                        @Override
                        public CompletionStage<ZLinkStoreReadResult> read(
                                ZLinkStoreKey key,
                                systems.zlink.framework.locationprovider.ZLinkStoreCancellation c) {
                            if (key.equals(rootKey)
                                    && cleanupTriggered.compareAndSet(false, true)) {
                                return repositoryRef
                                        .get()
                                        .abortAggregate(FENCE, OPEN)
                                        .thenCompose(ignored -> backing.read(key, c));
                            }
                            return backing.read(key, c);
                        }

                        @Override
                        public CompletionStage<ZLinkStoreWriteResult> write(
                                ZLinkStoreWriteRequest request,
                                systems.zlink.framework.locationprovider.ZLinkStoreCancellation c) {
                            return backing.write(request, c);
                        }

                        @Override
                        public CompletionStage<ZLinkStoreScanResult> scan(
                                ZLinkStoreScanRequest request,
                                systems.zlink.framework.locationprovider.ZLinkStoreCancellation c) {
                            return backing.scan(request, c);
                        }
                    };
            var setupRepo = new ZLinkProviderLocationRepository(backing);
            repositoryRef.set(setupRepo);
            var fixture = new Fixture(setupRepo);
            var prepared = fixture.prepare(1, fixture.captured, fixture.target).join();
            var interceptedRepo = new ZLinkProviderLocationRepository(intercept);
            var result =
                    interceptedRepo
                            .commitAggregate(
                                    FENCE,
                                    List.of(),
                                    OPEN,
                                    fixture.primary,
                                    1L,
                                    prepared.expectedStoreVersion(fixture.primary))
                            .toCompletableFuture()
                            .join();
            assertEquals(ZLinkAggregateCommitResult.STALE, result);
            assertTrue(cleanupTriggered.get());
        }

        // 2. Concurrent cleanup during attempt replacement -> conflict (not DATA_LOST).
        {
            var backing = new ZLinkInMemoryProviderLocationStore();
            var rootKey = ZLinkAggregateInventoryStore.rootKey(FENCE);
            var cleanupTriggered = new AtomicBoolean();
            var setupRepo = new ZLinkProviderLocationRepository(backing);
            var fixture = new Fixture(setupRepo);
            fixture.prepare(1, fixture.captured, fixture.target).join();
            var observed = fixture.read(fixture.primary);
            ZLinkLocationStore intercept =
                    new ZLinkLocationStore() {
                        @Override
                        public CompletionStage<ZLinkStoreReadResult> read(
                                ZLinkStoreKey key,
                                systems.zlink.framework.locationprovider.ZLinkStoreCancellation c) {
                            if (key.equals(rootKey)
                                    && cleanupTriggered.compareAndSet(false, true)) {
                                return setupRepo
                                        .abortAggregate(FENCE, OPEN)
                                        .thenCompose(ignored -> backing.read(key, c));
                            }
                            return backing.read(key, c);
                        }

                        @Override
                        public CompletionStage<ZLinkStoreWriteResult> write(
                                ZLinkStoreWriteRequest request,
                                systems.zlink.framework.locationprovider.ZLinkStoreCancellation c) {
                            return backing.write(request, c);
                        }

                        @Override
                        public CompletionStage<ZLinkStoreScanResult> scan(
                                ZLinkStoreScanRequest request,
                                systems.zlink.framework.locationprovider.ZLinkStoreCancellation c) {
                            return backing.scan(request, c);
                        }
                    };
            var interceptedRepo = new ZLinkProviderLocationRepository(intercept);
            var replacementJson = observed.relocation().json();
            ((com.fasterxml.jackson.databind.node.ObjectNode) replacementJson.get("target"))
                    .put("attemptGeneration", "2");
            var replacement = new ZLinkAuthorityRelocation(replacementJson);
            var writeResult =
                    interceptedRepo
                            .compareExchange(
                                    fixture.primary,
                                    new ZLinkAuthorityExpectFound(observed.storeVersion()),
                                    ZLinkAuthorityPut.relocation(observed.payload(), replacement),
                                    OPEN)
                            .toCompletableFuture()
                            .join();
            assertInstanceOf(ZLinkAuthorityConflict.class, writeResult);
            assertTrue(cleanupTriggered.get());
        }

        // 3. True corruption (PREPARED aggregate intact, root missing) -> DATA_LOST for both.
        {
            var backing = new ZLinkInMemoryProviderLocationStore();
            var rootKey = ZLinkAggregateInventoryStore.rootKey(FENCE);
            var repo = new ZLinkProviderLocationRepository(backing);
            var fixture = new Fixture(repo);
            var prepared = fixture.prepare(1, fixture.captured, fixture.target).join();
            var observed = fixture.read(fixture.primary);
            backing.write(
                            new ZLinkStoreWriteRequest(
                                    List.of(), List.of(new ZLinkStoreDelete(rootKey))),
                            () -> false)
                    .toCompletableFuture()
                    .join();
            var commitError =
                    assertThrows(
                            CompletionException.class,
                            () ->
                                    repo.commitAggregate(
                                                    FENCE,
                                                    List.of(),
                                                    OPEN,
                                                    fixture.primary,
                                                    1L,
                                                    prepared.expectedStoreVersion(fixture.primary))
                                            .toCompletableFuture()
                                            .join());
            assertEquals(
                    systems.zlink.framework.errors.ZLinkFrameworkErrorKind.DATA_LOST,
                    assertInstanceOf(
                                    systems.zlink.framework.errors.ZLinkFrameworkException.class,
                                    commitError.getCause())
                            .kind());
            var replaceError =
                    assertThrows(
                            CompletionException.class,
                            () -> {
                                var replacementJson = observed.relocation().json();
                                ((com.fasterxml.jackson.databind.node.ObjectNode)
                                                replacementJson.get("target"))
                                        .put("attemptGeneration", "2");
                                repo.compareExchange(
                                                fixture.primary,
                                                new ZLinkAuthorityExpectFound(
                                                        observed.storeVersion()),
                                                ZLinkAuthorityPut.relocation(
                                                        observed.payload(),
                                                        new ZLinkAuthorityRelocation(
                                                                replacementJson)),
                                                OPEN)
                                        .toCompletableFuture()
                                        .join();
                            });
            assertEquals(
                    systems.zlink.framework.errors.ZLinkFrameworkErrorKind.DATA_LOST,
                    assertInstanceOf(
                                    systems.zlink.framework.errors.ZLinkFrameworkException.class,
                                    replaceError.getCause())
                            .kind());
        }
    }

    @Test
    void commitAdoptsAlreadyNormalizedTargetAfterCleanup() {
        var backing = new ZLinkInMemoryProviderLocationStore();
        var repo = new ZLinkProviderLocationRepository(backing);
        var fixture = new Fixture(repo);
        var prepared = fixture.prepare(1, fixture.captured, fixture.target).join();

        // Target commits, normalizes authorities, and deletes aggregate + inventory.
        var published =
                fixture.coordinator.commit(prepared, List.of(), OPEN).toCompletableFuture().join();
        fixture.coordinator.normalizePublished(prepared, OPEN).toCompletableFuture().join();
        fixture.coordinator.removeProgress(FENCE, OPEN).toCompletableFuture().join();
        assertTrue(inventoryItems(backing, FENCE).isEmpty());
        assertInstanceOf(
                ZLinkStoreReadMissing.class,
                backing.read(ZLinkProviderAuthorityRepository.aggregateKey(FENCE), () -> false)
                        .toCompletableFuture()
                        .join());

        // Retried commit after lost reply receives STALE from commitAggregate and must adopt the
        // normalized target authorities as Published without rolling back.
        var retried =
                fixture.coordinator.commit(prepared, List.of(), OPEN).toCompletableFuture().join();
        assertEquals(published.fence(), retried.fence());
        assertEquals(published.targetOwnerGenerations(), retried.targetOwnerGenerations());
    }

    @Test
    void abortedRelocationRetryDoesNotAdoptLaterNormalizedRelocationOnSameTarget()
            throws Exception {
        var backing = new ZLinkInMemoryProviderLocationStore();
        var repo = new ZLinkProviderLocationRepository(backing);
        var holdRead = new AtomicBoolean();
        var reachedRead = new CompletableFuture<Void>();
        var releaseRead = new CompletableFuture<Void>();
        var gatedRowKey = new java.util.concurrent.atomic.AtomicReference<ZLinkStoreKey>();
        ZLinkLocationStore gatedProvider =
                new ZLinkLocationStore() {
                    @Override
                    public CompletionStage<ZLinkStoreReadResult> read(
                            ZLinkStoreKey key,
                            systems.zlink.framework.locationprovider.ZLinkStoreCancellation c) {
                        if (key.equals(gatedRowKey.get()) && holdRead.compareAndSet(true, false)) {
                            reachedRead.complete(null);
                            return releaseRead.thenCompose(ignored -> backing.read(key, c));
                        }
                        return backing.read(key, c);
                    }

                    @Override
                    public CompletionStage<ZLinkStoreWriteResult> write(
                            ZLinkStoreWriteRequest request,
                            systems.zlink.framework.locationprovider.ZLinkStoreCancellation c) {
                        return backing.write(request, c);
                    }

                    @Override
                    public CompletionStage<ZLinkStoreScanResult> scan(
                            ZLinkStoreScanRequest request,
                            systems.zlink.framework.locationprovider.ZLinkStoreCancellation c) {
                        return backing.scan(request, c);
                    }
                };
        var fixture = new Fixture(repo);
        var preparedA = fixture.prepare(1, fixture.captured, fixture.target).join();
        gatedRowKey.set(
                ZLinkProviderAuthorityRepository.authorityKey(
                        preparedA.request().participants().getFirst().authorityKey()));
        // Abort A so A's commitAggregate receives STALE and probes normalized authority.
        repo.abortAggregate(FENCE, OPEN).toCompletableFuture().join();

        var stageActiveA = new AtomicBoolean(true);
        var gatedCoordinator =
                new ZLinkAggregateRelocationCoordinator(
                        new ZLinkProviderLocationRepository(gatedProvider), ignored -> true);
        holdRead.set(true);
        var pendingA =
                gatedCoordinator
                        .commit(preparedA, List.of(), OPEN, stageActiveA::get)
                        .toCompletableFuture();
        CompletableFuture.anyOf(reachedRead, pendingA)
                .get(10, java.util.concurrent.TimeUnit.SECONDS);
        assertTrue(
                reachedRead.isDone(),
                () ->
                        "expected read gate to be reached; pendingA="
                                + pendingA.handle(
                                                (v, e) ->
                                                        e != null
                                                                ? e.toString()
                                                                : String.valueOf(v))
                                        .getNow("running"));

        // While A's retry is held: A's target stage retires, and relocation B commits & normalizes
        // on the exact same target.
        stageActiveA.set(false);
        var fenceB = new ZLinkAggregateFence(FENCE.aggregateId(), 2);
        var expectedB =
                preparedA.request().participants().stream()
                        .map(
                                p -> {
                                    var cur = fixture.read(p.authorityKey());
                                    return new ZLinkAggregateRelocationCoordinator
                                            .ExpectedParticipant(
                                            p.authorityKey(),
                                            cur.objectGeneration(),
                                            cur.authorityOwnerGeneration());
                                })
                        .toList();
        fixture.coordinator
                .prepareSource(
                        expectedB,
                        fixture.primary,
                        fenceB,
                        1,
                        ZLinkAuthoritySnapshot::payload,
                        OPEN)
                .toCompletableFuture()
                .join();
        var capturedB =
                fixture.coordinator
                        .captureSource(expectedB, fixture.primary, fenceB, 1, OPEN)
                        .toCompletableFuture()
                        .join();
        var inventoryB =
                fixture.coordinator
                        .readSealedInventory(
                                fenceB, new ZLinkAuthorityEntry(fixture.primary, capturedB), OPEN)
                        .toCompletableFuture()
                        .join();
        var participantsB =
                inventoryB.stream()
                        .map(
                                inventoryEntry -> {
                                    var entry = inventoryEntry.authority();
                                    var row = entry.snapshot();
                                    return new ZLinkAggregateRelocationCoordinator.Participant(
                                            entry.key(),
                                            row.allocation().objectKind(),
                                            row.objectGeneration(),
                                            row.authorityOwnerGeneration(),
                                            inventoryEntry.expectedStoreVersion(),
                                            inventoryEntry.ownerTransition(),
                                            inventoryEntry.authorityPayload(),
                                            inventoryEntry.membershipMutation(),
                                            entry.key().equals(fixture.primary)
                                                    ? capturedB.storeVersion()
                                                    : inventoryEntry.expectedStoreVersion());
                                })
                        .toList();
        var requestB =
                new ZLinkAggregateRelocationCoordinator.Request(
                        fenceB.aggregateId(),
                        fenceB.aggregateGeneration(),
                        1L,
                        participantsB,
                        ZLinkRelocationStreamFixture.receive(
                                ZLinkProviderAuthorityRepositoryTest.goldenRoot()),
                        preparedA.request().targetDescriptor(),
                        preparedA.request().targetDescriptorLifecycleGeneration(),
                        preparedA.request().capacityBundle(),
                        preparedA.request().targetOwner(),
                        capturedB.relocation().coordinatorExpectedStoreVersion());
        var preparedB =
                fixture.coordinator.prepare(requestB, capturedB, OPEN).toCompletableFuture().join();
        fixture.coordinator.commit(preparedB, List.of(), OPEN).toCompletableFuture().join();
        fixture.coordinator.normalizePublished(preparedB, OPEN).toCompletableFuture().join();
        fixture.coordinator.removeProgress(fenceB, OPEN).toCompletableFuture().join();

        // Release A: must NOT adopt B's normalized row, and B stays active on target.
        releaseRead.complete(null);
        var failure = assertThrows(CompletionException.class, pendingA::join);
        assertInstanceOf(
                ZLinkAggregateRelocationCoordinator.AuthorityConflictException.class,
                failure.getCause());
        var afterB = fixture.read(fixture.primary);
        assertEquals(fixture.targetOwner.ownerId(), afterB.ownerId());
        assertEquals(
                fixture.captured.authorityOwnerGeneration() + 2, afterB.authorityOwnerGeneration());
        assertEquals(null, afterB.relocation());

        // Even with an active stage predicate, A's planned targetOwnerGeneration (+1) must not
        // adopt B's higher generation (+2).
        var higherGenFailure =
                assertThrows(
                        CompletionException.class,
                        () ->
                                fixture.coordinator
                                        .commit(preparedA, List.of(), OPEN, () -> true)
                                        .toCompletableFuture()
                                        .join());
        assertInstanceOf(
                ZLinkAggregateRelocationCoordinator.AuthorityConflictException.class,
                higherGenFailure.getCause());
    }

    @RepeatedTest(20)
    void standaloneSourceProgressRemovalFailurePropagates() {
        var provider = new PausedCommitProvider();
        var fixture = new Fixture(new ZLinkProviderLocationRepository(provider));
        fixture.prepare(1, fixture.captured, fixture.target).join();
        var primary =
                new ZLinkAggregateRelocationCoordinator.ExpectedParticipant(
                        fixture.primary,
                        fixture.captured.objectGeneration(),
                        fixture.captured.authorityOwnerGeneration());
        fixture.coordinator
                .abortSourceProgress(
                        primary,
                        FENCE.aggregateId(),
                        fixture.owner.ownerId(),
                        fixture.owner.leaseGeneration(),
                        OPEN)
                .toCompletableFuture()
                .join();

        provider.failSourceRemoval.set(true);
        var failure =
                assertThrows(
                        CompletionException.class,
                        () ->
                                fixture.coordinator
                                        .clearStandaloneSourceProgress(
                                                primary,
                                                FENCE.aggregateId(),
                                                fixture.owner.ownerId(),
                                                fixture.owner.leaseGeneration(),
                                                OPEN)
                                        .toCompletableFuture()
                                        .join());
        var unavailable =
                assertInstanceOf(ZLinkLocationStoreFailureException.class, failure.getCause());
        assertEquals("source progress removal failed", unavailable.getCause().getMessage());

        assertFalse(provider.failSourceRemoval.get());
        assertTrue(fixture.read(fixture.primary).relocation().aborted());
    }

    private static void exercise(java.util.function.Supplier<ZLinkLocationRepository> store) {
        assertAll(
                () -> replacesAttemptAndFencesCommit(new Fixture(store.get())),
                () -> onlyOneRequestAdvancesToTheSameAttempt(new Fixture(store.get())),
                () -> rejectsDifferentTarget(new Fixture(store.get())),
                () -> {
                    var fixture = new Fixture(store.get());
                    assertConflict(
                            () -> fixture.prepare(2, fixture.captured, fixture.target).join());
                });
    }

    private static void replacesAttemptAndFencesCommit(Fixture fixture) {
        var first = fixture.prepare(1, fixture.captured, fixture.target).join();
        var observed = fixture.read(PRIMARY);
        var member = fixture.read(MEMBER);
        var inventory =
                fixture.store
                        .readAggregateInventory(FENCE, first.inventoryDigest(), OPEN)
                        .toCompletableFuture()
                        .join();
        var restored =
                fixture.coordinator
                        .readCapturedAuthority(
                                FENCE.aggregateId(),
                                PRIMARY,
                                fixture.targetOwner,
                                fixture.target.rid(),
                                fixture.target.lifecycleGeneration(),
                                OPEN)
                        .toCompletableFuture()
                        .join();
        assertEquals(observed.storeVersion(), restored.snapshot().storeVersion());
        assertConflict(() -> fixture.prepare(3, observed, fixture.target).join());
        var second = fixture.prepare(2, observed, fixture.target).join();

        assertAll(
                () -> assertEquals(2, attemptOf(fixture.read(PRIMARY))),
                () -> assertEquals(observed.storeVersion(), fixture.read(PRIMARY).storeVersion()),
                () -> assertEquals(member.storeVersion(), fixture.read(MEMBER).storeVersion()),
                () -> assertEquals(member.relocation(), fixture.read(MEMBER).relocation()),
                () -> assertArrayEquals(first.inventoryDigest(), second.inventoryDigest()),
                () -> {
                    var after =
                            fixture.store
                                    .readAggregateInventory(FENCE, second.inventoryDigest(), OPEN)
                                    .toCompletableFuture()
                                    .join();
                    assertEquals(inventory.size(), after.size());
                    for (int index = 0; index < inventory.size(); index++) {
                        assertEquals(
                                inventory.get(index).expectedStoreVersion(),
                                after.get(index).expectedStoreVersion());
                        assertArrayEquals(
                                inventory.get(index).authorityPayload(),
                                after.get(index).authorityPayload());
                        assertArrayEquals(
                                inventory.get(index).membershipMutation(),
                                after.get(index).membershipMutation());
                    }
                },
                () ->
                        assertConflict(
                                () ->
                                        fixture.coordinator
                                                .commit(first, List.of(), OPEN)
                                                .toCompletableFuture()
                                                .join()));
        fixture.coordinator.commit(second, List.of(), OPEN).toCompletableFuture().join();
        assertEquals(2, attemptOf(fixture.read(PRIMARY)));
        assertConflict(
                () ->
                        fixture.coordinator
                                .commit(first, List.of(), OPEN)
                                .toCompletableFuture()
                                .join());
    }

    @Test
    void providerRejectsTheSecondWriteFromTheSameRepresentativeVersion() {
        var provider = new PausedCommitProvider();
        var fixture = new Fixture(new ZLinkProviderLocationRepository(provider));
        fixture.prepare(1, fixture.captured, fixture.target).join();
        var observed = fixture.read(PRIMARY);
        var key = ZLinkProviderAuthorityRepository.authorityKey(PRIMARY);
        var physical =
                assertInstanceOf(
                                ZLinkStoreReadFound.class,
                                provider.read(key, OPEN::isCancellationRequested)
                                        .toCompletableFuture()
                                        .join())
                        .value();
        provider.pauseRow = key;
        var first = fixture.prepare(2, observed, fixture.target);
        try {
            CompletableFuture.anyOf(provider.entered, first).join();
            assertTrue(provider.entered.isDone());
            assertTrue(
                    provider.entered
                            .join()
                            .conditions()
                            .contains(new ZLinkStoreVersionCondition(key, physical.version())));
            var winner = fixture.prepare(2, observed, fixture.target).join();
            provider.resume.complete(null);
            assertConflict(first::join);
            assertInstanceOf(ZLinkStoreWriteConflict.class, provider.resumedWrite.join());
            assertEquals(2, attemptOf(fixture.read(PRIMARY)));
            fixture.coordinator.commit(winner, List.of(), OPEN).toCompletableFuture().join();
        } finally {
            provider.resume.complete(null);
        }
    }

    @Test
    void providerReplacementPreservesAggregateRecord() {
        var provider = new ZLinkInMemoryProviderLocationStore();
        var fixture = new Fixture(new ZLinkProviderLocationRepository(provider));
        fixture.prepare(1, fixture.captured, fixture.target).join();
        var key = ZLinkProviderAuthorityRepository.aggregateKey(FENCE);
        var before =
                assertInstanceOf(
                                ZLinkStoreReadFound.class,
                                provider.read(key, OPEN::isCancellationRequested)
                                        .toCompletableFuture()
                                        .join())
                        .value();
        fixture.prepare(2, fixture.read(PRIMARY), fixture.target).join();
        var after =
                assertInstanceOf(
                                ZLinkStoreReadFound.class,
                                provider.read(key, OPEN::isCancellationRequested)
                                        .toCompletableFuture()
                                        .join())
                        .value();
        assertArrayEquals(before.bytes(), after.bytes());
        assertEquals(before.version(), after.version());
    }

    private static void onlyOneRequestAdvancesToTheSameAttempt(Fixture fixture) {
        fixture.prepare(1, fixture.captured, fixture.target).join();
        var observed = fixture.read(PRIMARY);
        var start = new CompletableFuture<Void>();
        var left = start.thenComposeAsync(ignored -> fixture.prepare(2, observed, fixture.target));
        var right = start.thenComposeAsync(ignored -> fixture.prepare(2, observed, fixture.target));
        start.complete(null);
        var first = left.handle((prepared, failure) -> failure).join();
        var second = right.handle((prepared, failure) -> failure).join();
        assertEquals(1, (first == null ? 1 : 0) + (second == null ? 1 : 0));
        assertInstanceOf(
                ZLinkAggregateRelocationCoordinator.AuthorityConflictException.class,
                (first == null ? second : first).getCause());
        assertEquals(2, attemptOf(fixture.read(PRIMARY)));
    }

    private static void rejectsDifferentTarget(Fixture fixture) {
        fixture.prepare(1, fixture.captured, fixture.target).join();
        var observed = fixture.read(PRIMARY);
        assertAll(
                () -> assertConflict(() -> fixture.prepare(2, observed, fixture.other).join()),
                () ->
                        assertConflict(
                                () ->
                                        fixture.coordinator
                                                .readCapturedAuthority(
                                                        FENCE.aggregateId(),
                                                        PRIMARY,
                                                        fixture.targetOwner,
                                                        fixture.other.rid(),
                                                        fixture.other.lifecycleGeneration(),
                                                        OPEN)
                                                .toCompletableFuture()
                                                .join()),
                () -> assertEquals(1, attemptOf(fixture.read(PRIMARY))));
    }

    private static long attemptOf(ZLinkAuthoritySnapshot authority) {
        return Long.parseLong(authority.relocation().target().path("attemptGeneration").asText());
    }

    private static void assertConflict(org.junit.jupiter.api.function.Executable operation) {
        var failure = assertThrows(CompletionException.class, operation);
        assertInstanceOf(
                ZLinkAggregateRelocationCoordinator.AuthorityConflictException.class,
                failure.getCause());
    }

    static final class Fixture {
        final ZLinkLocationRepository store;
        final ZLinkAggregateRelocationCoordinator coordinator;
        final ZLinkLocationOwnerToken owner;
        final ZLinkLocationOwnerToken targetOwner;
        final String primary;
        private final ZLinkMeshNodeDescriptor source;
        private final boolean actorOnly;
        final ZLinkMeshNodeDescriptor target;
        private final ZLinkMeshNodeDescriptor other;
        final ZLinkAuthoritySnapshot captured;
        private final List<ZLinkAggregateRelocationCoordinator.SealedParticipant> inventory;

        Fixture(ZLinkLocationRepository store) {
            this(store, false);
        }

        Fixture(ZLinkLocationRepository store, boolean actorOnly) {
            this.actorOnly = actorOnly;
            primary = actorOnly ? ZLinkAuthorityKeyCodec.actor("attempt-a") : PRIMARY;
            this.store = store;
            coordinator = new ZLinkAggregateRelocationCoordinator(store, ignored -> true);
            owner = claim("attempt-owner");
            targetOwner = claim("attempt-target-owner");
            source = descriptor("attempt-source", owner);
            target = descriptor("attempt-target", targetOwner);
            other = descriptor("attempt-other", targetOwner);
            createSpot();
            var member = createActor(MEMBER, "attempt-b", 2);
            List<ZLinkAggregateRelocationCoordinator.ExpectedParticipant> expected =
                    List.of(
                            actorOnly ? createActor(primary, "attempt-a", 3) : expected(PRIMARY),
                            member);
            coordinator
                    .prepareSource(
                            expected, primary, FENCE, 1, ZLinkAuthoritySnapshot::payload, OPEN)
                    .toCompletableFuture()
                    .join();
            captured =
                    coordinator
                            .captureSource(expected, primary, FENCE, 1, OPEN)
                            .toCompletableFuture()
                            .join();
            inventory =
                    coordinator
                            .readSealedInventory(
                                    FENCE, new ZLinkAuthorityEntry(primary, captured), OPEN)
                            .toCompletableFuture()
                            .join();
        }

        private ZLinkLocationOwnerToken claim(String ownerId) {
            return assertInstanceOf(
                            ZLinkOwnerLeaseClaimed.class,
                            store.claimOwnerLease(ownerId, Duration.ofHours(1))
                                    .toCompletableFuture()
                                    .join())
                    .token();
        }

        private ZLinkMeshNodeDescriptor descriptor(String rid, ZLinkLocationOwnerToken owner) {
            var descriptor =
                    ZLinkProviderAuthorityRepositoryTest.capacityDescriptor(
                            owner,
                            "game",
                            RoutingId.from(rid),
                            8,
                            List.of(
                                    capability(ZLinkPlacementObjectKind.USER_SPOT),
                                    capability(ZLinkPlacementObjectKind.ACTOR)));
            assertEquals(
                    ZLinkLocationWriteStatus.STORED,
                    store.updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                            .toCompletableFuture()
                            .join()
                            .status());
            return descriptor;
        }

        private static ZLinkObjectCapability capability(ZLinkPlacementObjectKind kind) {
            return new ZLinkObjectCapability(
                    kind,
                    "room",
                    ZLinkObjectMaintenancePolicyKind.DISABLED,
                    false,
                    kind == ZLinkPlacementObjectKind.ACTOR ? 0 : 8);
        }

        private void createSpot() {
            byte[] payload =
                    new ZLinkServiceAuthorityPayloadCodec()
                            .encodeUser(
                                    ZLinkServiceAuthorityPayloadCodec.State.READY,
                                    "room",
                                    "attempt-a",
                                    owner.ownerId(),
                                    owner.leaseGeneration(),
                                    source.meshName(),
                                    source.rid(),
                                    source.lifecycleGeneration());
            create(
                    ZLinkProviderAuthorityRepositoryTest.capacityRequest(PRIMARY, source, owner),
                    payload,
                    1);
        }

        private ZLinkAggregateRelocationCoordinator.ExpectedParticipant createActor(
                String key, String id, int operation) {
            var request =
                    new ZLinkObjectReservationRequest(
                            ZLinkPlacementObjectKind.ACTOR,
                            key,
                            "room",
                            systems.zlink.framework.testing.ZLinkTestCreationOperations.next(),
                            new ZLinkMeshNodeDescriptorKey(source.meshName(), source.rid()),
                            source.lifecycleGeneration(),
                            owner,
                            new ZLinkActorAuthorityPayloadCodec()
                                    .encode(
                                            ZLinkActorAuthorityPayloadCodec.State.CREATING,
                                            "room",
                                            id,
                                            "attempt-a",
                                            read(PRIMARY).objectGeneration(),
                                            ZLinkSpotKind.USER.value(),
                                            owner.ownerId(),
                                            owner.leaseGeneration(),
                                            source.meshName(),
                                            source.rid(),
                                            source.lifecycleGeneration()),
                            ZLinkPlacementCapacityBundle.actor(1));
            byte[] payload =
                    new ZLinkActorAuthorityPayloadCodec()
                            .encode(
                                    ZLinkActorAuthorityPayloadCodec.State.READY,
                                    "room",
                                    id,
                                    "attempt-a",
                                    read(PRIMARY).objectGeneration(),
                                    ZLinkSpotKind.USER.value(),
                                    owner.ownerId(),
                                    owner.leaseGeneration(),
                                    source.meshName(),
                                    source.rid(),
                                    source.lifecycleGeneration());
            return create(request, payload, operation);
        }

        private ZLinkAggregateRelocationCoordinator.ExpectedParticipant create(
                ZLinkObjectReservationRequest request, byte[] payload, int operation) {
            var reservation =
                    assertInstanceOf(
                                    ZLinkObjectReserved.class,
                                    store.reserve(request, OPEN).toCompletableFuture().join())
                            .reservation();
            var terminal =
                    new ZLinkCreationOperationTerminal(
                            new ZLinkCreationOperationIdentity(
                                    source.rid(), source.lifecycleGeneration(), 1, operation),
                            reservation,
                            ZLinkCreationTerminalState.CREATED,
                            payload,
                            Instant.now().plusSeconds(300));
            assertEquals(
                    ZLinkObjectCommitResult.COMMITTED,
                    store.commit(reservation, payload, terminal, OPEN)
                            .toCompletableFuture()
                            .join());
            return expected(request.authorityKey());
        }

        private ZLinkAggregateRelocationCoordinator.ExpectedParticipant expected(String key) {
            var snapshot = read(key);
            return new ZLinkAggregateRelocationCoordinator.ExpectedParticipant(
                    key, snapshot.objectGeneration(), snapshot.authorityOwnerGeneration());
        }

        ZLinkAuthoritySnapshot read(String key) {
            return assertInstanceOf(
                    ZLinkAuthoritySnapshot.class,
                    store.read(key, OPEN).toCompletableFuture().join());
        }

        CompletableFuture<ZLinkAggregateRelocationCoordinator.Prepared> prepare(
                long number, ZLinkAuthoritySnapshot observed, ZLinkMeshNodeDescriptor descriptor) {
            var participants =
                    inventory.stream()
                            .map(
                                    inventoryEntry -> {
                                        var entry = inventoryEntry.authority();
                                        var row = entry.snapshot();
                                        return new ZLinkAggregateRelocationCoordinator.Participant(
                                                entry.key(),
                                                row.allocation().objectKind(),
                                                row.objectGeneration(),
                                                row.authorityOwnerGeneration(),
                                                inventoryEntry.expectedStoreVersion(),
                                                inventoryEntry.ownerTransition(),
                                                inventoryEntry.authorityPayload(),
                                                inventoryEntry.membershipMutation(),
                                                entry.key().equals(primary)
                                                        ? observed.storeVersion()
                                                        : inventoryEntry.expectedStoreVersion());
                                    })
                            .toList();
            if (actorOnly) participants = participants.reversed();
            var request =
                    new ZLinkAggregateRelocationCoordinator.Request(
                            FENCE.aggregateId(),
                            FENCE.aggregateGeneration(),
                            number,
                            participants,
                            ZLinkRelocationStreamFixture.receive(
                                    ZLinkProviderAuthorityRepositoryTest.goldenRoot()),
                            new ZLinkMeshNodeDescriptorKey(descriptor.meshName(), descriptor.rid()),
                            descriptor.lifecycleGeneration(),
                            actorOnly
                                    ? ZLinkPlacementCapacityBundle.actor(2)
                                    : new ZLinkPlacementCapacityBundle(
                                            1,
                                            1,
                                            java.util.Optional.of(
                                                    new ZLinkSpotTypeCapacityDelta(
                                                            ZLinkPlacementObjectKind.USER_SPOT,
                                                            "room",
                                                            1))),
                            targetOwner,
                            captured.relocation().coordinatorExpectedStoreVersion());
            return coordinator.prepare(request, observed, OPEN).toCompletableFuture();
        }
    }
}
