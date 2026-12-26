package systems.zlink.framework.runtime.internal.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStoreMissingCondition;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreReadFound;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteApplied;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteConflict;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/**
 * Verifies that write conflicts caused by an authority isolation marker fail with DataLost without
 * retrying, while conflicts without a marker keep their existing retry and conflict behavior.
 */
final class ZLinkAuthorityWriteConflictIsolationTest {
    private static final systems.zlink.framework.locationprovider.ZLinkStoreCancellation OPEN =
            () -> false;
    private static final ZLinkStoreCancellation REPO_OPEN = () -> false;
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final int MAX_GUARDED_WRITES = 2;

    @ParameterizedTest
    @ValueSource(strings = {"put", "delete", "restore", "reincarnate"})
    void compareExchangeStopsWithDataLostWhenIsolationMarkerAppearsBeforeWrite(String operation) {
        var fixture = new ZLinkProviderCreationTerminalTest.Fixture();
        var key = fixture.reservation.authorityKey();
        var committed = commitAndRead(fixture, key);
        var mutation = mutationFor(operation, committed, fixture.owner);
        var store = new GuardedStore(fixture.provider.delegate, MAX_GUARDED_WRITES);
        store.beforeFirstWrite = ignored -> putIsolationMarker(fixture, key, committed);
        var repository = new ZLinkProviderLocationRepository(store);

        var failure =
                assertThrows(
                        CompletionException.class,
                        () ->
                                repository
                                        .compareExchange(
                                                key,
                                                new ZLinkAuthorityExpectFound(
                                                        committed.storeVersion()),
                                                mutation,
                                                REPO_OPEN)
                                        .toCompletableFuture()
                                        .join());

        var cause =
                assertInstanceOf(
                        ZLinkFrameworkException.class,
                        failure.getCause(),
                        () -> "Unexpected failure: " + failure.getCause());
        assertEquals(ZLinkFrameworkErrorKind.DATA_LOST, cause.kind());
        assertEquals(1, store.writeCount.get());
    }

    @ParameterizedTest
    @ValueSource(strings = {"commit", "abort"})
    void creationTransitionStopsWithDataLostWhenIsolationMarkerAppearsBeforeWrite(
            String operation) {
        var fixture = new ZLinkProviderCreationTerminalTest.Fixture();
        var key = fixture.reservation.authorityKey();
        var raw = readRaw(fixture.provider.delegate, key);
        var store = new GuardedStore(fixture.provider.delegate, MAX_GUARDED_WRITES);
        store.beforeFirstWrite =
                ignored -> putIsolationMarker(fixture, key, raw.value().version().value());
        var repository = new ZLinkProviderLocationRepository(store);

        var failure =
                assertThrows(
                        CompletionException.class,
                        () -> {
                            var stage =
                                    operation.equals("commit")
                                            ? repository.commit(
                                                    fixture.reservation,
                                                    fixture.readyPayload(),
                                                    null,
                                                    REPO_OPEN)
                                            : repository.abort(fixture.reservation, REPO_OPEN);
                            stage.toCompletableFuture().join();
                        });

        var cause =
                assertInstanceOf(
                        ZLinkFrameworkException.class,
                        failure.getCause(),
                        () -> "Unexpected failure: " + failure.getCause());
        assertEquals(ZLinkFrameworkErrorKind.DATA_LOST, cause.kind());
        assertEquals(1, store.writeCount.get());
    }

    @Test
    void releaseEndedReservationStopsWithDataLostWhenIsolationMarkerAppearsBeforeWrite() {
        var fixture = new ZLinkProviderCreationTerminalTest.Fixture();
        var key = fixture.reservation.authorityKey();
        var raw = readRaw(fixture.provider.delegate, key);
        fixture.clock.advance(Duration.ofHours(2));
        var store = new GuardedStore(fixture.provider.delegate, MAX_GUARDED_WRITES);
        store.beforeFirstWrite =
                ignored -> putIsolationMarker(fixture, key, raw.value().version().value());
        var repository = new ZLinkProviderLocationRepository(store);

        var failure =
                assertThrows(
                        CompletionException.class,
                        () ->
                                repository
                                        .releaseEndedReservation(
                                                key, raw.value().version().value(), REPO_OPEN)
                                        .toCompletableFuture()
                                        .join());

        var cause =
                assertInstanceOf(
                        ZLinkFrameworkException.class,
                        failure.getCause(),
                        () -> "Unexpected failure: " + failure.getCause());
        assertEquals(ZLinkFrameworkErrorKind.DATA_LOST, cause.kind());
        assertEquals(1, store.writeCount.get());
    }

    @Test
    void reserveStopsWithDataLostWhenIsolationMarkerAppearsDuringStaleReclaim() {
        var fixture = new ZLinkProviderCreationTerminalTest.Fixture();
        var key = fixture.reservation.authorityKey();
        var raw = readRaw(fixture.provider.delegate, key);
        fixture.clock.advance(Duration.ofHours(2));
        var nextOwner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                fixture.repository
                                        .claimOwnerLease(
                                                fixture.owner.ownerId(), Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .join())
                        .token();
        var oldDesc = fixture.descriptor;
        var nextDesc =
                new ZLinkMeshNodeDescriptor(
                        oldDesc.meshName(),
                        oldDesc.rid(),
                        oldDesc.lifecycleGeneration() + 1,
                        oldDesc.descriptorRevision(),
                        oldDesc.endpoint(),
                        oldDesc.channelWeights(),
                        oldDesc.applicationVersion(),
                        oldDesc.objectCapabilities(),
                        oldDesc.objectRole(),
                        oldDesc.entrySpotId(),
                        oldDesc.placementWeight(),
                        oldDesc.capacity(),
                        oldDesc.activationConcurrency(),
                        oldDesc.maintenanceWave(),
                        oldDesc.state(),
                        oldDesc.securityIdentity(),
                        nextOwner.ownerId(),
                        nextOwner.leaseGeneration(),
                        fixture.clock.instant());
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                fixture.repository
                        .updateMeshNode(nextDesc, ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .join()
                        .status());
        var baseReq = fixture.request("actor");
        var reclaimRequest =
                new ZLinkObjectReservationRequest(
                        baseReq.objectKind(),
                        baseReq.authorityKey(),
                        baseReq.stableType(),
                        baseReq.creationOperation(),
                        baseReq.targetDescriptor(),
                        nextDesc.lifecycleGeneration(),
                        nextOwner,
                        baseReq.creatingPayload(),
                        baseReq.capacityBundle());
        var store = new GuardedStore(fixture.provider.delegate, MAX_GUARDED_WRITES);
        store.beforeFirstWrite =
                ignored -> putIsolationMarker(fixture, key, raw.value().version().value());
        var repository = new ZLinkProviderLocationRepository(store);

        var failure =
                assertThrows(
                        CompletionException.class,
                        () ->
                                repository
                                        .reserve(reclaimRequest, REPO_OPEN)
                                        .toCompletableFuture()
                                        .join());

        var cause =
                assertInstanceOf(
                        ZLinkFrameworkException.class,
                        failure.getCause(),
                        () -> "Unexpected failure: " + failure.getCause());
        assertEquals(ZLinkFrameworkErrorKind.DATA_LOST, cause.kind());
        assertEquals(1, store.writeCount.get());
    }

    @Test
    void compareExchangeRetriesWhenWriteConflictsWithoutIsolationMarker() {
        var fixture = new ZLinkProviderCreationTerminalTest.Fixture();
        var key = fixture.reservation.authorityKey();
        var committed = commitAndRead(fixture, key);
        var store = new GuardedStore(fixture.provider.delegate, MAX_GUARDED_WRITES);
        store.conflictFirstWrite = true;
        var repository = new ZLinkProviderLocationRepository(store);

        var result =
                repository
                        .compareExchange(
                                key,
                                new ZLinkAuthorityExpectFound(committed.storeVersion()),
                                new ZLinkAuthorityPut(committed.payload()),
                                REPO_OPEN)
                        .toCompletableFuture()
                        .join();

        assertInstanceOf(ZLinkAuthorityStored.class, result);
        assertEquals(2, store.writeCount.get());
    }

    @Test
    void compareExchangeReturnsConflictWhenAuthorityVersionChangesWithoutIsolationMarker() {
        var fixture = new ZLinkProviderCreationTerminalTest.Fixture();
        var key = fixture.reservation.authorityKey();
        var committed = commitAndRead(fixture, key);
        var store = new GuardedStore(fixture.provider.delegate, MAX_GUARDED_WRITES);
        store.beforeFirstWrite =
                ignored ->
                        assertInstanceOf(
                                ZLinkAuthorityStored.class,
                                fixture.repository
                                        .compareExchange(
                                                key,
                                                new ZLinkAuthorityExpectFound(
                                                        committed.storeVersion()),
                                                new ZLinkAuthorityPut(committed.payload()),
                                                REPO_OPEN)
                                        .toCompletableFuture()
                                        .join());
        var repository = new ZLinkProviderLocationRepository(store);

        var result =
                repository
                        .compareExchange(
                                key,
                                new ZLinkAuthorityExpectFound(committed.storeVersion()),
                                new ZLinkAuthorityPut(committed.payload()),
                                REPO_OPEN)
                        .toCompletableFuture()
                        .join();

        assertInstanceOf(ZLinkAuthorityConflict.class, result);
        assertEquals(1, store.writeCount.get());
    }

    @Test
    void creationTransitionRetriesWhenWriteConflictsWithoutIsolationMarker() {
        var fixture = new ZLinkProviderCreationTerminalTest.Fixture();
        var store = new GuardedStore(fixture.provider.delegate, MAX_GUARDED_WRITES);
        store.conflictFirstWrite = true;
        var repository = new ZLinkProviderLocationRepository(store);

        var result =
                repository
                        .commit(fixture.reservation, fixture.readyPayload(), null, REPO_OPEN)
                        .toCompletableFuture()
                        .join();

        assertEquals(ZLinkObjectCommitResult.COMMITTED, result);
        assertEquals(2, store.writeCount.get());
    }

    private static ZLinkAuthoritySnapshot commitAndRead(
            ZLinkProviderCreationTerminalTest.Fixture fixture, String key) {
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                fixture.repository
                        .commit(fixture.reservation, fixture.readyPayload(), null, REPO_OPEN)
                        .toCompletableFuture()
                        .join());
        return assertInstanceOf(
                ZLinkAuthoritySnapshot.class,
                fixture.repository.read(key, REPO_OPEN).toCompletableFuture().join());
    }

    private static ZLinkAuthorityMutation mutationFor(
            String operation, ZLinkAuthoritySnapshot committed, ZLinkLocationOwnerToken owner) {
        return switch (operation) {
            case "put" -> new ZLinkAuthorityPut(committed.payload());
            case "delete" -> new ZLinkAuthorityDelete();
            case "restore" -> new ZLinkAuthorityRestore(committed.payload(), owner);
            case "reincarnate" -> ZLinkAuthorityMutation.reincarnate(committed.payload());
            default -> throw new IllegalArgumentException("Unknown operation: " + operation);
        };
    }

    private static ZLinkStoreReadFound readRaw(ZLinkLocationStore store, String authorityKey) {
        return assertInstanceOf(
                ZLinkStoreReadFound.class,
                store.read(ZLinkAuthorityKeyCodec.storeKey(authorityKey), OPEN)
                        .toCompletableFuture()
                        .join());
    }

    private static void putIsolationMarker(
            ZLinkProviderCreationTerminalTest.Fixture fixture,
            String authorityKey,
            ZLinkAuthoritySnapshot snapshot) {
        putIsolationMarker(fixture, authorityKey, snapshot.storeVersion());
    }

    private static void putIsolationMarker(
            ZLinkProviderCreationTerminalTest.Fixture fixture,
            String authorityKey,
            String brokenRawVersion) {
        var identity = ZLinkAuthorityKeyCodec.decode(authorityKey);
        var markerKey =
                ZLinkOpaqueRecordKey.of("authority-isolation", identity.kind(), identity.id());
        byte[] bytes;
        try {
            bytes =
                    JSON.writeValueAsBytes(
                            JSON.createObjectNode()
                                    .put("recordVersion", 1)
                                    .put("kind", identity.kind())
                                    .put("id", identity.id())
                                    .put("isolationGeneration", "00112233445566778899aabbccddeeff")
                                    .put("brokenRawVersion", brokenRawVersion)
                                    .put(
                                            "isolatedAtStoreMs",
                                            fixture.clock.instant().toEpochMilli()));
        } catch (Exception failure) {
            throw new IllegalStateException(failure);
        }
        assertInstanceOf(
                ZLinkStoreWriteApplied.class,
                fixture.provider
                        .delegate
                        .write(
                                new ZLinkStoreWriteRequest(
                                        List.of(new ZLinkStoreMissingCondition(markerKey)),
                                        List.of(new ZLinkStorePut(markerKey, bytes, null))),
                                OPEN)
                        .toCompletableFuture()
                        .join());
    }

    private static final class GuardedStore implements ZLinkLocationStore {
        private final ZLinkLocationStore delegate;
        private final int maxWrites;
        final AtomicInteger writeCount = new AtomicInteger();
        Consumer<ZLinkStoreWriteRequest> beforeFirstWrite;
        boolean conflictFirstWrite;

        GuardedStore(ZLinkLocationStore delegate, int maxWrites) {
            this.delegate = delegate;
            this.maxWrites = maxWrites;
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
            int attempt = writeCount.incrementAndGet();
            assertTrue(
                    attempt <= maxWrites,
                    "Unexpected retry write attempt " + attempt + " exceeded limit " + maxWrites);
            if (attempt == 1 && beforeFirstWrite != null) {
                var action = beforeFirstWrite;
                beforeFirstWrite = null;
                action.accept(request);
            }
            if (attempt == 1 && conflictFirstWrite) {
                conflictFirstWrite = false;
                return CompletableFuture.completedFuture(
                        new ZLinkStoreWriteConflict(java.time.Instant.EPOCH));
            }
            return delegate.write(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            return delegate.scan(request, cancellation);
        }
    }
}
