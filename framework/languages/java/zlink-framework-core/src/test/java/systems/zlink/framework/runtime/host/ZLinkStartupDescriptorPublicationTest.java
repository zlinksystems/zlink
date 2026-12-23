package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.channels.ZLinkRouteMeshRuntimeOptions;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locationprovider.ZLinkStoreDelete;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteApplied;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.locations.ZLinkActivationConcurrency;
import systems.zlink.framework.locations.ZLinkCapacityUsage;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.locations.ZLinkPageRequest;
import systems.zlink.framework.locations.ZLinkPlacementCapacity;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteIntent;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteStatus;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimed;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryProviderLocationStore;
import systems.zlink.framework.runtime.locations.ZLinkRegisteredLocationStores;
import systems.zlink.framework.testsupport.ZLinkTestRepeat.RepeatTest;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

/**
 * Location runtime §5 and §10: a host stays Preparing until its descriptor publication is
 * confirmed. The renew interval is longer than each test, so every renewal is the one the test
 * runs; no assertion depends on elapsed time.
 */
final class ZLinkStartupDescriptorPublicationTest {
    private static final long WAIT_SECONDS = 30;

    @Test
    void unavailableStoreKeepsHostPreparingUntilARenewalPublishesServing() throws Exception {
        UnavailableStore store = new UnavailableStore();
        var monotonicNanos = new AtomicLong();
        try (ZLinkFrameworkRuntime runtime =
                start(
                        options(store, "unavailable-store", Duration.ofMillis(300)),
                        store,
                        monotonicNanos)) {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                    .toCompletableFuture()
                    .get(WAIT_SECONDS, TimeUnit.SECONDS);

            assertEquals(ZLinkFrameworkRuntimeState.PREPARING, runtime.state());
            assertFalse(runtime.isReady());
            assertTrue(descriptors(store.inner).isEmpty());
            var placement =
                    ((ZLinkRouteMeshRuntimeOptions) runtime.routeMeshRuntime()).mesh("game");
            // The setter records the value; the publisher publishes it when startup ends.
            assertDoesNotThrow(() -> placement.setPlacementWeight(90));
            assertEquals(90, placement.placementWeight());

            store.available.set(true);
            monotonicNanos.set(3);
            assertTrue(renew(runtime));
            monotonicNanos.set(6);
            assertTrue(renew(runtime));

            assertEquals(ZLinkFrameworkRuntimeState.SERVING, runtime.state());
            assertEquals(
                    ZLinkFrameworkRuntimeState.SERVING,
                    descriptors(store.inner).getFirst().state());
        }
    }

    @Test
    void unconfirmedPublicationKeepsPublicOwnerAdmissionOpen() throws Exception {
        var store =
                new LostDescriptorResponseStore(ZLinkFrameworkRuntimeState.PREPARING, false, false);
        var monotonicNanos = new AtomicLong();
        try (var runtime =
                start(
                        options(store, "publication-admission", Duration.ofSeconds(10)),
                        store,
                        monotonicNanos)) {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                    .toCompletableFuture()
                    .get(WAIT_SECONDS, TimeUnit.SECONDS);
            monotonicNanos.set(3);
            assertTrue(renew(runtime));
            assertEquals(ZLinkFrameworkRuntimeState.PREPARING, runtime.state());
            // Restore the provider without renewing the lease. A public descriptor mutation must
            // still be admitted under the lease that startup already confirmed.
            store.losing.set(false);
            var placement =
                    ((ZLinkRouteMeshRuntimeOptions) runtime.routeMeshRuntime()).mesh("game");
            assertDoesNotThrow(() -> placement.setPlacementWeight(90));
            assertEquals(90, placement.placementWeight());
        }
    }

    @ParameterizedTest
    @CsvSource({
        "PREPARING, true, false", "PREPARING, false, false", "PREPARING, false, true",
        "SERVING, true, false", "SERVING, false, false", "SERVING, false, true"
    })
    void unconfirmedPublicationIsRetriedOnRenewalThenServes(
            ZLinkFrameworkRuntimeState failedState,
            boolean applied,
            boolean confirmingReadAvailable)
            throws Exception {
        LostDescriptorResponseStore store =
                new LostDescriptorResponseStore(failedState, applied, confirmingReadAvailable);
        var monotonicNanos = new AtomicLong();
        var options = options(store, "lost-publication", Duration.ofSeconds(10));
        // One claim succeeds while the other is unconfirmed; retry must confirm both claims.
        options.addRouteMesh("other")
                .listen("inproc://other-" + UUID.randomUUID())
                .setRoutingId(RoutingId.from("other"));
        try (ZLinkFrameworkRuntime runtime = start(options, store, monotonicNanos)) {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                    .toCompletableFuture()
                    .get(WAIT_SECONDS, TimeUnit.SECONDS);
            monotonicNanos.set(3);
            assertTrue(renew(runtime));

            assertEquals(ZLinkFrameworkRuntimeState.PREPARING, runtime.state());
            assertFalse(runtime.isReady());
            if (applied || failedState == ZLinkFrameworkRuntimeState.SERVING) {
                assertEquals(
                        applied ? failedState : ZLinkFrameworkRuntimeState.PREPARING,
                        descriptors(store.inner).getFirst().state());
            } else {
                assertTrue(descriptors(store.inner).isEmpty());
            }
            for (int renewal = 0; renewal < 2; renewal++) {
                int attemptsBeforeRenewal = store.publicationRequests.get();
                monotonicNanos.addAndGet(3);
                assertTrue(renew(runtime));
                assertTrue(store.publicationRequests.get() > attemptsBeforeRenewal);
                assertTrue(ZLinkFrameworkRuntimeTestAccess.ownerAdmissionOpen(runtime));
                assertEquals(ZLinkFrameworkRuntimeState.PREPARING, runtime.state());
                assertFalse(runtime.isReady());
            }

            store.losing.set(false);
            monotonicNanos.addAndGet(3);
            assertTrue(renew(runtime));
            if (!runtime.isReady()) {
                monotonicNanos.addAndGet(3);
                assertTrue(renew(runtime));
            }

            assertEquals(ZLinkFrameworkRuntimeState.SERVING, runtime.state());
            for (String mesh : List.of("game", "other")) {
                var rows =
                        new ZLinkProviderLocationRepository(store.inner)
                                .listMeshNodes(mesh, ZLinkPageRequest.firstPage())
                                .toCompletableFuture()
                                .get(WAIT_SECONDS, TimeUnit.SECONDS)
                                .items();
                assertEquals(1, rows.size(), mesh);
                assertEquals(ZLinkFrameworkRuntimeState.SERVING, rows.getFirst().state(), mesh);
            }
            assertTrue(runtime.isReady());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void providerReadFailureAfterClaimKeepsHostPreparing(boolean synchronous) throws Exception {
        var store = new ReadFailureAfterClaimStore(synchronous);
        var monotonicNanos = new AtomicLong();
        try (var runtime =
                start(
                        options(store, "read-failure", Duration.ofSeconds(10)),
                        store,
                        monotonicNanos)) {
            try {
                ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                        .toCompletableFuture()
                        .get(WAIT_SECONDS, TimeUnit.SECONDS);
                monotonicNanos.set(3);
                if (synchronous) assertThrows(ExecutionException.class, () -> renew(runtime));
                else assertFalse(renew(runtime));
                assertEquals(ZLinkFrameworkRuntimeState.PREPARING, runtime.state());
                assertFalse(runtime.isReady());
                store.failing.set(false);
                assertTrue(renew(runtime));
                assertEquals(ZLinkFrameworkRuntimeState.PREPARING, runtime.state());
                monotonicNanos.set(6);
                assertTrue(renew(runtime));
                assertEquals(ZLinkFrameworkRuntimeState.SERVING, runtime.state());
                assertTrue(runtime.isReady());
            } finally {
                store.failing.set(false);
            }
        }
    }

    @Test
    void lostWriteResponseIsConfirmedByReadingTheRowWithoutWaitingForRenewal() throws Exception {
        var store = new LostDescriptorResponseStore(null, true, true);
        var monotonicNanos = new AtomicLong();
        try (var runtime =
                start(
                        options(store, "confirmed-write", Duration.ofSeconds(10)),
                        store,
                        monotonicNanos)) {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                    .toCompletableFuture()
                    .get(WAIT_SECONDS, TimeUnit.SECONDS);
            monotonicNanos.set(3);
            assertTrue(renew(runtime));
            assertEquals(ZLinkFrameworkRuntimeState.SERVING, runtime.state());
            assertEquals(
                    ZLinkFrameworkRuntimeState.SERVING,
                    descriptors(store.inner).getFirst().state());
            assertTrue(runtime.isReady());
        }
    }

    @RepeatTest(100)
    void invalidDescriptorRequestRemainsAStartupError() throws Exception {
        var store =
                new LostDescriptorResponseStore(ZLinkFrameworkRuntimeState.PREPARING, false, false);
        store.failure = new IllegalArgumentException("invalid descriptor request");
        var monotonicNanos = new AtomicLong();
        try (var runtime =
                start(automaticOptions(store, "invalid-publication"), store, monotonicNanos)) {
            assertInvalidDescriptorStartupFailure(runtime, store);
        }
    }

    @Test
    void invalidDescriptorStartupIsObservedBeforeOwnerAdmissionCloses() throws Exception {
        var store =
                new LostDescriptorResponseStore(ZLinkFrameworkRuntimeState.PREPARING, false, false);
        store.failure = new IllegalArgumentException("invalid descriptor request");
        store.publicationResponse = new CompletableFuture<>();
        var monotonicNanos = new AtomicLong();
        try (var runtime =
                start(
                        automaticOptions(store, "invalid-publication-order"),
                        store,
                        monotonicNanos)) {
            var startup =
                    ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                            .toCompletableFuture();
            // Completing the provider response runs this observer before the owner-lease
            // publication continuation can revoke admission. Shutdown must see a recovered store.
            var observation =
                    startup.handle(
                            (ignored, error) -> {
                                assertInvalidDescriptorStartupFailure(runtime, store);
                                assertTrue(
                                        ZLinkFrameworkRuntimeTestAccess.ownerAdmissionOpen(
                                                runtime));
                                runtime.closeAsync();
                                return null;
                            });
            store.publicationResponse.complete(null);
            observation.toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
        }
    }

    @RepeatTest(100)
    void fixedRidWaitThenInvalidDescriptorRequestRemainsAStartupError() throws Exception {
        var store =
                new LostDescriptorResponseStore(ZLinkFrameworkRuntimeState.PREPARING, false, false);
        store.failure = new IllegalArgumentException("invalid descriptor request");
        var monotonicNanos = new AtomicLong();
        try (var runtime =
                start(
                        options(store, "fixed-invalid-publication", Duration.ofSeconds(10)),
                        store,
                        monotonicNanos)) {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                    .toCompletableFuture()
                    .get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertEquals(ZLinkFrameworkRuntimeState.PREPARING, runtime.state());
            monotonicNanos.set(3);
            assertFalse(renew(runtime));
            assertEquals(ZLinkFrameworkRuntimeState.ERROR, runtime.state());
        } finally {
            store.losing.set(false);
        }
    }

    @Test
    void placementWeightChangeInsideTheFixedRidReleaseWaitIsPublishedByTheRenewSchedule()
            throws Exception {
        var clock = new MutableClock(Instant.parse("2026-11-06T00:00:00Z"));
        var inner = new ZLinkInMemoryProviderLocationStore(clock);
        var store = new FixedRidWaitStore(inner);
        var monotonicNanos = new AtomicLong();
        try (var runtime =
                start(
                        options(store, "fixed-rid-weight-in-wait", Duration.ofSeconds(2)),
                        store,
                        monotonicNanos)) {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                    .toCompletableFuture()
                    .get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertEquals(ZLinkFrameworkRuntimeState.PREPARING, runtime.state());
            assertTrue(descriptors(store).isEmpty());
            var placement =
                    ((ZLinkRouteMeshRuntimeOptions) runtime.routeMeshRuntime()).mesh("game");

            assertDoesNotThrow(() -> placement.setPlacementWeight(77));

            assertEquals(ZLinkFrameworkRuntimeState.PREPARING, runtime.state());
            assertTrue(descriptors(store).isEmpty());
            monotonicNanos.set(3);
            assertTrue(renew(runtime));
            assertEquals(ZLinkFrameworkRuntimeState.SERVING, runtime.state());
            assertEquals(77, descriptors(store).getFirst().placementWeight());
        }
    }

    @Test
    void servingPlacementWeightChangeStaysPendingUntilARenewalPublishesIt() throws Exception {
        var store =
                new LostDescriptorResponseStore(ZLinkFrameworkRuntimeState.SERVING, false, true);
        store.losing.set(false);
        var monotonicNanos = new AtomicLong();
        try (var runtime =
                start(
                        options(store, "serving-weight", Duration.ofSeconds(10)),
                        store,
                        monotonicNanos)) {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                    .toCompletableFuture()
                    .get(WAIT_SECONDS, TimeUnit.SECONDS);
            for (int renewal = 0;
                    renewal < 3 && runtime.state() != ZLinkFrameworkRuntimeState.SERVING;
                    renewal++) {
                monotonicNanos.addAndGet(3);
                assertTrue(renew(runtime));
            }
            assertEquals(ZLinkFrameworkRuntimeState.SERVING, runtime.state());
            var placement =
                    ((ZLinkRouteMeshRuntimeOptions) runtime.routeMeshRuntime()).mesh("game");
            int before = descriptors(store.inner).getFirst().placementWeight();

            store.losing.set(true);
            assertDoesNotThrow(() -> placement.setPlacementWeight(before + 1));
            monotonicNanos.addAndGet(3);
            assertTrue(renew(runtime));
            assertEquals(before, descriptors(store.inner).getFirst().placementWeight());
            assertEquals(ZLinkFrameworkRuntimeState.SERVING, runtime.state());

            store.losing.set(false);
            monotonicNanos.addAndGet(3);
            assertTrue(renew(runtime));
            assertEquals(before + 1, descriptors(store.inner).getFirst().placementWeight());
            assertEquals(ZLinkFrameworkRuntimeState.SERVING, runtime.state());
        }
    }

    @RepeatTest(100)
    void servingFixedRidLeaseGenerationRecoveryStoresOnItsFirstRenew() throws Exception {
        var clock = new MutableClock(Instant.parse("2026-11-06T00:00:00Z"));
        var inner = new ZLinkInMemoryProviderLocationStore(clock);
        var store = new FixedRidWaitStore(inner);
        var monotonicNanos = new AtomicLong();
        try (var runtime =
                start(
                        options(store, "fixed-rid-lease-recovery", Duration.ofSeconds(2)),
                        store,
                        monotonicNanos)) {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                    .toCompletableFuture()
                    .get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertEquals(ZLinkFrameworkRuntimeState.PREPARING, runtime.state());
            monotonicNanos.set(3);
            assertTrue(renew(runtime));
            assertEquals(ZLinkFrameworkRuntimeState.SERVING, runtime.state());
            var previous = descriptors(store).getFirst();
            int writesBeforeRecovery = store.descriptorWrites.get();

            clock.advance(Duration.ofHours(1));
            assertTrue(renew(runtime));

            var recovered = descriptors(store).getFirst();
            assertEquals(0, store.appliedDescriptorDeletes.get());
            assertEquals(writesBeforeRecovery + 1, store.descriptorWrites.get());
            assertEquals(ZLinkFrameworkRuntimeState.SERVING, runtime.state());
            assertTrue(runtime.isReady());
            assertEquals(previous.ownerId(), recovered.ownerId());
            assertEquals(previous.lifecycleGeneration(), recovered.lifecycleGeneration());
            assertTrue(recovered.leaseGeneration() > previous.leaseGeneration());
            assertEquals(ZLinkFrameworkRuntimeState.SERVING, recovered.state());
        }
    }

    @RepeatTest(100)
    void servingFixedRidMissingDescriptorIsReclaimedAfterLeaseGenerationChange() throws Exception {
        var clock = new MutableClock(Instant.parse("2026-11-06T00:00:00Z"));
        var inner = new ZLinkInMemoryProviderLocationStore(clock);
        var store = new FixedRidWaitStore(inner);
        var monotonicNanos = new AtomicLong();
        try (var runtime =
                start(
                        options(store, "fixed-rid-missing-row-recovery", Duration.ofSeconds(2)),
                        store,
                        monotonicNanos)) {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                    .toCompletableFuture()
                    .get(WAIT_SECONDS, TimeUnit.SECONDS);
            monotonicNanos.set(3);
            assertTrue(renew(runtime));
            assertEquals(ZLinkFrameworkRuntimeState.SERVING, runtime.state());
            var previous = descriptors(store).getFirst();
            int writesBeforeRecovery = store.descriptorWrites.get();

            assertEquals(
                    ZLinkLocationWriteStatus.STORED,
                    new ZLinkProviderLocationRepository(inner)
                            .removeMeshNode(
                                    new ZLinkMeshNodeDescriptorKey(
                                            previous.meshName(), previous.rid()),
                                    new ZLinkLocationOwnerToken(
                                            previous.ownerId(), previous.leaseGeneration()))
                            .toCompletableFuture()
                            .get(WAIT_SECONDS, TimeUnit.SECONDS));
            assertTrue(descriptors(store).isEmpty());

            clock.advance(Duration.ofHours(1));
            assertTrue(renew(runtime));

            var recovered = descriptors(store).getFirst();
            assertEquals(ZLinkFrameworkRuntimeState.SERVING, runtime.state());
            assertTrue(runtime.isReady());
            assertEquals(previous.ownerId(), recovered.ownerId());
            assertEquals(previous.lifecycleGeneration(), recovered.lifecycleGeneration());
            assertTrue(recovered.leaseGeneration() > previous.leaseGeneration());
            assertEquals(ZLinkFrameworkRuntimeState.SERVING, recovered.state());
            assertEquals(0, store.appliedDescriptorDeletes.get());
            assertEquals(writesBeforeRecovery + 1, store.descriptorWrites.get());
        }
    }

    @RepeatTest(100)
    void preparingFixedRidLeaseGenerationReplacementKeepsTheNewClaimWait() throws Exception {
        var clock = new MutableClock(Instant.parse("2026-11-06T00:00:00Z"));
        var inner = new ZLinkInMemoryProviderLocationStore(clock);
        var store = new FixedRidWaitStore(inner);
        var monotonicNanos = new AtomicLong();
        try (var runtime =
                start(
                        options(store, "fixed-rid-preparing-recovery", Duration.ofSeconds(2)),
                        store,
                        monotonicNanos)) {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                    .toCompletableFuture()
                    .get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertEquals(ZLinkFrameworkRuntimeState.PREPARING, runtime.state());
            assertTrue(descriptors(store).isEmpty());
            monotonicNanos.set(2);

            clock.advance(Duration.ofHours(1));
            renew(runtime);
            assertEquals(ZLinkFrameworkRuntimeState.PREPARING, runtime.state());
            assertTrue(descriptors(store).isEmpty());
            long replacementObservedAt = monotonicNanos.get();

            monotonicNanos.set(replacementObservedAt + 2);
            renew(runtime);
            assertEquals(ZLinkFrameworkRuntimeState.PREPARING, runtime.state());
            assertTrue(descriptors(store).isEmpty());
            assertEquals(0, store.descriptorWrites.get());

            monotonicNanos.incrementAndGet();
            renew(runtime);
            assertEquals(ZLinkFrameworkRuntimeState.SERVING, runtime.state());
            assertEquals(1, descriptors(store).size());
        }
    }

    @Test
    void anotherOwnersDescriptorFailsStartupAfterTheLeaseArrives() throws Exception {
        UnavailableStore store = new UnavailableStore();
        holdDescriptorForAnotherOwner(store.inner, "taken-late");
        try (ZLinkFrameworkRuntime runtime =
                start(options(store, "taken-late", Duration.ofSeconds(10)))) {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                    .toCompletableFuture()
                    .get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertEquals(ZLinkFrameworkRuntimeState.PREPARING, runtime.state());

            store.available.set(true);
            renew(runtime);

            assertEquals(ZLinkFrameworkRuntimeState.ERROR, runtime.state());
            assertEquals("other-owner", descriptors(store.inner).getFirst().ownerId());
        }
    }

    @Test
    void anotherOwnersDescriptorFailsStartupWithTheLease() throws Exception {
        UnavailableStore store = new UnavailableStore();
        store.available.set(true);
        holdDescriptorForAnotherOwner(store.inner, "taken-now");
        try (ZLinkFrameworkRuntime runtime =
                start(options(store, "taken-now", Duration.ofSeconds(10)))) {
            ExecutionException failure =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                                            .toCompletableFuture()
                                            .get(WAIT_SECONDS, TimeUnit.SECONDS));
            assertTrue(failure.getCause().getMessage().contains("REJECTED_CONFLICT"));
            assertEquals(ZLinkFrameworkRuntimeState.ERROR, runtime.state());
        }
    }

    @Test
    void anotherOwnersConflictWinsOverAnUnconfirmedMeshPublication() throws Exception {
        var store =
                new LostDescriptorResponseStore(ZLinkFrameworkRuntimeState.PREPARING, false, false);
        holdDescriptorForAnotherOwner(store.inner, "other", "mixed-other");
        var options = options(store, "mixed-game", Duration.ofSeconds(10));
        options.addRouteMesh("other")
                .listen("inproc://mixed-other-" + UUID.randomUUID())
                .setRoutingId(RoutingId.from("mixed-other"));
        try (var runtime = start(options)) {
            try {
                var failure =
                        assertThrows(
                                ExecutionException.class,
                                () ->
                                        ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                                                .toCompletableFuture()
                                                .get(WAIT_SECONDS, TimeUnit.SECONDS));
                assertTrue(failure.getCause().getMessage().contains("REJECTED_CONFLICT"));
                assertEquals(ZLinkFrameworkRuntimeState.ERROR, runtime.state());
            } finally {
                store.losing.set(false);
            }
        }
    }

    @RepeatTest(100)
    void expiredFixedRidLeaseLeavesStartupPreparingWithoutClaimingDescriptor() throws Exception {
        var clock = new MutableClock(Instant.parse("2026-11-06T00:00:00Z"));
        var inner = new ZLinkInMemoryProviderLocationStore(clock);
        var seed = new ZLinkProviderLocationRepository(inner);
        var previousOwner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                seed.claimOwnerLease("fixed-rid-previous", Duration.ofMillis(1))
                                        .toCompletableFuture()
                                        .get(WAIT_SECONDS, TimeUnit.SECONDS))
                        .token();
        var previousDescriptor =
                new ZLinkMeshNodeDescriptor(
                        "game",
                        RoutingId.from("fixed-rid-restart"),
                        1,
                        1,
                        "tcp://127.0.0.1:7000",
                        Map.of(),
                        1,
                        List.of(),
                        ZLinkMeshNodeObjectRole.NONE,
                        Optional.empty(),
                        0,
                        new ZLinkPlacementCapacity(
                                new ZLinkCapacityUsage(0, 0, 100),
                                new ZLinkCapacityUsage(0, 0, 100),
                                List.of()),
                        new ZLinkActivationConcurrency(0, 64),
                        Optional.empty(),
                        ZLinkFrameworkRuntimeState.SERVING,
                        "previous-security",
                        previousOwner.ownerId(),
                        previousOwner.leaseGeneration(),
                        clock.instant());
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                seed.updateMeshNode(previousDescriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get(WAIT_SECONDS, TimeUnit.SECONDS)
                        .status());
        clock.advance(Duration.ofMillis(1));

        var store = new FixedRidWaitStore(inner);
        try (var runtime = start(options(store, "fixed-rid-restart", Duration.ofSeconds(2)))) {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                    .toCompletableFuture()
                    .get(WAIT_SECONDS, TimeUnit.SECONDS);

            assertEquals(ZLinkFrameworkRuntimeState.PREPARING, runtime.state());
            assertFalse(runtime.isReady());
            assertEquals(0, store.descriptorWrites.get());
            var retained = descriptors(inner).getFirst();
            assertEquals(previousOwner.ownerId(), retained.ownerId());
            assertEquals(1, retained.lifecycleGeneration());
        }
    }

    @RepeatTest(100)
    void normalFixedRidRestartAfterDescriptorRemovalWaitsFromMissingObservation() throws Exception {
        Duration margin = Duration.ofMillis(10);
        var monotonicNanos = new AtomicLong();
        var store = new FixedRidWaitStore(new ZLinkInMemoryProviderLocationStore());
        var repository = new ZLinkProviderLocationRepository(store, monotonicNanos::get, margin);
        var stores = ZLinkRegisteredLocationStores.fromUnified(repository);
        var firstOptions = options(store, "fixed-rid-normal-restart", Duration.ofSeconds(2));
        firstOptions.configureLocations().setOwnerLeaseFencingMargin(margin);
        firstOptions.configureLocations().setPollingInterval(Duration.ofHours(1));

        try (var first = start(firstOptions, stores)) {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(first)
                    .toCompletableFuture()
                    .get(WAIT_SECONDS, TimeUnit.SECONDS);
            if (!first.isReady()) {
                monotonicNanos.set(margin.multipliedBy(3).toNanos());
                assertTrue(renew(first));
            }
            assertEquals(ZLinkFrameworkRuntimeState.SERVING, first.state());
        }

        assertEquals(1, store.descriptorDeletes.get());
        assertEquals(1, store.appliedDescriptorDeletes.get());
        assertTrue(
                descriptors(store.inner).isEmpty(),
                "normal shutdown left MeshNode descriptors: " + descriptors(store.inner));
        int writesBeforeRestart = store.descriptorWrites.get();
        long restartObservedAt = monotonicNanos.get();
        var restartOptions = options(store, "fixed-rid-normal-restart", Duration.ofSeconds(2));
        restartOptions.configureLocations().setOwnerLeaseFencingMargin(margin);
        restartOptions.configureLocations().setPollingInterval(Duration.ofHours(1));
        try (var restarted = start(restartOptions, stores)) {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(restarted)
                    .toCompletableFuture()
                    .get(WAIT_SECONDS, TimeUnit.SECONDS);

            assertEquals(ZLinkFrameworkRuntimeState.PREPARING, restarted.state());
            assertEquals(writesBeforeRestart, store.descriptorWrites.get());

            monotonicNanos.set(restartObservedAt + margin.multipliedBy(3).toNanos() - 1);
            assertTrue(renew(restarted));
            assertEquals(ZLinkFrameworkRuntimeState.PREPARING, restarted.state());
            assertEquals(writesBeforeRestart, store.descriptorWrites.get());

            monotonicNanos.incrementAndGet();
            assertTrue(renew(restarted));
            assertEquals(ZLinkFrameworkRuntimeState.SERVING, restarted.state());
            assertTrue(store.descriptorWrites.get() > writesBeforeRestart);
        }
    }

    /**
     * Issue #401: the MeshNode §3.3 release wait of a fixed RID first start is the designed
     * Preparing state and logs INFO only; a publication the Store does not confirm after the wait
     * is one WARNING.
     */
    @Test
    void fixedRidReleaseWaitLogsInfoAndOnlyAnUnconfirmedPublicationAfterItWarns() throws Exception {
        Duration margin = Duration.ofMillis(10);
        var monotonicNanos = new AtomicLong();
        var store = new FixedRidWaitStore(new ZLinkInMemoryProviderLocationStore());
        var repository = new ZLinkProviderLocationRepository(store, monotonicNanos::get, margin);
        var options = options(store, "fixed-rid-log-level", Duration.ofSeconds(2));
        options.configureLocations().setOwnerLeaseFencingMargin(margin);
        options.configureLocations().setPollingInterval(Duration.ofHours(1));

        try (var log = StartupPublicationLog.capture();
                var runtime =
                        start(options, ZLinkRegisteredLocationStores.fromUnified(repository))) {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                    .toCompletableFuture()
                    .get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertEquals(ZLinkFrameworkRuntimeState.PREPARING, runtime.state());
            monotonicNanos.set(margin.multipliedBy(3).toNanos() - 1);
            assertTrue(renew(runtime));
            assertEquals(ZLinkFrameworkRuntimeState.PREPARING, runtime.state());
            assertEquals(0, log.count(Level.WARNING), log.toString());
            assertEquals(2, log.count(Level.INFO), log.toString());

            store.failDescriptorWrites.set(true);
            monotonicNanos.incrementAndGet();
            assertTrue(renew(runtime));
            assertEquals(ZLinkFrameworkRuntimeState.PREPARING, runtime.state());
            assertEquals(1, log.count(Level.WARNING), log.toString());
            assertEquals(2, log.count(Level.INFO), log.toString());
        }
    }

    @RepeatTest(100)
    void automaticRidHostPublishesImmediatelyWhenDescriptorIsMissing() throws Exception {
        Duration margin = Duration.ofMillis(10);
        var monotonicNanos = new AtomicLong();
        var store = new FixedRidWaitStore(new ZLinkInMemoryProviderLocationStore());
        var repository = new ZLinkProviderLocationRepository(store, monotonicNanos::get, margin);
        var stores = ZLinkRegisteredLocationStores.fromUnified(repository);
        var options = automaticOptions(store, "automatic-rid-prefix");
        options.configureLocations().setPollingInterval(Duration.ofHours(1));

        try (var runtime = start(options, stores)) {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                    .toCompletableFuture()
                    .get(WAIT_SECONDS, TimeUnit.SECONDS);

            assertEquals(ZLinkFrameworkRuntimeState.SERVING, runtime.state());
            assertTrue(runtime.isReady());
            assertTrue(store.descriptorWrites.get() > 0);
            assertEquals(0, monotonicNanos.get());
        }
    }

    @Test
    void closingFixedRidRestartWhilePreparingDoesNotPublishOrFail() throws Exception {
        Duration margin = Duration.ofMillis(10);
        var monotonicNanos = new AtomicLong();
        var store = new FixedRidWaitStore(new ZLinkInMemoryProviderLocationStore());
        var repository = new ZLinkProviderLocationRepository(store, monotonicNanos::get, margin);
        var stores = ZLinkRegisteredLocationStores.fromUnified(repository);
        var firstOptions = options(store, "fixed-rid-close-while-preparing", Duration.ofSeconds(2));
        firstOptions.configureLocations().setOwnerLeaseFencingMargin(margin);
        firstOptions.configureLocations().setPollingInterval(Duration.ofHours(1));

        try (var first = start(firstOptions, stores)) {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(first)
                    .toCompletableFuture()
                    .get(WAIT_SECONDS, TimeUnit.SECONDS);
            monotonicNanos.set(margin.multipliedBy(3).toNanos());
            assertTrue(renew(first));
            assertTrue(first.isReady());
        }

        int writesBeforeRestart = store.descriptorWrites.get();
        var restartOptions =
                options(store, "fixed-rid-close-while-preparing", Duration.ofSeconds(2));
        restartOptions.configureLocations().setOwnerLeaseFencingMargin(margin);
        restartOptions.configureLocations().setPollingInterval(Duration.ofHours(1));
        var restarting = start(restartOptions, stores);
        ZLinkFrameworkRuntimeTestAccess.startupCompletion(restarting)
                .toCompletableFuture()
                .get(WAIT_SECONDS, TimeUnit.SECONDS);
        assertEquals(ZLinkFrameworkRuntimeState.PREPARING, restarting.state());
        assertEquals(writesBeforeRestart, store.descriptorWrites.get());

        assertDoesNotThrow(restarting::close);
        assertEquals(writesBeforeRestart, store.descriptorWrites.get());
    }

    private static boolean renew(ZLinkFrameworkRuntime runtime) throws Exception {
        return ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)
                .toCompletableFuture()
                .get(WAIT_SECONDS, TimeUnit.SECONDS);
    }

    private static void assertInvalidDescriptorStartupFailure(
            ZLinkFrameworkRuntime runtime, LostDescriptorResponseStore store) {
        try {
            ExecutionException failure =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                                            .toCompletableFuture()
                                            .get(WAIT_SECONDS, TimeUnit.SECONDS));
            assertInstanceOf(IllegalArgumentException.class, failure.getCause());
            assertEquals(ZLinkFrameworkRuntimeState.ERROR, runtime.state());
        } finally {
            // Location runtime §11: teardown reads and removes the descriptor. The
            // startup-only fault must end before close, while admission may still be open.
            store.losing.set(false);
        }
    }

    private static ZLinkFrameworkRuntime start(DefaultZLinkFrameworkOptions options) {
        return ZLinkFrameworkRuntimeTestAccess.start(options, new ZLinkJavaBackendAdapterFactory());
    }

    private static ZLinkFrameworkRuntime start(
            DefaultZLinkFrameworkOptions options,
            ZLinkLocationStore store,
            AtomicLong monotonicNanos) {
        var repository =
                new ZLinkProviderLocationRepository(
                        store, monotonicNanos::get, Duration.ofNanos(1));
        return start(options, ZLinkRegisteredLocationStores.fromUnified(repository));
    }

    private static ZLinkFrameworkRuntime start(
            DefaultZLinkFrameworkOptions options, ZLinkRegisteredLocationStores stores) {
        return ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                options,
                new ZLinkJavaBackendAdapterFactory(),
                systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator
                        .reflection(),
                null,
                new ZLinkFrameworkRuntimeTestAccess.Construction().locationStores(stores));
    }

    private static DefaultZLinkFrameworkOptions options(
            ZLinkLocationStore store, String routingId, Duration renewTimeout) {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        options.configureLocations().setOwnerLeaseTtl(Duration.ofHours(1));
        options.configureLocations().setOwnerLeaseRenewInterval(Duration.ofMinutes(10));
        options.configureLocations().setOwnerLeaseRenewTimeout(renewTimeout);
        options.configureLocations().setOwnerLeaseFencingMargin(Duration.ofNanos(1));
        options.addRouteMesh("game")
                .listen("inproc://" + routingId + "-" + UUID.randomUUID())
                .setRoutingId(RoutingId.from(routingId));
        return options;
    }

    private static DefaultZLinkFrameworkOptions automaticOptions(
            ZLinkLocationStore store, String routingIdPrefix) {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        options.configureLocations().setOwnerLeaseTtl(Duration.ofHours(1));
        options.configureLocations().setOwnerLeaseRenewInterval(Duration.ofMinutes(10));
        options.addRouteMesh("game")
                .listen("inproc://" + routingIdPrefix + "-" + UUID.randomUUID())
                .setRoutingIdPrefix(routingIdPrefix);
        return options;
    }

    private static List<ZLinkMeshNodeDescriptor> descriptors(ZLinkLocationStore store)
            throws Exception {
        return new ZLinkProviderLocationRepository(store)
                .listMeshNodes("game", ZLinkPageRequest.firstPage())
                .toCompletableFuture()
                .get(WAIT_SECONDS, TimeUnit.SECONDS)
                .items();
    }

    private static void holdDescriptorForAnotherOwner(ZLinkLocationStore store, String routingId)
            throws Exception {
        holdDescriptorForAnotherOwner(store, "game", routingId);
    }

    private static void holdDescriptorForAnotherOwner(
            ZLinkLocationStore store, String meshName, String routingId) throws Exception {
        var repository = new ZLinkProviderLocationRepository(store);
        var owner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                repository
                                        .claimOwnerLease("other-owner", Duration.ofHours(1))
                                        .toCompletableFuture()
                                        .get(WAIT_SECONDS, TimeUnit.SECONDS))
                        .token();
        var descriptor =
                new ZLinkMeshNodeDescriptor(
                        meshName,
                        RoutingId.from(routingId),
                        1,
                        1,
                        "tcp://127.0.0.1:7000",
                        Map.of(),
                        1,
                        List.of(),
                        ZLinkMeshNodeObjectRole.NONE,
                        Optional.empty(),
                        0,
                        new ZLinkPlacementCapacity(
                                new ZLinkCapacityUsage(0, 0, 100),
                                new ZLinkCapacityUsage(0, 0, 100),
                                List.of()),
                        new ZLinkActivationConcurrency(0, 64),
                        Optional.empty(),
                        ZLinkFrameworkRuntimeState.SERVING,
                        "other-security",
                        owner.ownerId(),
                        owner.leaseGeneration(),
                        Instant.parse("2026-10-16T00:00:00Z"));
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                repository
                        .updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get(WAIT_SECONDS, TimeUnit.SECONDS)
                        .status());
    }

    /**
     * Fails selected MeshNode writes before or after applying them, and independently controls
     * whether their confirmation reads are available, while {@link #losing} is set.
     */
    private static final class LostDescriptorResponseStore implements ZLinkLocationStore {
        private final ZLinkInMemoryProviderLocationStore inner =
                new ZLinkInMemoryProviderLocationStore();
        private final AtomicBoolean losing = new AtomicBoolean(true);
        private final AtomicInteger publicationRequests = new AtomicInteger();
        private final AtomicReference<ZLinkStoreKey> lostRow = new AtomicReference<>();
        private final ZLinkFrameworkRuntimeState failedState;
        private final boolean applied;
        private final boolean confirmingReadAvailable;
        private CompletableFuture<Void> publicationResponse =
                CompletableFuture.completedFuture(null);
        private RuntimeException failure =
                new IllegalStateException("location store response lost");

        LostDescriptorResponseStore(
                ZLinkFrameworkRuntimeState failedState,
                boolean applied,
                boolean confirmingReadAvailable) {
            this.failedState = failedState;
            this.applied = applied;
            this.confirmingReadAvailable = confirmingReadAvailable;
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            if (key.equals(lostRow.get())) publicationRequests.incrementAndGet();
            if (losing.get() && !confirmingReadAvailable && key.equals(lostRow.get())) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException("location store read unavailable"));
            }
            return inner.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            if (!losing.get()
                    || !(request.mutations().getFirst() instanceof ZLinkStorePut put)
                    || !new String(put.bytes(), StandardCharsets.UTF_8)
                            .contains("\"meshName\":\"game\"")
                    || (failedState != null
                            && !new String(put.bytes(), StandardCharsets.UTF_8)
                                    .contains(
                                            "\"state\":\""
                                                    + (failedState
                                                                    == ZLinkFrameworkRuntimeState
                                                                            .PREPARING
                                                            ? "preparing"
                                                            : "serving")
                                                    + "\""))) {
                return inner.write(request, cancellation);
            }
            publicationRequests.incrementAndGet();
            lostRow.set(put.key());
            return (applied
                            ? inner.write(request, cancellation)
                            : CompletableFuture.<ZLinkStoreWriteResult>completedFuture(null))
                    .thenCompose(ignored -> publicationResponse)
                    .thenCompose(ignored -> CompletableFuture.failedFuture(failure));
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return inner.scan(request, cancellation);
        }
    }

    /** Fails reads after a successful owner claim, before descriptor publication starts. */
    private static final class ReadFailureAfterClaimStore implements ZLinkLocationStore {
        private final ZLinkInMemoryProviderLocationStore inner =
                new ZLinkInMemoryProviderLocationStore();
        private final AtomicBoolean claimed = new AtomicBoolean();
        private final AtomicBoolean failing = new AtomicBoolean(true);
        private final boolean synchronous;

        ReadFailureAfterClaimStore(boolean synchronous) {
            this.synchronous = synchronous;
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            if (claimed.get() && failing.get()) {
                if (synchronous) {
                    throw new IllegalStateException("provider read unavailable");
                }
                return CompletableFuture.failedFuture(
                        new TimeoutException("provider read timed out"));
            }
            return inner.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            return inner.write(request, cancellation)
                    .thenApply(
                            result -> {
                                if (result instanceof ZLinkStoreWriteApplied
                                        && request.mutations().getFirst()
                                                instanceof ZLinkStorePut put
                                        && put.key().value().startsWith("owner-lease\0"))
                                    claimed.set(true);
                                return result;
                            });
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return inner.scan(request, cancellation);
        }
    }

    /** Fails every request with a provider error until {@link #available} is set. */
    private static final class UnavailableStore implements ZLinkLocationStore {
        private final ZLinkInMemoryProviderLocationStore inner =
                new ZLinkInMemoryProviderLocationStore();
        private final AtomicBoolean available = new AtomicBoolean();

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            return available.get() ? inner.read(key, cancellation) : unavailable();
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            return available.get() ? inner.write(request, cancellation) : unavailable();
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return available.get() ? inner.scan(request, cancellation) : unavailable();
        }

        private static <T> CompletionStage<T> unavailable() {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("location store transport unavailable"));
        }
    }

    private static final class FixedRidWaitStore implements ZLinkLocationStore {
        private final ZLinkInMemoryProviderLocationStore inner;
        private final AtomicInteger descriptorWrites = new AtomicInteger();
        private final AtomicInteger descriptorDeletes = new AtomicInteger();
        private final AtomicInteger appliedDescriptorDeletes = new AtomicInteger();
        private final AtomicBoolean failDescriptorWrites = new AtomicBoolean();

        FixedRidWaitStore(ZLinkInMemoryProviderLocationStore inner) {
            this.inner = inner;
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            return inner.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            boolean descriptorDelete =
                    request.mutations().stream()
                            .anyMatch(
                                    mutation ->
                                            mutation instanceof ZLinkStoreDelete delete
                                                    && delete.key()
                                                            .value()
                                                            .startsWith("mesh-node\0"));
            if (descriptorDelete) descriptorDeletes.incrementAndGet();
            if (request.mutations().stream()
                    .anyMatch(
                            mutation ->
                                    mutation instanceof ZLinkStorePut put
                                            && new String(put.bytes(), StandardCharsets.UTF_8)
                                                    .contains("\"meshName\":\"game\""))) {
                descriptorWrites.incrementAndGet();
                if (failDescriptorWrites.get())
                    return CompletableFuture.failedFuture(
                            new IllegalStateException("location store transport unavailable"));
            }
            return inner.write(request, cancellation)
                    .thenApply(
                            result -> {
                                if (descriptorDelete && result instanceof ZLinkStoreWriteApplied)
                                    appliedDescriptorDeletes.incrementAndGet();
                                return result;
                            });
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return inner.scan(request, cancellation);
        }
    }

    /** Startup descriptor publication records of the runtime logger, by level. */
    private static final class StartupPublicationLog extends Handler implements AutoCloseable {
        private final Logger logger = Logger.getLogger(ZLinkFrameworkRuntime.class.getName());
        private final List<LogRecord> records = new java.util.concurrent.CopyOnWriteArrayList<>();

        static StartupPublicationLog capture() {
            var log = new StartupPublicationLog();
            log.logger.addHandler(log);
            return log;
        }

        long count(Level level) {
            return records.stream().filter(record -> record.getLevel().equals(level)).count();
        }

        @Override
        public void publish(LogRecord record) {
            if (record.getMessage().startsWith("Startup descriptor publication"))
                records.add(record);
        }

        @Override
        public void flush() {}

        @Override
        public void close() {
            logger.removeHandler(this);
        }

        @Override
        public String toString() {
            return records.stream()
                    .map(record -> record.getLevel() + " " + record.getMessage())
                    .toList()
                    .toString();
        }
    }

    private static final class MutableClock extends Clock {
        private final AtomicReference<Instant> now;

        MutableClock(Instant now) {
            this.now = new AtomicReference<>(now);
        }

        void advance(Duration duration) {
            now.updateAndGet(value -> value.plus(duration));
        }

        @Override
        public ZoneId getZone() {
            return ZoneId.of("UTC");
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now.get();
        }
    }
}
