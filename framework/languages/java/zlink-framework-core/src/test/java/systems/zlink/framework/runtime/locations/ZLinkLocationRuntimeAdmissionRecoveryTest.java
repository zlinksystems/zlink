package systems.zlink.framework.runtime.locations;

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
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreScanPageResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimed;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseRenewResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseRenewed;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.testing.ZLinkLocationStoreTestAdapter;
import systems.zlink.framework.testing.ZLinkMonotonicClock;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

final class ZLinkLocationRuntimeAdmissionRecoveryTest {
    @Test
    void renewalAcknowledgesOnlyAfterIsolatedExecutionCleanup() throws Exception {
        var nanos = new AtomicLong();
        var store =
                new ZLinkInMemoryProviderLocationStore(
                        new ZLinkMonotonicClock(Instant.EPOCH, nanos::get));
        var repository =
                new ZLinkProviderLocationRepository(store, nanos::get, Duration.ofSeconds(35));
        var started = new CompletableFuture<Void>();
        var stopped = new CompletableFuture<Void>();
        var key = ZLinkAuthorityKeyCodec.actor("isolated");
        var ack = new ZLinkStoreScanRequest("authority-isolation-ack\0actor\0isolated\0", null, 2);
        try (var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(repository),
                        "isolation-host",
                        Duration.ofSeconds(30),
                        Duration.ofSeconds(5),
                        Duration.ofSeconds(3),
                        System::nanoTime,
                        new ZLinkLocationFirstHeartbeatTest.RecordingScheduler())) {
            runtime.start(RoutingId.from("node")).toCompletableFuture().join();
            var old =
                    runtime.executionAsync(
                            () -> key,
                            () -> true,
                            () -> false,
                            () -> null,
                            () -> {
                                started.complete(null);
                                return stopped;
                            });
            old.ready(
                            ZLinkLocationRuntimeTestAccess.committed(
                                    ZLinkAuthorityKeyCodec.actor("isolated"),
                                    runtime.currentOwnerToken()))
                    .toCompletableFuture()
                    .join();
            var other =
                    runtime.execution(
                            ZLinkAuthorityKeyCodec.actor("healthy"),
                            () -> true,
                            () -> null,
                            () -> {});
            other.ready(
                            ZLinkLocationRuntimeTestAccess.committed(
                                    ZLinkAuthorityKeyCodec.actor("healthy"),
                                    runtime.currentOwnerToken()))
                    .toCompletableFuture()
                    .join();
            store.write(
                            new ZLinkStoreWriteRequest(
                                    List.of(),
                                    List.of(
                                            new ZLinkStorePut(
                                                    ZLinkAuthorityKeyCodec.storeKey(key),
                                                    new byte[] {'{'},
                                                    null))),
                            () -> false)
                    .toCompletableFuture()
                    .join();
            var rejected =
                    assertThrows(
                            java.util.concurrent.CompletionException.class,
                            () -> repository.read(key, () -> false).toCompletableFuture().join());
            assertEquals(
                    ZLinkFrameworkErrorKind.DATA_LOST,
                    assertInstanceOf(ZLinkFrameworkException.class, rejected.getCause()).kind());

            var leaseBeforeDiscard = runtime.ownerLeaseRenewedAt();
            var renewal = runtime.renewOwnerLeaseOnce().toCompletableFuture();
            started.get(3, TimeUnit.SECONDS);
            // A pending handler cannot prove disposal within this renewal (§3.5, step 3).
            assertFalse(renewal.get(3, TimeUnit.SECONDS));
            assertEquals(leaseBeforeDiscard, runtime.ownerLeaseRenewedAt());
            assertTrue(
                    assertInstanceOf(
                                    ZLinkStoreScanPageResult.class,
                                    store.scan(ack, () -> false).toCompletableFuture().join())
                            .value()
                            .items()
                            .isEmpty());
            other.check(true);
            assertThrows(ZLinkFrameworkException.class, () -> old.check(true));
            stopped.complete(null);
            assertTrue(
                    runtime.renewOwnerLeaseOnce().toCompletableFuture().get(3, TimeUnit.SECONDS));
            assertEquals(
                    1,
                    assertInstanceOf(
                                    ZLinkStoreScanPageResult.class,
                                    store.scan(ack, () -> false).toCompletableFuture().join())
                            .value()
                            .items()
                            .size());
            assertThrows(ZLinkFrameworkException.class, () -> old.check(true));
            other.check(true);
            runtime.isolationCleanupCompletion().toCompletableFuture().get(3, TimeUnit.SECONDS);
            nanos.addAndGet(Duration.ofSeconds(20).toNanos());
            assertTrue(runtime.renewOwnerLeaseOnce().toCompletableFuture().join());
            runtime.isolationCleanupCompletion().toCompletableFuture().get(3, TimeUnit.SECONDS);
            assertInstanceOf(
                    systems.zlink.framework.locationprovider.ZLinkStoreReadFound.class,
                    store.read(ZLinkAuthorityKeyCodec.storeKey(key), () -> false)
                            .toCompletableFuture()
                            .join());
            nanos.addAndGet(Duration.ofSeconds(15).toNanos());
            assertTrue(runtime.renewOwnerLeaseOnce().toCompletableFuture().join());
            runtime.isolationCleanupCompletion().toCompletableFuture().get(3, TimeUnit.SECONDS);
            assertInstanceOf(
                    systems.zlink.framework.locationprovider.ZLinkStoreReadMissing.class,
                    store.read(ZLinkAuthorityKeyCodec.storeKey(key), () -> false)
                            .toCompletableFuture()
                            .join());
            assertThrows(ZLinkFrameworkException.class, () -> old.check(true));
            var next =
                    runtime.execution(
                            key,
                            () -> true,
                            () -> null,
                            () -> {});
            next.ready(
                            ZLinkLocationRuntimeTestAccess.committed(
                                    ZLinkAuthorityKeyCodec.actor("isolated"),
                                    runtime.currentOwnerToken()))
                    .toCompletableFuture()
                    .join();
            next.check(true);
        } finally {
            stopped.complete(null);
        }
    }

    @Test
    void stopCancelsRecoveryPublicationAndLateStoreCompletionDoesNotContinue() throws Exception {
        var store = new ZLinkInMemoryLocationStore(Clock.fixed(Instant.EPOCH, ZoneOffset.UTC));
        var scheduler = new ZLinkLocationFirstHeartbeatTest.RecordingScheduler();
        var descriptorWrite = new CompletableFuture<Void>();
        var descriptorRequested = new CompletableFuture<Void>();
        var publications = new AtomicInteger();
        var timeout = Duration.ofMillis(500);
        try (var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(store),
                        "recovery-stop",
                        Duration.ofSeconds(15),
                        Duration.ofSeconds(1),
                        timeout,
                        () -> 0L,
                        scheduler)) {
            runtime.start(RoutingId.from("node-a")).toCompletableFuture().join();
            runtime.setOwnerLeaseRecoveryListener(
                    ignored -> {
                        publications.incrementAndGet();
                        return runtime.writeDescriptor(
                                        () -> {
                                            descriptorRequested.complete(null);
                                            return descriptorWrite;
                                        })
                                .thenRun(publications::incrementAndGet);
                    });
            var publication = runtime.publishWithStartupOwnerLease().toCompletableFuture();
            descriptorRequested.get(1, TimeUnit.SECONDS);
            assertFalse(publication.isDone());
            runtime.stop().toCompletableFuture().get(timeout.toNanos(), TimeUnit.NANOSECONDS);
            try {
                assertTrue(publication.isDone(), "stop cancels the recovery publication wait");
            } finally {
                descriptorWrite.complete(null);
            }
            assertTrue(publication.isCompletedExceptionally());
            assertEquals(1, publications.get(), "a late Store completion must not publish again");
        }
    }

    @Test
    void recoveryPublicationTimeoutReleasesSingleFlightForTheNextRenewal() throws Exception {
        var store = new ZLinkInMemoryLocationStore(Clock.fixed(Instant.EPOCH, ZoneOffset.UTC));
        var scheduler = new ZLinkLocationFirstHeartbeatTest.RecordingScheduler();
        var storePublication = new CompletableFuture<Void>();
        var publications = new AtomicInteger();
        var clock = new AtomicLong(1L);
        var timeout = Duration.ofMillis(50);
        try (var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(store),
                        "recovery-timeout",
                        Duration.ofSeconds(15),
                        Duration.ofSeconds(1),
                        timeout,
                        clock::get,
                        scheduler)) {
            runtime.start(RoutingId.from("node-a")).toCompletableFuture().join();
            runtime.setOwnerLeaseRecoveryListener(
                    ignored ->
                            publications.incrementAndGet() == 1
                                    ? runtime.writeDescriptor(() -> storePublication)
                                    : CompletableFuture.completedFuture(null));
            var scheduled = scheduler.nextTask();
            var publication = runtime.publishWithStartupOwnerLease().toCompletableFuture();
            assertFalse(publication.isDone());
            var deadline = scheduled.get(1, TimeUnit.SECONDS);
            assertEquals(timeout.toNanos(), deadline.getDelay(TimeUnit.NANOSECONDS));
            clock.addAndGet(timeout.toNanos());
            deadline.run();
            var failure =
                    assertThrows(
                            java.util.concurrent.ExecutionException.class,
                            () -> publication.get(1, TimeUnit.SECONDS));
            assertTrue(failure.getCause() instanceof java.util.concurrent.TimeoutException);
            assertTrue(runtime.renewOwnerLeaseOnce().toCompletableFuture().join());
            assertEquals(2, publications.get());
            storePublication.complete(null);
            assertEquals(2, publications.get());
        } finally {
            storePublication.complete(null);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void renewalsJoinTheStartupOrRenewalPublicationAlreadyInFlight(boolean startupPublication)
            throws Exception {
        var store = new ZLinkInMemoryLocationStore(Clock.fixed(Instant.EPOCH, ZoneOffset.UTC));
        var scheduler = new ZLinkLocationFirstHeartbeatTest.RecordingScheduler();
        var publication = new CompletableFuture<Void>();
        var publications = new AtomicInteger();
        try (var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(store),
                        "owner",
                        Duration.ofSeconds(15),
                        Duration.ofSeconds(5),
                        Duration.ofSeconds(3),
                        () -> 0L,
                        scheduler,
                        new ZLinkStateLane(Runnable::run))) {
            // Run lane turns inline so return from renew proves its publication dispatch ran.
            // The pending publication remains asynchronous and never holds a lane turn.
            runtime.setOwnerLeaseRecoveryListener(
                    published -> {
                        publications.incrementAndGet();
                        return publication;
                    });
            runtime.start(RoutingId.from("node")).toCompletableFuture().join();
            try {
                var first =
                        startupPublication
                                ? runtime.publishWithStartupOwnerLease()
                                : runtime.renewOwnerLeaseOnce();
                assertEquals(1, publications.get());
                var second = runtime.renewOwnerLeaseOnce();
                var third = runtime.renewOwnerLeaseOnce();
                assertEquals(1, publications.get(), "renewals must join the running publication");
                assertTrue(runtime.isOwnerAdmissionOpen());
                assertFalse(first.toCompletableFuture().isDone());
                assertFalse(second.toCompletableFuture().isDone());
                assertFalse(third.toCompletableFuture().isDone());
                publication.complete(null);
                first.toCompletableFuture().join();
                assertTrue(second.toCompletableFuture().join());
                assertTrue(third.toCompletableFuture().join());
                assertTrue(runtime.renewOwnerLeaseOnce().toCompletableFuture().join());
                assertEquals(2, publications.get(), "the next renewal retries after completion");
            } finally {
                publication.complete(null);
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"false, false", "true, false", "true, true"})
    void aRenewalConfirmsOnlyAStallThatPrecededIt(boolean stallsDuringRenewal, boolean queuedResult)
            throws Exception {
        var clock = new AtomicLong(Duration.ofSeconds(1).toNanos());
        var scheduler = new ZLinkLocationFirstHeartbeatTest.RecordingScheduler();
        var response = new CompletableFuture<ZLinkOwnerLeaseRenewResult>();
        var submitted = new CompletableFuture<Void>();
        var renewals = new AtomicInteger();
        var releaseTurn = new CompletableFuture<Void>();
        var store =
                new ZLinkLocationStoreTestAdapter() {
                    @Override
                    public CompletionStage<ZLinkOwnerLeaseClaimResult> claimOwnerLease(
                            String ownerId, Duration ttl) {
                        return CompletableFuture.completedFuture(
                                new ZLinkOwnerLeaseClaimed(
                                        new ZLinkLocationOwnerToken(ownerId, 1),
                                        Instant.EPOCH.plus(ttl),
                                        Instant.EPOCH));
                    }

                    @Override
                    public CompletionStage<ZLinkOwnerLeaseRenewResult> renewOwnerLease(
                            ZLinkLocationOwnerToken token, Duration ttl) {
                        submitted.complete(null);
                        return response;
                    }
                };
        try (var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(store),
                        "owner",
                        Duration.ofSeconds(15),
                        Duration.ofSeconds(5),
                        Duration.ofSeconds(3),
                        clock::get,
                        scheduler)) {
            try {
                runtime.start(RoutingId.from("node"))
                        .toCompletableFuture()
                        .get(30, TimeUnit.SECONDS);
                runtime.setOwnerLeaseRecoveryListener(
                        published -> {
                            renewals.incrementAndGet();
                            assertTrue(published, "the token of the descriptors did not change");
                            return CompletableFuture.completedFuture(null);
                        });
                long renewalStarted = Duration.ofSeconds(9).toNanos();
                clock.set(renewalStarted);
                assertTrue(runtime.isOwnerAdmissionOpen());
                var renewal = runtime.renewOwnerLeaseOnce().toCompletableFuture();
                submitted.get(30, TimeUnit.SECONDS);
                assertFalse(renewal.isDone());
                CompletionStage<Void> heldTurn = CompletableFuture.completedFuture(null);
                var renewed =
                        new ZLinkOwnerLeaseRenewed(Instant.EPOCH.plusSeconds(15), Instant.EPOCH);
                if (queuedResult) {
                    var lane = runtime.stateLane;
                    var entered = new CompletableFuture<Void>();
                    heldTurn =
                            lane.runAsync(
                                    () -> {
                                        entered.complete(null);
                                        releaseTurn.join();
                                    });
                    entered.get(30, TimeUnit.SECONDS);
                    response.complete(renewed);
                }
                clock.set(Duration.ofSeconds(10).toNanos());
                if (stallsDuringRenewal) {
                    clock.set(renewalStarted + ZLinkTimerAdmissionTestRuntime.STALL.toNanos());
                    if (!queuedResult) assertFalse(runtime.isOwnerAdmissionOpen());
                }
                if (!queuedResult) response.complete(renewed);
                assertFalse(
                        queuedResult && renewal.isDone(),
                        "queued result must wait for its state turn");
                releaseTurn.complete(null);
                heldTurn.toCompletableFuture().get(30, TimeUnit.SECONDS);
                assertTrue(renewal.get(30, TimeUnit.SECONDS));
                assertEquals(1, renewals.get());
                assertEquals(!stallsDuringRenewal, runtime.isOwnerAdmissionOpen());
                if (stallsDuringRenewal) {
                    renewalStarted = clock.get();
                    assertTrue(
                            runtime.renewOwnerLeaseOnce()
                                    .toCompletableFuture()
                                    .get(30, TimeUnit.SECONDS));
                    assertEquals(2, renewals.get());
                }
                clock.set(renewalStarted + ZLinkTimerAdmissionTestRuntime.STALL.toNanos() - 1);
                assertTrue(runtime.isOwnerAdmissionOpen());
                clock.incrementAndGet();
                assertFalse(
                        runtime.isOwnerAdmissionOpen(),
                        "the next stall counts from the start of the renewal, not from its answer");
            } finally {
                releaseTurn.complete(null);
                response.completeExceptionally(new CancellationException("test cleanup"));
            }
        }
    }
}
