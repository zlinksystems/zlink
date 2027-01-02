/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locationprovider.ZLinkStoreDelete;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreReadMissing;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimConflict;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseReadResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseReleaseResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseRenewResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseRenewStale;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreFormatResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreId;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreObserver;
import systems.zlink.framework.testing.ZLinkLocationStoreTestAdapter;
import systems.zlink.framework.testing.ZLinkMonotonicClock;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

/**
 * Verifies that an isolation scan returning after its owner lease attempt ended leaves newer
 * objects and the Store untouched.
 */
final class ZLinkIsolationAttemptFenceTest {
    private static final String HOST = "isolation-fence-host";
    private static final Duration TTL = Duration.ofSeconds(30);
    private static final Duration RENEW_INTERVAL = Duration.ofSeconds(5);
    private static final Duration RENEW_TIMEOUT = Duration.ofSeconds(3);
    private static final Duration RELEASE_WAIT = Duration.ofSeconds(35);

    @Test
    void lateRenewalScanAfterDeadlineDoesNotDiscardNewObjectOrWriteLease() throws Exception {
        var nanos = new AtomicLong();
        var backing =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess.create(
                        new ZLinkMonotonicClock(Instant.EPOCH, nanos::get));
        var store = new ControlledIsolationStore(backing);
        var repository = new ZLinkProviderLocationRepository(store, nanos::get, RELEASE_WAIT);
        var scheduler = new ZLinkLocationFirstHeartbeatTest.RecordingScheduler();
        var key = ZLinkAuthorityKeyCodec.actor("actor-1");
        try (var runtime = runtime(repository, nanos, scheduler)) {
            await(runtime.start(RoutingId.from("node")));
            var old = trackReady(runtime, key);
            isolateAt(backing, repository, nanos, key, Duration.ofSeconds(1));

            store.holdNextIsolationScan();
            var timeout = nextTimeout(scheduler);
            var lateAttempt = runtime.renewOwnerLeaseOnce();
            await(store.scanEntered);
            var heldResult = await(store.capturedScan);

            nanos.addAndGet(RENEW_TIMEOUT.toNanos());
            await(timeout).run();
            assertFalse(await(lateAttempt));

            assertTrue(await(runtime.renewOwnerLeaseOnce()));
            assertTrue(old.discarded());
            cleanupIsolationAndVerifyRemoved(backing, runtime, nanos, key);

            var next = trackReady(runtime, key);
            store.writes.clear();
            store.heldScan.complete(heldResult);
            await(runtime.stateLane.runAsync(() -> null));

            assertFalse(next.discarded());
            assertTrue(next.authorityConfirmed());
            assertDoesNotThrow(() -> next.check(true));
            assertTrue(runtime.isOwnerAdmissionOpen());
            assertNull(runtime.lastError());
            assertEquals(List.of(), store.writes);
        } finally {
            store.releaseIfHeld();
        }
    }

    @Test
    void supersededRenewalScanBeforeDeadlineDoesNotDiscardNewObjectOrWriteLease() throws Exception {
        var nanos = new AtomicLong();
        var backing =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess.create(
                        new ZLinkMonotonicClock(Instant.EPOCH, nanos::get));
        var store = new ControlledIsolationStore(backing);
        var repository = new ZLinkProviderLocationRepository(store, nanos::get, RELEASE_WAIT);
        var scheduler = new ZLinkLocationFirstHeartbeatTest.RecordingScheduler();
        var key = ZLinkAuthorityKeyCodec.actor("actor-superseded");
        try (var runtime = runtime(repository, nanos, scheduler)) {
            await(runtime.start(RoutingId.from("node")));
            var old = trackReady(runtime, key);
            isolateAt(backing, repository, nanos, key, Duration.ofSeconds(1));

            store.holdNextIsolationScan();
            var lateAttempt = runtime.renewOwnerLeaseOnce();
            await(store.scanEntered);
            var heldResult = await(store.capturedScan);

            // Start and complete a newer attempt while the earlier attempt is still inside its
            // deadline.
            assertTrue(await(runtime.renewOwnerLeaseOnce()));
            assertTrue(old.discarded());
            cleanupIsolationAndVerifyRemoved(backing, runtime, nanos, key);

            var next = trackReady(runtime, key);
            store.writes.clear();
            store.heldScan.complete(heldResult);
            await(runtime.stateLane.runAsync(() -> null));
            assertFalse(await(lateAttempt));

            assertFalse(next.discarded());
            assertTrue(next.authorityConfirmed());
            assertDoesNotThrow(() -> next.check(true));
            assertTrue(runtime.isOwnerAdmissionOpen());
            assertNull(runtime.lastError());
            assertEquals(List.of(), store.writes);
        } finally {
            store.releaseIfHeld();
        }
    }

    @Test
    void lateJoinScanAfterDeadlineDoesNotDiscardNewObjectOrWriteLease() throws Exception {
        var nanos = new AtomicLong();
        var backing =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess.create(
                        new ZLinkMonotonicClock(Instant.EPOCH, nanos::get));
        var store = new ControlledIsolationStore(backing);
        var repository = new ZLinkProviderLocationRepository(store, nanos::get, RELEASE_WAIT);
        var scheduler = new ZLinkLocationFirstHeartbeatTest.RecordingScheduler();
        var key = ZLinkAuthorityKeyCodec.actor("actor-join");
        try (var runtime = runtime(repository, nanos, scheduler)) {
            await(runtime.start(RoutingId.from("node")));
            var initialToken = runtime.currentOwnerToken();
            var old = trackReady(runtime, key);
            isolateAt(backing, repository, nanos, key, Duration.ofSeconds(1));

            await(repository.releaseOwnerLease(initialToken));
            store.holdNextIsolationScan();
            var timeout = nextTimeout(scheduler);
            var lateJoin = runtime.renewOwnerLeaseOnce();
            await(store.scanEntered);
            var heldResult = await(store.capturedScan);

            nanos.addAndGet(RENEW_TIMEOUT.toNanos());
            await(timeout).run();
            assertFalse(await(lateJoin));

            assertTrue(await(runtime.renewOwnerLeaseOnce()));
            assertTrue(old.discarded());
            cleanupIsolationAndVerifyRemoved(backing, runtime, nanos, key);

            var next = trackReady(runtime, key);
            store.writes.clear();
            store.heldScan.complete(heldResult);
            await(runtime.stateLane.runAsync(() -> null));

            assertFalse(next.discarded());
            assertTrue(next.authorityConfirmed());
            assertDoesNotThrow(() -> next.check(true));
            assertTrue(runtime.isOwnerAdmissionOpen());
            assertNull(runtime.lastError());
            assertEquals(List.of(), store.writes);
        } finally {
            store.releaseIfHeld();
        }
    }

    @Test
    void lateConfirmScanAfterDeadlineDoesNotDiscardNewObjectOrWriteLease() throws Exception {
        var nanos = new AtomicLong();
        var backing =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess.create(
                        new ZLinkMonotonicClock(Instant.EPOCH, nanos::get));
        var store = new ControlledIsolationStore(backing);
        var base = new ZLinkProviderLocationRepository(store, nanos::get, RELEASE_WAIT);
        var repository = new ConfirmPathRepository(base);
        var scheduler = new ZLinkLocationFirstHeartbeatTest.RecordingScheduler();
        var key = ZLinkAuthorityKeyCodec.actor("actor-confirm");
        try (var runtime = runtime(repository, nanos, scheduler)) {
            await(runtime.start(RoutingId.from("node")));
            var initialToken = runtime.currentOwnerToken();
            var old = trackReady(runtime, key);
            isolateAt(backing, base, nanos, key, Duration.ofSeconds(1));

            store.holdNextIsolationScan();
            repository.armConfirmPath();
            var timeout = nextTimeout(scheduler);
            var lateConfirm = runtime.renewOwnerLeaseOnce();
            await(store.scanEntered);
            var heldResult = await(store.capturedScan);

            nanos.addAndGet(RENEW_TIMEOUT.toNanos());
            await(timeout).run();
            assertFalse(await(lateConfirm));

            // Replace the old lease so the next join completes normally.
            await(base.releaseOwnerLease(initialToken));
            assertTrue(await(runtime.renewOwnerLeaseOnce()));
            assertTrue(old.discarded());
            cleanupIsolationAndVerifyRemoved(backing, runtime, nanos, key);

            var next = trackReady(runtime, key);
            store.writes.clear();
            store.heldScan.complete(heldResult);
            await(runtime.stateLane.runAsync(() -> null));

            assertFalse(next.discarded());
            assertTrue(next.authorityConfirmed());
            assertDoesNotThrow(() -> next.check(true));
            assertTrue(runtime.isOwnerAdmissionOpen());
            assertNull(runtime.lastError());
            assertEquals(List.of(), store.writes);
        } finally {
            store.releaseIfHeld();
        }
    }

    @Test
    void currentAttemptScanStartedBeforeCleanupAndNewReadyDoesNotDiscardNewObject()
            throws Exception {
        var nanos = new AtomicLong();
        var backing =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess.create(
                        new ZLinkMonotonicClock(Instant.EPOCH, nanos::get));
        var store = new ControlledIsolationStore(backing);
        var repository = new ZLinkProviderLocationRepository(store, nanos::get, RELEASE_WAIT);
        var scheduler = new ZLinkLocationFirstHeartbeatTest.RecordingScheduler();
        var key = ZLinkAuthorityKeyCodec.actor("actor-overlap");
        var authorityKey = ZLinkAuthorityKeyCodec.storeKey(key);
        try (var runtime = runtime(repository, nanos, scheduler)) {
            await(runtime.start(RoutingId.from("node")));
            var old = trackReady(runtime, key);
            isolateAt(backing, repository, nanos, key, Duration.ofSeconds(1));

            assertTrue(await(runtime.renewOwnerLeaseOnce()));
            assertTrue(old.discarded());
            await(runtime.isolationCleanupCompletion());

            // Advance past q + renew interval + TTL so the next renewal starts cleanup.
            nanos.addAndGet(Duration.ofSeconds(40).toNanos());
            store.holdNextIsolationDelete(authorityKey);
            assertTrue(await(runtime.renewOwnerLeaseOnce()));
            await(store.deleteEntered);

            // Start the overlapping renewal (still within its deadline and current) and hold its
            // scan containing the old marker until cleanup deletes the marker and a new object
            // becomes ready.
            store.holdNextIsolationScan();
            var overlappingAttempt = runtime.renewOwnerLeaseOnce();
            await(store.scanEntered);
            var heldResult = await(store.capturedScan);

            store.heldDelete.complete(null);
            await(runtime.isolationCleanupCompletion());
            assertInstanceOf(
                    ZLinkStoreReadMissing.class, await(backing.read(authorityKey, () -> false)));

            var next = trackReady(runtime, key);
            assertFalse(next.discarded());

            store.heldScan.complete(heldResult);
            assertTrue(await(overlappingAttempt));

            assertFalse(next.discarded());
            assertTrue(next.authorityConfirmed());
            assertDoesNotThrow(() -> next.check(true));
            assertTrue(runtime.isOwnerAdmissionOpen());
            assertNull(runtime.lastError());
        } finally {
            store.releaseIfHeld();
        }
    }

    /** §3.5 item 3: a lease does not acknowledge an ID whose object may still run. */
    @Test
    void isolatedObjectReadyDuringAttemptIsDiscardedBeforeItsAcknowledgment() throws Exception {
        var nanos = new AtomicLong();
        var backing =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess.create(
                        new ZLinkMonotonicClock(Instant.EPOCH, nanos::get));
        var store = new ControlledIsolationStore(backing);
        var repository = new ZLinkProviderLocationRepository(store, nanos::get, RELEASE_WAIT);
        var scheduler = new ZLinkLocationFirstHeartbeatTest.RecordingScheduler();
        var key = ZLinkAuthorityKeyCodec.actor("actor-ready-late");
        try (var runtime = runtime(repository, nanos, scheduler)) {
            await(runtime.start(RoutingId.from("node")));
            isolateAt(backing, repository, nanos, key, Duration.ofSeconds(1));
            store.holdNextIsolationScan();
            var attempt = runtime.renewOwnerLeaseOnce();
            await(store.scanEntered);
            var heldResult = await(store.capturedScan);
            var execution = trackReady(runtime, key);
            store.writes.clear();

            store.heldScan.complete(heldResult);
            assertTrue(await(attempt));

            // The lease that this attempt wrote needs the closed admission (§3.5 item 3).
            assertTrue(execution.discarded());
            assertTrue(store.wroteAcknowledgment());
        } finally {
            store.releaseIfHeld();
        }
    }

    /** §3.5 item 2: a disposal that fails after the isolation began is repeated. */
    @Test
    void isolationThatBeginsDuringANormalCleanupRepeatsItsFailedDisposal() throws Exception {
        var nanos = new AtomicLong();
        var backing =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess.create(
                        new ZLinkMonotonicClock(Instant.EPOCH, nanos::get));
        var store = new ControlledIsolationStore(backing);
        var repository = new ZLinkProviderLocationRepository(store, nanos::get, RELEASE_WAIT);
        var scheduler = new ZLinkLocationFirstHeartbeatTest.RecordingScheduler();
        var key = ZLinkAuthorityKeyCodec.actor("actor-disposal");
        try (var runtime = runtime(repository, nanos, scheduler)) {
            await(runtime.start(RoutingId.from("node")));
            var disposals = new CopyOnWriteArrayList<CompletableFuture<Void>>();
            var retryStarted = new CompletableFuture<Void>();
            var execution =
                    runtime.executionAsync(
                            () -> key,
                            () -> true,
                            () -> false,
                            () -> null,
                            () -> {
                                var disposal = new CompletableFuture<Void>();
                                disposals.add(disposal);
                                if (disposals.size() == 2) retryStarted.complete(null);
                                return disposal;
                            });
            await(
                    execution.ready(
                            ZLinkLocationRuntimeTestAccess.committed(
                                    key, runtime.currentOwnerToken())));
            execution.discard();
            // The cleanup of a discarded object starts here and waits for its disposal.
            var normal = runtime.renewOwnerLeaseOnce();
            isolateAt(backing, repository, nanos, key, Duration.ofSeconds(1));
            store.writes.clear();
            var isolated = runtime.renewOwnerLeaseOnce();
            await(runtime.stateLane.runAsync(() -> null));
            assertFalse(execution.authorityConfirmed());

            disposals.getFirst().completeExceptionally(new IllegalStateException("disposal"));
            await(normal);
            await(isolated);
            assertFalse(store.wroteAcknowledgment());

            var repeated = runtime.renewOwnerLeaseOnce();
            await(retryStarted);
            assertEquals(2, disposals.size());
            assertFalse(store.wroteAcknowledgment());

            disposals.getLast().complete(null);
            await(repeated);
            assertTrue(await(runtime.renewOwnerLeaseOnce()));
            assertTrue(store.wroteAcknowledgment());
        } finally {
            store.releaseIfHeld();
        }
    }

    @Test
    void isolatedObjectReadyBeforeCurrentAttemptIsStillDiscarded() throws Exception {
        var nanos = new AtomicLong();
        var backing =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess.create(
                        new ZLinkMonotonicClock(Instant.EPOCH, nanos::get));
        var store = new ControlledIsolationStore(backing);
        var repository = new ZLinkProviderLocationRepository(store, nanos::get, RELEASE_WAIT);
        var scheduler = new ZLinkLocationFirstHeartbeatTest.RecordingScheduler();
        var key = ZLinkAuthorityKeyCodec.actor("actor-truly-isolated");
        try (var runtime = runtime(repository, nanos, scheduler)) {
            await(runtime.start(RoutingId.from("node")));
            var isolated = trackReady(runtime, key);
            isolateAt(backing, repository, nanos, key, Duration.ofSeconds(1));

            assertTrue(await(runtime.renewOwnerLeaseOnce()));

            assertTrue(isolated.discarded());
            assertFalse(isolated.authorityConfirmed());
            assertThrows(ZLinkFrameworkException.class, () -> isolated.check(true));
        } finally {
            store.releaseIfHeld();
        }
    }

    private static ZLinkLocationRuntime runtime(
            ZLinkLocationRepository repository,
            AtomicLong nanos,
            ZLinkLocationFirstHeartbeatTest.RecordingScheduler scheduler) {
        return new ZLinkLocationRuntime(
                ZLinkRegisteredLocationStores.fromUnified(repository),
                HOST,
                TTL,
                RENEW_INTERVAL,
                RENEW_TIMEOUT,
                nanos::get,
                scheduler,
                new ZLinkStateLane(Runnable::run));
    }

    private static ZLinkLocationRuntime.Execution trackReady(
            ZLinkLocationRuntime runtime, String key) {
        var execution = runtime.execution(key, () -> true, () -> null, () -> {});
        await(
                execution.ready(
                        ZLinkLocationRuntimeTestAccess.committed(
                                key, runtime.currentOwnerToken())));
        execution.check(true);
        return execution;
    }

    private static void isolateAt(
            ZLinkInMemoryLocationStore backing,
            ZLinkProviderLocationRepository repository,
            AtomicLong nanos,
            String key,
            Duration offset) {
        nanos.addAndGet(offset.toNanos());
        await(
                backing.write(
                        new ZLinkStoreWriteRequest(
                                List.of(),
                                List.of(
                                        new ZLinkStorePut(
                                                ZLinkAuthorityKeyCodec.storeKey(key),
                                                new byte[] {'{'},
                                                null))),
                        () -> false));
        var rejected =
                assertThrows(
                        CompletionException.class, () -> await(repository.read(key, () -> false)));
        assertEquals(
                ZLinkFrameworkErrorKind.DATA_LOST,
                assertInstanceOf(ZLinkFrameworkException.class, rejected.getCause()).kind());
    }

    private static void cleanupIsolationAndVerifyRemoved(
            ZLinkInMemoryLocationStore backing,
            ZLinkLocationRuntime runtime,
            AtomicLong nanos,
            String key) {
        await(runtime.isolationCleanupCompletion());
        nanos.addAndGet(Duration.ofSeconds(20).toNanos());
        assertTrue(await(runtime.renewOwnerLeaseOnce()));
        await(runtime.isolationCleanupCompletion());
        nanos.addAndGet(Duration.ofSeconds(20).toNanos());
        assertTrue(await(runtime.renewOwnerLeaseOnce()));
        await(runtime.isolationCleanupCompletion());
        assertInstanceOf(
                ZLinkStoreReadMissing.class,
                await(backing.read(ZLinkAuthorityKeyCodec.storeKey(key), () -> false)));
    }

    private static CompletableFuture<ZLinkLocationFirstHeartbeatTest.ScheduledTask<?>> nextTimeout(
            ZLinkLocationFirstHeartbeatTest.RecordingScheduler scheduler) {
        return scheduler.nextTask(
                task -> task.getDelay(TimeUnit.NANOSECONDS) == RENEW_TIMEOUT.toNanos());
    }

    private static <T> T await(CompletionStage<T> stage) {
        try {
            return stage.toCompletableFuture().get(5, TimeUnit.SECONDS);
        } catch (java.util.concurrent.ExecutionException failure) {
            throw new CompletionException(failure.getCause());
        } catch (Exception failure) {
            throw new CompletionException(failure);
        }
    }

    private static final class ControlledIsolationStore implements ZLinkLocationStore {
        private final ZLinkLocationStore delegate;
        private final AtomicBoolean holdNext = new AtomicBoolean();
        private volatile ZLinkStoreKey heldDeleteKey;
        final CompletableFuture<Void> scanEntered = new CompletableFuture<>();
        final CompletableFuture<ZLinkStoreScanResult> capturedScan = new CompletableFuture<>();
        final CompletableFuture<ZLinkStoreScanResult> heldScan = new CompletableFuture<>();
        final CompletableFuture<Void> deleteEntered = new CompletableFuture<>();
        final CompletableFuture<Void> heldDelete = new CompletableFuture<>();
        final List<ZLinkStoreWriteRequest> writes = new CopyOnWriteArrayList<>();

        boolean wroteAcknowledgment() {
            return writes.stream()
                    .flatMap(write -> write.mutations().stream())
                    .anyMatch(
                            mutation ->
                                    mutation instanceof ZLinkStorePut put
                                            && put.key().value().contains("-ack"));
        }

        ControlledIsolationStore(ZLinkLocationStore delegate) {
            this.delegate = delegate;
        }

        void holdNextIsolationScan() {
            holdNext.set(true);
        }

        void holdNextIsolationDelete(ZLinkStoreKey authorityKey) {
            heldDeleteKey = authorityKey;
        }

        void releaseIfHeld() {
            if (!heldDelete.isDone()) heldDelete.complete(null);
            if (!heldScan.isDone()) {
                var captured = capturedScan.getNow(null);
                if (captured != null) heldScan.complete(captured);
                else heldScan.completeExceptionally(new IllegalStateException("released"));
            }
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            return delegate.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            writes.add(request);
            ZLinkStoreKey target = heldDeleteKey;
            if (target != null
                    && request.mutations().stream()
                            .anyMatch(
                                    mutation ->
                                            mutation instanceof ZLinkStoreDelete delete
                                                    && delete.key().equals(target))) {
                heldDeleteKey = null;
                deleteEntered.complete(null);
                return heldDelete.thenCompose(ignored -> delegate.write(request, cancellation));
            }
            return delegate.write(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            var result = delegate.scan(request, cancellation);
            if ("authority-isolation\0".equals(request.prefix())
                    && holdNext.compareAndSet(true, false)) {
                return result.thenCompose(
                        page -> {
                            capturedScan.complete(page);
                            scanEntered.complete(null);
                            return heldScan;
                        });
            }
            return result;
        }
    }

    /** Routes one renewal through rejoin and one claim through confirmOwnerLease. */
    private static final class ConfirmPathRepository extends ZLinkLocationStoreTestAdapter {
        private final ZLinkProviderLocationRepository delegate;
        private final AtomicBoolean staleOnce = new AtomicBoolean();
        private final AtomicBoolean conflictOnce = new AtomicBoolean();

        ConfirmPathRepository(ZLinkProviderLocationRepository delegate) {
            this.delegate = delegate;
        }

        void armConfirmPath() {
            staleOnce.set(true);
            conflictOnce.set(true);
        }

        @Override
        public CompletionStage<ZLinkStoreId> readOrCreateStoreId(
                systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation
                        cancellation) {
            return delegate.readOrCreateStoreId(cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreFormatResult> convertStoreFormat(
                ZLinkStoreId storeId,
                systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation
                        cancellation) {
            return delegate.convertStoreFormat(storeId, cancellation);
        }

        @Override
        public void observeStore(ZLinkStoreObserver observer) {
            delegate.observeStore(observer);
        }

        @Override
        public void storeIdentified(ZLinkStoreId storeId) {
            delegate.storeIdentified(storeId);
        }

        @Override
        public void ownerLeaseAccepted(ZLinkLocationOwnerToken token) {
            delegate.ownerLeaseAccepted(token);
        }

        @Override
        public void storeReplaced() {
            delegate.storeReplaced();
        }

        @Override
        public CompletionStage<List<ZLinkMeshNodeDescriptor>> listAllMeshNodes() {
            return delegate.listAllMeshNodes();
        }

        @Override
        public CompletionStage<ZLinkOwnerLeaseClaimResult> claimOwnerLease(
                String ownerId, Duration leaseTtl) {
            return delegate.claimOwnerLease(ownerId, leaseTtl);
        }

        @Override
        public CompletionStage<ZLinkOwnerLeaseClaimResult> claimOwnerLease(
                String ownerId,
                Duration leaseTtl,
                ZLinkStoreId storeId,
                Function<Set<String>, CompletionStage<Set<String>>> discard) {
            if (conflictOnce.compareAndSet(true, false)) {
                return CompletableFuture.completedFuture(new ZLinkOwnerLeaseClaimConflict());
            }
            return delegate.claimOwnerLease(ownerId, leaseTtl, storeId, discard);
        }

        @Override
        public CompletionStage<ZLinkOwnerLeaseReadResult> confirmOwnerLease(
                String ownerId, Function<Set<String>, CompletionStage<Set<String>>> discard) {
            return delegate.confirmOwnerLease(ownerId, discard);
        }

        @Override
        public CompletionStage<ZLinkOwnerLeaseReadResult> readOwnerLease(String ownerId) {
            return delegate.readOwnerLease(ownerId);
        }

        @Override
        public CompletionStage<ZLinkOwnerLeaseRenewResult> renewOwnerLease(
                ZLinkLocationOwnerToken token, Duration leaseTtl) {
            return delegate.renewOwnerLease(token, leaseTtl);
        }

        @Override
        public CompletionStage<ZLinkOwnerLeaseRenewResult> renewOwnerLease(
                ZLinkLocationOwnerToken token,
                Duration leaseTtl,
                Function<Set<String>, CompletionStage<Set<String>>> discard) {
            if (staleOnce.compareAndSet(true, false)) {
                return CompletableFuture.completedFuture(new ZLinkOwnerLeaseRenewStale());
            }
            return delegate.renewOwnerLease(token, leaseTtl, discard);
        }

        @Override
        public CompletionStage<ZLinkOwnerLeaseReleaseResult> releaseOwnerLease(
                ZLinkLocationOwnerToken token) {
            return delegate.releaseOwnerLease(token);
        }

        @Override
        public CompletionStage<Boolean> cleanupIsolation(
                String key,
                systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation
                        cancellation) {
            return delegate.cleanupIsolation(key, cancellation);
        }
    }
}
