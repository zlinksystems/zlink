/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteApplied;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkExecutionRight;
import systems.zlink.framework.runtime.internal.locations.ZLinkExecutionRight.PeerConnection;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteIntent;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteStatus;
import systems.zlink.framework.runtime.internal.locations.ZLinkManualElapsedTime;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectCommitResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReservation;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReservationRequest;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReserved;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimed;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseReleaseResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementCapacityBundle;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreNewsMesh;
import systems.zlink.framework.testing.ZLinkMonotonicClock;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/** What {@link ZLinkLocationRuntime} tells the execution right and what it does with the answer. */
final class ZLinkExecutionRightConnectionTest {
    private static final Duration TTL = Duration.ofSeconds(30);
    private static final Duration INTERVAL = Duration.ofSeconds(5);
    private static final Duration TIMEOUT = Duration.ofSeconds(3);
    private static final Duration ISOLATION = Duration.ofSeconds(60);
    private static final Duration ALONE_DISCARD_DELAY = Duration.ofSeconds(15);
    private static final Duration STALL = INTERVAL.plus(TIMEOUT).plusMillis(1);

    /** Rule 2: any answer of the Store carries its time, not only that of a renewal. */
    @Test
    void theStoreTimeOfAnyReadEndsAnExpiredLease() {
        try (var host = new Fixture()) {
            var discarded = host.startObject();
            host.store.advance(TTL.minusMillis(1));
            await(host.repository.readOwnerLease("somebody"));
            assertTrue(host.runtime.holdsOwnerLease());
            assertFalse(discarded.isDone());

            host.store.advance(Duration.ofMillis(1));
            assertTrue(host.runtime.holdsOwnerLease(), "no answer has shown the end yet");
            await(host.repository.readOwnerLease("somebody"));
            await(discarded);
            assertFalse(host.runtime.holdsOwnerLease());
            assertFalse(host.runtime.isOwnerAdmissionOpen());
        }
    }

    /** Rule 1: a read outside the renewal that misses the own lease is a definite answer too. */
    @Test
    void aReadThatMissesTheOwnLeaseEndsTheRight() {
        try (var host = new Fixture()) {
            var discarded = host.startObject();
            host.endLeaseInStore();
            assertTrue(host.runtime.isOwnerAdmissionOpen(), "this host has not read it yet");
            await(host.repository.readOwnerLease("owner"));
            await(discarded);
            assertFalse(host.runtime.isOwnerAdmissionOpen());
            host.renew();
            assertTrue(host.runtime.isOwnerAdmissionOpen());
        }
    }

    /** Rule 3: only a host that shares its objects with another one ends by itself. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void anIsolatedHostEndsOnlyBesideAnotherObjectHost(boolean another) {
        try (var host = new Fixture()) {
            host.publishOwnDescriptor();
            if (another) host.publishDescriptorOfAnotherHost();
            host.renew();
            var discarded = host.startObject();

            host.store.available = false;
            host.failRenewalsFor(ISOLATION.minus(INTERVAL));
            assertTrue(host.runtime.isOwnerAdmissionOpen());
            host.failRenewalsFor(INTERVAL);
            assertEquals(!another, host.runtime.isOwnerAdmissionOpen());
            host.failRenewalsFor(ALONE_DISCARD_DELAY.minus(INTERVAL));
            assertFalse(discarded.isDone(), "a closed host waits before it discards");
            host.failRenewalsFor(INTERVAL);
            if (another) await(discarded);
            assertEquals(another, discarded.isDone());
            assertEquals(!another, host.runtime.isOwnerAdmissionOpen());
        }
    }

    /** §5.1: an Actor alone in its MeshName may still have been moved from another MeshName. */
    @Test
    void aHostAloneInItsMeshNameListsTheWholeNamespaceAtEveryRenewal() {
        try (var host = new Fixture()) {
            host.publishOwnDescriptor();
            for (int renewal = 0; renewal < 3; renewal++) {
                int before = host.store.namespaceScans.get();
                host.renew();
                assertTrue(host.store.namespaceScans.get() > before);
            }

            var other = host.publishDescriptorOfAnotherHost();
            host.runtime.meshNodesListed(Fixture.MESH, List.of(other));
            int before = host.store.namespaceScans.get();
            host.renew();
            assertEquals(
                    before,
                    host.store.namespaceScans.get(),
                    "the list of the own MeshName already names another object host");

            host.runtime.meshNodesListed(Fixture.MESH, List.of());
            host.renew();
            assertTrue(host.store.namespaceScans.get() > before);
        }
    }

    /** Rule 4: a suspend stops the monotonic clock, so the wall clock shows it. */
    @Test
    void aSuspendedHostStaysClosedUntilItsRenewalAndEveryNewProbeAreAnswered() {
        try (var host = new Fixture()) {
            var mesh = new Mesh();
            host.runtime.exchangeStoreNews(mesh);
            var peer = new PeerConnection(RoutingId.from("peer"), "mesh/1");
            mesh.right.peerReady(peer);
            mesh.right.probeAcknowledged(
                    peer,
                    ZLinkExecutionRight.NO_CONFIRMATION,
                    mesh.right.directNews().orElseThrow());
            assertTrue(host.runtime.isOwnerAdmissionOpen());

            host.time.suspend(STALL);
            assertFalse(host.runtime.isOwnerAdmissionOpen());
            assertEquals(1, mesh.probes.get());
            assertEquals(0L, host.nextHeartbeatDelay(), "the renewal does not wait its interval");
            var closed =
                    assertThrows(ZLinkFrameworkException.class, () -> host.runtime.startCreation());
            assertEquals(ZLinkFrameworkErrorKind.SHUTTING_DOWN, closed.kind());

            host.renew();
            assertFalse(host.runtime.isOwnerAdmissionOpen(), "the probe is still unanswered");
            mesh.right.probeAcknowledged(peer, ZLinkExecutionRight.NO_CONFIRMATION, null);
            assertFalse(host.runtime.isOwnerAdmissionOpen(), "an older probe confirms nothing");
            mesh.right.probeAcknowledged(
                    peer, mesh.right.confirmation().orElseThrow().number(), null);
            assertTrue(host.runtime.isOwnerAdmissionOpen());
            assertEquals(1, mesh.probes.get());
        }
    }

    /** An idle host has no turn that would judge the time, so a scheduled task does it. */
    @Test
    void aStallIsNoticedWithoutAnyTurn() {
        try (var host = new Fixture()) {
            var mesh = new Mesh();
            host.runtime.exchangeStoreNews(mesh);
            host.time.advance(INTERVAL.plus(TIMEOUT).plusNanos(1));
            assertEquals(0, mesh.probes.get());
            host.runJudgment();
            assertEquals(1, mesh.probes.get());
        }
    }

    /** Location Store §1: a counter that became smaller means that the Store lost writes. */
    @Test
    void aHostLeavesAStoreWhoseCounterWentBackAndJoinsItWithANewOwnerId() {
        try (var host = new Fixture()) {
            String previous = host.runtime.ownerId();
            var discarded = host.startObject();
            host.store.restoreOwnerCounter(1);
            assertTrue(host.runtime.holdsOwnerLease());

            // Any claim that this process makes reads the counter.
            await(host.repository.claimOwnerLease("somebody", TTL));
            await(discarded);
            assertFalse(host.runtime.isOwnerAdmissionOpen());

            host.renew();
            assertNotEquals(previous, host.runtime.ownerId());
            assertEquals(host.runtime.ownerId(), host.runtime.currentOwnerToken().ownerId());
        }
    }

    /**
     * §5.1 and §6.1: the creation ends with the right, before its factory does, and the next
     * renewal removes what it left in the Store.
     */
    @ParameterizedTest
    @CsvSource({"true, false", "true, true", "false, false", "false, true"})
    void aLostRightEndsACreationAndRemovesItsRecord(boolean leaseSurvives, boolean readyWritten) {
        try (var host = new Fixture()) {
            host.publishOwnDescriptor();
            host.publishDescriptorOfAnotherHost();
            host.renew();
            var creation = host.runtime.startCreation();
            var reservation = host.reserve("creating");
            creation.reservedAs(reservation);
            creation.requireHeld(reservation.targetOwner());
            var factory = new CompletableFuture<String>();
            var result = creation.untilLost(factory).toCompletableFuture();
            // The host has not learned that this write succeeded.
            if (readyWritten) host.writeReady(reservation);

            if (leaseSurvives) {
                // Only the host is cut off here; its Store keeps the lease.
                host.store.available = false;
                host.failRenewalsFor(ISOLATION.plus(ALONE_DISCARD_DELAY));
                host.store.available = true;
            } else {
                host.endLeaseInStore();
                host.renew();
            }
            assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, failureOf(result).kind());
            assertFalse(factory.isDone(), "nobody waits for the factory");
            assertEquals(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    assertThrows(
                                    ZLinkFrameworkException.class,
                                    () -> creation.requireHeld(reservation.targetOwner()))
                            .kind());

            host.renew();
            assertEquals(
                    leaseSurvives,
                    reservation.targetOwner().equals(host.runtime.currentOwnerToken()));
            assertInstanceOf(
                    ZLinkAuthorityMissing.class,
                    await(host.repository.read(reservation.authorityKey(), () -> false)));
            factory.complete("late");
            assertTrue(result.isCompletedExceptionally());
        }
    }

    /** §6.1: an ended creation leaves the object that somebody else created meanwhile alone. */
    @Test
    void aLostCreationKeepsTheRecordOfAnotherCreation() {
        try (var host = new Fixture()) {
            host.publishOwnDescriptor();
            var creation = host.runtime.startCreation();
            var ended = host.reserve("creating");
            creation.reservedAs(ended);
            await(host.repository.abort(ended, () -> false));
            var next = host.reserve("creating");
            host.writeReady(next);

            host.endLeaseInStore();
            host.renew();
            host.renew();
            assertEquals(
                    next.objectGeneration(),
                    assertInstanceOf(
                                    ZLinkAuthoritySnapshot.class,
                                    await(host.repository.read(next.authorityKey(), () -> false)))
                            .objectGeneration());
        }
    }

    private static ZLinkFrameworkException failureOf(CompletableFuture<?> stage) {
        var failure = assertThrows(ExecutionException.class, () -> stage.get(30, TimeUnit.SECONDS));
        return assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
    }

    private static <T> T await(CompletionStage<T> stage) {
        return stage.toCompletableFuture().orTimeout(30, TimeUnit.SECONDS).join();
    }

    private static final class Mesh implements ZLinkStoreNewsMesh {
        final AtomicInteger probes = new AtomicInteger();
        ZLinkExecutionRight right;

        @Override
        public void exchangeStoreNews(ZLinkExecutionRight value) {
            right = value;
        }

        @Override
        public void probeUnansweredContacts() {
            probes.incrementAndGet();
        }
    }

    /** One host whose clocks and Store clock move apart, renewed only by the test. */
    private static final class Fixture implements AutoCloseable {
        static final String MESH = "mesh";
        private static final RoutingId RID = RoutingId.from("own");

        final ZLinkManualElapsedTime time = new ZLinkManualElapsedTime();
        final ControlledStore store = new ControlledStore();
        final ZLinkLocationRepository repository = new ZLinkProviderLocationRepository(store);
        final ZLinkLocationRuntime runtime;
        private final ZLinkLocationRepository another = new ZLinkProviderLocationRepository(store);
        private final ZLinkLocationFirstHeartbeatTest.RecordingScheduler scheduler =
                new ZLinkLocationFirstHeartbeatTest.RecordingScheduler();

        Fixture() {
            time.advance(INTERVAL);
            runtime =
                    new ZLinkLocationRuntime(
                            ZLinkRegisteredLocationStores.fromUnified(repository),
                            "owner",
                            TTL,
                            INTERVAL,
                            TIMEOUT,
                            ISOLATION,
                            true,
                            time,
                            scheduler,
                            new ZLinkStateLane(Runnable::run));
            await(runtime.start(RID));
            renew();
        }

        void renew() {
            assertTrue(await(runtime.renewOwnerLeaseOnce()), runtime::lastError);
            await(runtime.objectHostScanCompletion());
        }

        void failRenewalsFor(Duration elapsed) {
            for (long step = 0; step < elapsed.dividedBy(INTERVAL); step++) {
                time.advance(INTERVAL);
                assertFalse(await(runtime.renewOwnerLeaseOnce()));
            }
        }

        /** Another process ended the lease, so the next renewal of this host is refused. */
        void endLeaseInStore() {
            assertEquals(
                    ZLinkOwnerLeaseReleaseResult.RELEASED,
                    await(another.releaseOwnerLease(runtime.currentOwnerToken())));
        }

        /** Completes when the host discards the object. */
        CompletableFuture<Void> startObject() {
            var discarded = new CompletableFuture<Void>();
            await(
                    ZLinkLocationStoreOutageTest.objectExecution(
                                    runtime, () -> true, () -> discarded.complete(null))
                            .ready());
            return discarded;
        }

        void publishOwnDescriptor() {
            publish(runtime.currentOwnerToken(), RID.toString());
        }

        ZLinkMeshNodeDescriptor publishDescriptorOfAnotherHost() {
            return publish(
                    assertInstanceOf(
                                    ZLinkOwnerLeaseClaimed.class,
                                    await(another.claimOwnerLease("another-owner", TTL)))
                            .token(),
                    // Sorts after the own descriptor, so it is on the second page.
                    "peer");
        }

        private ZLinkMeshNodeDescriptor publish(ZLinkLocationOwnerToken owner, String rid) {
            var descriptor =
                    ZLinkLocationDescriptorFixture.descriptor(
                            owner, rid, ZLinkPlacementObjectKind.USER_SPOT, 100);
            assertEquals(
                    ZLinkLocationWriteStatus.STORED,
                    await(another.updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM))
                            .status());
            return descriptor;
        }

        ZLinkObjectReservation reserve(String spotId) {
            return assertInstanceOf(
                            ZLinkObjectReserved.class,
                            await(
                                    repository.reserve(
                                            new ZLinkObjectReservationRequest(
                                                    ZLinkPlacementObjectKind.USER_SPOT,
                                                    ZLinkAuthorityKeyCodec.spot(spotId),
                                                    "room",
                                                    systems.zlink.framework.testing
                                                            .ZLinkTestCreationOperations.next(),
                                                    new ZLinkMeshNodeDescriptorKey(MESH, RID),
                                                    1,
                                                    runtime.currentOwnerToken(),
                                                    ready(spotId, runtime.currentOwnerToken()),
                                                    ZLinkPlacementCapacityBundle.spot(
                                                            ZLinkPlacementObjectKind.USER_SPOT,
                                                            "room",
                                                            1)),
                                            () -> false)))
                    .reservation();
        }

        void writeReady(ZLinkObjectReservation reservation) {
            assertEquals(
                    ZLinkObjectCommitResult.COMMITTED,
                    await(
                            repository.commit(
                                    reservation,
                                    ready("creating", reservation.targetOwner()),
                                    () -> false)));
        }

        private static byte[] ready(String spotId, ZLinkLocationOwnerToken owner) {
            return new ZLinkServiceAuthorityPayloadCodec()
                    .encodeUser(
                            ZLinkServiceAuthorityPayloadCodec.State.READY,
                            "room",
                            spotId,
                            owner.ownerId(),
                            owner.leaseGeneration(),
                            MESH,
                            RID,
                            1);
        }

        long nextHeartbeatDelay() {
            return scheduler.tasks.stream()
                    .filter(task -> !task.isDone())
                    .mapToLong(task -> task.getDelay(TimeUnit.NANOSECONDS))
                    .min()
                    .orElseThrow();
        }

        void runJudgment() {
            long delay = INTERVAL.plus(TIMEOUT).plusNanos(1).toNanos();
            List.copyOf(scheduler.tasks).stream()
                    .filter(task -> !task.isDone())
                    .filter(task -> task.getDelay(TimeUnit.NANOSECONDS) == delay)
                    .forEach(Runnable::run);
        }

        @Override
        public void close() {
            store.available = true;
            runtime.close();
        }
    }

    /** A Store with its own clock that a host can lose and that can be restored from a backup. */
    private static final class ControlledStore implements ZLinkLocationStore {
        private static final ZLinkStoreKey OWNER_COUNTER =
                new ZLinkStoreKey("zlink:v11:owner-counter");
        private static final String EVERY_MESH_NODE = "mesh-node\0";

        final AtomicInteger namespaceScans = new AtomicInteger();
        volatile boolean available = true;
        private final AtomicLong nanos = new AtomicLong();
        private final ZLinkLocationStore inner =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess.create(
                        new ZLinkMonotonicClock(Instant.parse("2026-01-01T00:00:00Z"), nanos::get));

        void advance(Duration elapsed) {
            nanos.addAndGet(elapsed.toNanos());
        }

        void restoreOwnerCounter(long value) {
            var counter =
                    new ZLinkStorePut(
                            OWNER_COUNTER,
                            Long.toString(value).getBytes(StandardCharsets.UTF_8),
                            null);
            assertInstanceOf(
                    ZLinkStoreWriteApplied.class,
                    await(
                            inner.write(
                                    new ZLinkStoreWriteRequest(List.of(), List.of(counter)),
                                    () -> false)));
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            return available ? inner.read(key, cancellation) : unavailable();
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            return available ? inner.write(request, cancellation) : unavailable();
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            if (!available) return unavailable();
            if (!request.prefix().equals(EVERY_MESH_NODE)) return inner.scan(request, cancellation);
            namespaceScans.incrementAndGet();
            // A Store may return fewer rows than asked for.
            return inner.scan(
                    new ZLinkStoreScanRequest(request.prefix(), request.cursor(), 1), cancellation);
        }

        private static <T> CompletionStage<T> unavailable() {
            return CompletableFuture.failedFuture(new IllegalStateException("Store unavailable"));
        }
    }
}
