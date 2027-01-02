package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locationprovider.ZLinkStoreDelete;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStoreReadMissing;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteApplied;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.monitoring.ZLinkMeshNodeSnapshot;
import systems.zlink.framework.monitoring.ZLinkMeshPeerSnapshot;
import systems.zlink.framework.monitoring.ZLinkObservedStatus;
import systems.zlink.framework.monitoring.ZLinkPeerState;
import systems.zlink.framework.monitoring.ZLinkTopologyReason;
import systems.zlink.framework.monitoring.ZLinkTopologyState;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Flow;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;

/** Two real hosts: the state that one host's RouteMesh status reports for the other host. */
final class ZLinkRouteMeshPeerStateHostTest {
    private static final String MESH = "peer-state-host-mesh";
    private static final Duration WAIT = Duration.ofSeconds(15);

    /** The host with the lower RID connects. A lost peer is reported alike on either side. */
    @ParameterizedTest(name = "observer connects={0}")
    @ValueSource(booleans = {true, false})
    void lostPeerIsNotConnectedUntilLocationRemovesIt(boolean observerConnects) throws Exception {
        var store = new ZLinkInMemoryLocationStore();
        var observerRid = RoutingId.from(observerConnects ? "host-a" : "host-b");
        var lostRid = RoutingId.from(observerConnects ? "host-b" : "host-a");

        try (var observer = start(options(store, observerRid));
                var lost = start(options(store, lostRid))) {
            var observed = observe(observer);
            awaitStatus(
                    observed,
                    status ->
                            status.isReady() && peerState(status, lostRid) == ZLinkPeerState.READY,
                    "initial READY peer");

            // The peer's transport ends without an announcement; its descriptor stays in Location.
            lost.monitoringMeshNode(MESH).close();
            var disconnected =
                    awaitStatus(
                            observed,
                            status -> peerState(status, lostRid) == ZLinkPeerState.NOT_CONNECTED,
                            "NOT_CONNECTED after the connection ended");
            assertEquals(1, disconnected.peers().size());
            assertEquals(
                    Optional.of(ZLinkTopologyReason.NO_READY_PEER),
                    findPeer(disconnected, lostRid).unavailableReason());
            assertEquals(0, disconnected.readyPeerCount());
            assertEquals(ZLinkTopologyState.DEGRADED, disconnected.state());
            assertFalse(disconnected.isReady());
            assertFalse(observer.routeMeshRuntime().isReady(MESH));

            lost.close();
            var removed =
                    awaitStatus(
                            observed,
                            status -> status.peers().isEmpty() && status.isReady(),
                            "READY after Location removed the peer");
            assertEquals(ZLinkTopologyState.READY, removed.state());
        }
    }

    /** The announcement decides the state while the peer is connected and after transport loss. */
    @Test
    void relocatedPeerIsDrainingWhileConnectedAndAfterDisconnectWithoutDegrading()
            throws Exception {
        var delegate = new ZLinkInMemoryLocationStore();
        var store = new SuppressDeleteStore(delegate);
        var observerRid = RoutingId.from("observer-host");
        var relocatingRid = RoutingId.from("relocating-host");

        var observer = start(options(store, observerRid));
        var relocating = start(options(store, relocatingRid));
        try {
            var observed = observe(observer);

            // Wait via status signal until both hosts are connected and peer is READY.
            var initialReady =
                    awaitStatus(
                            observed,
                            status ->
                                    status.state() == ZLinkTopologyState.READY
                                            && status.isReady()
                                            && status.readyPeerCount() == 1
                                            && peerState(status, relocatingRid)
                                                    == ZLinkPeerState.READY,
                            "initial READY peer");
            assertEquals(1, initialReady.readyPeerCount());

            // Relocate the second host (empty host finishes RELOCATED immediately).
            var result =
                    relocating
                            .relocate(
                                    new ZLinkFrameworkRelocationOptions(
                                            ZLinkFrameworkRelocationMode.PLANNED_MAINTENANCE,
                                            null,
                                            WAIT))
                            .toCompletableFuture()
                            .get(WAIT.toSeconds(), TimeUnit.SECONDS);
            assertEquals(
                    ZLinkFrameworkRelocationOutcome.RELOCATED, result.outcome(), result::toString);
            assertEquals(ZLinkFrameworkRuntimeState.RELOCATED, relocating.status().state());

            // While the relocated host is still alive and connected:
            var drainingConnected =
                    awaitStatus(
                            observed,
                            status ->
                                    peerState(status, relocatingRid) == ZLinkPeerState.DRAINING
                                            && status.readyPeerCount() == 0
                                            && status.state() == ZLinkTopologyState.READY
                                            && status.isReady(),
                            "DRAINING while connected");
            var connectedPeer = findPeer(drainingConnected, relocatingRid);
            assertEquals(
                    Optional.of(ZLinkTopologyReason.DRAINING), connectedPeer.unavailableReason());

            // Keep the RELOCATED descriptor in the Location Store while disconnecting transport.
            store.suppressDeletes(true);
            var routeDisconnected = new CountDownLatch(1);
            var observerNode = observer.monitoringMeshNode(MESH);
            try (var ignored =
                    observerNode.onPeerStateChanged(
                            relocatingRid,
                            () -> {
                                if (!observerNode.isPeerTransportConnected(relocatingRid)) {
                                    routeDisconnected.countDown();
                                }
                            },
                            routeDisconnected::countDown)) {
                relocating.monitoringMeshNode(MESH).close();
                assertTrue(
                        routeDisconnected.await(WAIT.toSeconds(), TimeUnit.SECONDS),
                        "observer did not observe transport disconnect");
            }

            // The announcement decides the state whether or not the peer is connected.
            var afterDisconnect = observer.routeMeshRuntime().snapshot(MESH);
            var disconnectedPeer = findPeer(afterDisconnect, relocatingRid);
            assertEquals(ZLinkPeerState.DRAINING, disconnectedPeer.state());
            assertEquals(
                    Optional.of(ZLinkTopologyReason.DRAINING),
                    disconnectedPeer.unavailableReason());
            assertEquals(0, afterDisconnect.readyPeerCount());
            assertEquals(ZLinkTopologyState.READY, afterDisconnect.state());
            assertTrue(afterDisconnect.isReady());
        } finally {
            store.suppressDeletes(false);
            relocating.close();
            observer.close();
        }
    }

    private static LinkedBlockingQueue<ZLinkObservedStatus<ZLinkMeshNodeSnapshot>> observe(
            ZLinkFrameworkRuntime observer) throws InterruptedException {
        var observed = new LinkedBlockingQueue<ZLinkObservedStatus<ZLinkMeshNodeSnapshot>>();
        var subscriptionReady = new CountDownLatch(1);
        observer.routeMeshRuntime()
                .observe(MESH, 64)
                .subscribe(
                        new Flow.Subscriber<ZLinkObservedStatus<ZLinkMeshNodeSnapshot>>() {
                            @Override
                            public void onSubscribe(Flow.Subscription subscription) {
                                subscription.request(Long.MAX_VALUE);
                                subscriptionReady.countDown();
                            }

                            @Override
                            public void onNext(ZLinkObservedStatus<ZLinkMeshNodeSnapshot> item) {
                                observed.add(item);
                            }

                            @Override
                            public void onError(Throwable throwable) {}

                            @Override
                            public void onComplete() {}
                        });
        assertTrue(subscriptionReady.await(WAIT.toSeconds(), TimeUnit.SECONDS));
        return observed;
    }

    @Test
    void expiredAdmittedPeerLeavesListImmediatelyOnDisconnectWithoutWaitingForNextStoreRead()
            throws Exception {
        var clock = new MutableClock(Instant.parse("2026-01-01T00:00:00Z"));
        var rawStore =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess.create(
                        clock);
        var observerStore = new ControllableStore(rawStore);
        var peerStore = new ControllableStore(rawStore);
        var observerRid = RoutingId.from("obs-admitted-exp");
        var peerRid = RoutingId.from("peer-admitted-exp");

        var observerOpts = options(observerStore, observerRid);
        configureShortLease(observerOpts);
        var peerOpts = options(peerStore, peerRid);
        configureShortLease(peerOpts);

        try (var observer = start(observerOpts);
                var peer = start(peerOpts)) {
            try {
                var observed = observe(observer);
                awaitStatus(
                        observed,
                        status ->
                                status.isReady()
                                        && peerState(status, peerRid) == ZLinkPeerState.READY,
                        "initial READY peer");

                // Expire only the peer's lease while keeping its descriptor row and admitted TCP
                // link. Keep the observer's lease alive and wait until the observer has read the
                // missing peer owner lease and completed that reconciliation turn before failing
                // reads.
                peerStore.suppressWrites(true);
                observerStore.resetMissingRead();
                clock.advance(Duration.ofSeconds(15));
                ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(observer)
                        .toCompletableFuture()
                        .join();
                observerStore.awaitMissingRead(WAIT);
                observerStore.awaitMeshScans(1, WAIT);

                // While admitted, the peer remains in the list even though its descriptor expired.
                var stillAdmitted = observer.routeMeshRuntime().snapshot(MESH);
                assertEquals(ZLinkPeerState.READY, peerState(stillAdmitted, peerRid));

                // Stop further Store reads; ending the admitted connection must remove the peer
                // now.
                observerStore.failReads(true);
                peer.monitoringMeshNode(MESH).close();
                var removed =
                        awaitStatus(
                                observed,
                                status -> status.peers().isEmpty(),
                                "expired admitted peer removed immediately on disconnect");
                assertEquals(0, removed.readyPeerCount());
            } finally {
                peerStore.suppressWrites(false);
                observerStore.failReads(false);
            }
        }
    }

    @Test
    void expiredUnadmittedPeerPreservedDuringStoreFailureAndRemovedImmediatelyOnRecovery()
            throws Exception {
        var clock = new MutableClock(Instant.parse("2026-01-01T00:00:00Z"));
        var store =
                new ControllableStore(
                        systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess
                                .create(clock));
        var observerRid = RoutingId.from("obs-recovery-exp");
        var deadRid = RoutingId.from("peer-recovery-exp");

        var observerOpts = options(store, observerRid);
        configureShortLease(observerOpts);
        var deadOpts = options(store, deadRid);
        configureShortLease(deadOpts);

        try (var observer = start(observerOpts);
                var dead = start(deadOpts)) {
            var observed = observe(observer);
            awaitStatus(
                    observed,
                    status ->
                            status.isReady() && peerState(status, deadRid) == ZLinkPeerState.READY,
                    "initial READY peer");

            // Drop the peer's transport while failing Store reads; local clock must not remove it.
            store.failReads(true);
            dead.monitoringMeshNode(MESH).close();
            var degraded =
                    awaitStatus(
                            observed,
                            status ->
                                    peerState(status, deadRid) == ZLinkPeerState.NOT_CONNECTED
                                            && status.state() == ZLinkTopologyState.DEGRADED,
                            "NOT_CONNECTED and DEGRADED while Store fails");
            assertEquals(1, degraded.peers().size());

            // Advance past lease TTL while Store reads are still failing.
            clock.advance(Duration.ofSeconds(15));
            Thread.sleep(150);
            assertEquals(
                    ZLinkPeerState.NOT_CONNECTED,
                    peerState(observer.routeMeshRuntime().snapshot(MESH), deadRid),
                    "Store failure must preserve last successful read judgment");

            // Recover Store: first successful read removes the expired unadmitted peer immediately
            // (without waiting for the 10s §10 reconnect grace), even though its row stays in
            // Store.
            store.failReads(false);
            ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(observer)
                    .toCompletableFuture()
                    .join();
            var recovered =
                    awaitStatus(
                            observed,
                            status -> status.peers().isEmpty() && status.isReady(),
                            "READY immediately on first successful Store read after recovery",
                            Duration.ofSeconds(3));
            assertEquals(ZLinkTopologyState.READY, recovered.state());
        } finally {
            store.failReads(false);
        }
    }

    @Test
    void expiredNotRequiredPeerStaysWhileLiveAndLeavesOnExpiry() throws Exception {
        var clock = new MutableClock(Instant.parse("2026-01-01T00:00:00Z"));
        var rawStore =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess.create(
                        clock);
        var observerStore = new ControllableStore(rawStore);
        var peerStore = new ControllableStore(rawStore);
        var observerRid = RoutingId.from("obs-not-req-exp");
        var peerRid = RoutingId.from("peer-not-req-exp");

        var observerOpts = new DefaultZLinkFrameworkOptions();
        observerOpts.addLocationStore(observerStore);
        observerOpts.configureLocations().setPollingInterval(Duration.ofMillis(50));
        configureShortLease(observerOpts);
        observerOpts
                .addRouteMesh(MESH)
                .listen("tcp://127.0.0.1:0")
                .setRoutingId(observerRid)
                .objects()
                .client();

        var peerOpts = new DefaultZLinkFrameworkOptions();
        peerOpts.addLocationStore(peerStore);
        peerOpts.configureLocations().setPollingInterval(Duration.ofMillis(50));
        configureShortLease(peerOpts);
        peerOpts.addRouteMesh(MESH)
                .listen("tcp://127.0.0.1:0")
                .setRoutingId(peerRid)
                .objects()
                .client();

        try (var observer = start(observerOpts);
                var peer = start(peerOpts)) {
            try {
                var observed = observe(observer);
                awaitStatus(
                        observed,
                        status ->
                                status.isReady()
                                        && peerState(status, peerRid)
                                                == ZLinkPeerState.NOT_REQUIRED,
                        "NOT_REQUIRED peer while descriptor is live");

                // Expire only the peer's lease while keeping its descriptor row in Store.
                peerStore.suppressWrites(true);
                clock.advance(Duration.ofSeconds(15));
                ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(observer)
                        .toCompletableFuture()
                        .join();

                var removed =
                        awaitStatus(
                                observed,
                                status -> status.peers().isEmpty() && status.isReady(),
                                "expired NOT_REQUIRED peer leaves list on expiry",
                                Duration.ofSeconds(3));
                assertEquals(ZLinkTopologyState.READY, removed.state());
            } finally {
                peerStore.suppressWrites(false);
            }
        }
    }

    private static ZLinkMeshNodeSnapshot awaitStatus(
            LinkedBlockingQueue<ZLinkObservedStatus<ZLinkMeshNodeSnapshot>> queue,
            Predicate<ZLinkMeshNodeSnapshot> predicate,
            String description)
            throws InterruptedException {
        return awaitStatus(queue, predicate, description, WAIT);
    }

    private static ZLinkMeshNodeSnapshot awaitStatus(
            LinkedBlockingQueue<ZLinkObservedStatus<ZLinkMeshNodeSnapshot>> queue,
            Predicate<ZLinkMeshNodeSnapshot> predicate,
            String description,
            Duration timeout)
            throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        ZLinkMeshNodeSnapshot last = null;
        while (true) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                fail("Timed out waiting for " + description + "; last=" + last);
            }
            var next = queue.poll(remaining, TimeUnit.NANOSECONDS);
            if (next == null) {
                fail("Timed out waiting for " + description + "; last=" + last);
            }
            last = next.status();
            if (predicate.test(last)) {
                return last;
            }
        }
    }

    private static ZLinkMeshPeerSnapshot findPeer(ZLinkMeshNodeSnapshot snapshot, RoutingId rid) {
        return snapshot.peers().stream()
                .filter(peer -> peer.nodeRid().equals(rid))
                .findFirst()
                .orElseThrow(
                        () -> new AssertionError("Peer not found: " + rid + " in " + snapshot));
    }

    private static ZLinkPeerState peerState(ZLinkMeshNodeSnapshot snapshot, RoutingId rid) {
        return snapshot.peers().stream()
                .filter(peer -> peer.nodeRid().equals(rid))
                .map(ZLinkMeshPeerSnapshot::state)
                .findFirst()
                .orElse(null);
    }

    private static void configureShortLease(DefaultZLinkFrameworkOptions options) {
        var locations = options.configureLocations();
        locations.setOwnerLeaseTtl(Duration.ofSeconds(10));
        locations.setOwnerLeaseRenewInterval(Duration.ofSeconds(2));
        locations.setOwnerLeaseRenewTimeout(Duration.ofSeconds(2));
        locations.setOwnerLeaseFencingMargin(Duration.ofSeconds(2));
    }

    private static DefaultZLinkFrameworkOptions options(ZLinkLocationStore store, RoutingId rid) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        options.configureLocations().setPollingInterval(Duration.ofMillis(50));
        options.addRouteMesh(MESH).listen("tcp://127.0.0.1:0").setRoutingId(rid);
        return options;
    }

    private static ZLinkFrameworkRuntime start(DefaultZLinkFrameworkOptions options) {
        var runtime =
                ZLinkFrameworkRuntimeTestAccess.start(
                        options, new ZLinkJavaBackendAdapterFactory());
        ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime).toCompletableFuture().join();
        ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime).toCompletableFuture().join();
        return runtime;
    }

    private static final class MutableClock extends Clock {
        private final AtomicReference<Instant> current;

        MutableClock(Instant initial) {
            this.current = new AtomicReference<>(initial);
        }

        void advance(Duration delta) {
            current.updateAndGet(now -> now.plus(delta));
        }

        @Override
        public java.time.ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(java.time.ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return current.get();
        }
    }

    private static final class ControllableStore implements ZLinkLocationStore {
        private final ZLinkLocationStore delegate;
        private final AtomicBoolean failReads = new AtomicBoolean();
        private final AtomicBoolean suppressWrites = new AtomicBoolean();
        private final AtomicInteger meshScanCount = new AtomicInteger();
        private final AtomicInteger missingReadCount = new AtomicInteger();

        ControllableStore(ZLinkLocationStore delegate) {
            this.delegate = delegate;
        }

        void failReads(boolean value) {
            failReads.set(value);
        }

        void suppressWrites(boolean value) {
            suppressWrites.set(value);
        }

        void resetMissingRead() {
            missingReadCount.set(0);
        }

        void awaitMissingRead(Duration timeout) throws InterruptedException {
            long deadline = System.nanoTime() + timeout.toNanos();
            while (missingReadCount.get() == 0) {
                if (System.nanoTime() >= deadline) {
                    fail("Timed out waiting for expired owner lease read");
                }
                Thread.sleep(20);
            }
        }

        void awaitMeshScans(int count, Duration timeout) throws InterruptedException {
            int start = meshScanCount.get();
            long deadline = System.nanoTime() + timeout.toNanos();
            while (meshScanCount.get() < start + count) {
                if (System.nanoTime() >= deadline) {
                    fail("Timed out waiting for Location Store scan");
                }
                Thread.sleep(20);
            }
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            if (failReads.get()) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException("Store unavailable"));
            }
            return delegate.read(key, cancellation)
                    .whenComplete(
                            (result, error) -> {
                                if (error == null && result instanceof ZLinkStoreReadMissing) {
                                    missingReadCount.incrementAndGet();
                                }
                            });
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            if (suppressWrites.get()) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException("Store write suppressed"));
            }
            return delegate.write(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            if (failReads.get()) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException("Store unavailable"));
            }
            return delegate.scan(request, cancellation)
                    .whenComplete(
                            (result, error) -> {
                                if (error == null && request.prefix().contains("mesh")) {
                                    meshScanCount.incrementAndGet();
                                }
                            });
        }
    }

    private static final class SuppressDeleteStore implements ZLinkLocationStore {
        private final ZLinkLocationStore delegate;
        private final AtomicBoolean suppressDeletes = new AtomicBoolean();

        SuppressDeleteStore(ZLinkLocationStore delegate) {
            this.delegate = delegate;
        }

        void suppressDeletes(boolean value) {
            suppressDeletes.set(value);
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            return delegate.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            if (suppressDeletes.get()
                    && request.mutations().stream()
                            .anyMatch(mutation -> mutation instanceof ZLinkStoreDelete)) {
                return CompletableFuture.completedFuture(
                        new ZLinkStoreWriteApplied(Map.of(), Instant.now()));
            }
            return delegate.write(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return delegate.scan(request, cancellation);
        }
    }
}
