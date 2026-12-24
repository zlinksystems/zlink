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
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteApplied;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.monitoring.ZLinkMeshNodeSnapshot;
import systems.zlink.framework.monitoring.ZLinkMeshPeerSnapshot;
import systems.zlink.framework.monitoring.ZLinkObservedStatus;
import systems.zlink.framework.monitoring.ZLinkPeerState;
import systems.zlink.framework.monitoring.ZLinkTopologyReason;
import systems.zlink.framework.monitoring.ZLinkTopologyState;
import systems.zlink.framework.runtime.InMemoryRelocationStore;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryProviderLocationStore;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Flow;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;

/** Two real hosts: the state that one host's RouteMesh status reports for the other host. */
final class ZLinkRouteMeshPeerStateHostTest {
    private static final String MESH = "peer-state-host-mesh";
    private static final Duration WAIT = Duration.ofSeconds(15);

    /** The host with the lower RID connects. A lost peer is reported alike on either side. */
    @ParameterizedTest(name = "observer connects={0}")
    @ValueSource(booleans = {true, false})
    void lostPeerIsNotConnectedUntilLocationRemovesIt(boolean observerConnects) throws Exception {
        var store = new ZLinkInMemoryProviderLocationStore();
        var relocationStore = new InMemoryRelocationStore();
        var observerRid = RoutingId.from(observerConnects ? "host-a" : "host-b");
        var lostRid = RoutingId.from(observerConnects ? "host-b" : "host-a");

        try (var observer = start(options(store, relocationStore, observerRid));
                var lost = start(options(store, relocationStore, lostRid))) {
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
        var delegate = new ZLinkInMemoryProviderLocationStore();
        var store = new SuppressDeleteStore(delegate);
        var relocationStore = new InMemoryRelocationStore();
        var observerRid = RoutingId.from("observer-host");
        var relocatingRid = RoutingId.from("relocating-host");

        var observer = start(options(store, relocationStore, observerRid));
        var relocating = start(options(store, relocationStore, relocatingRid));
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

    private static ZLinkMeshNodeSnapshot awaitStatus(
            LinkedBlockingQueue<ZLinkObservedStatus<ZLinkMeshNodeSnapshot>> queue,
            Predicate<ZLinkMeshNodeSnapshot> predicate,
            String description)
            throws InterruptedException {
        long deadline = System.nanoTime() + WAIT.toNanos();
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

    private static DefaultZLinkFrameworkOptions options(
            ZLinkLocationStore store, InMemoryRelocationStore relocationStore, RoutingId rid) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        options.addRelocationStore(relocationStore);
        options.configureLocations().setPollingInterval(Duration.ofMillis(50));
        options.configureLocations().setOwnerLeaseFencingMargin(Duration.ofNanos(1));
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
