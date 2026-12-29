package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locations.ZLinkLocationOptions;
import systems.zlink.framework.locations.ZLinkLocationPage;
import systems.zlink.framework.locations.ZLinkLocationRole;
import systems.zlink.framework.locations.ZLinkPageRequest;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendDealerSocket;
import systems.zlink.framework.runtime.internal.locations.ZLinkAutoConnectType;
import systems.zlink.framework.runtime.internal.locations.ZLinkClientServerServerDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimed;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.runtime.locations.ZLinkLiveLocationRows;
import systems.zlink.framework.runtime.locations.ZLinkRegisteredLocationStores;
import systems.zlink.framework.testing.ZLinkLocationStoreTestAdapter;
import systems.zlink.framework.testsupport.ZLinkTestRepeat;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

final class ZLinkClientServerLocationRuntimeAdmitTickTest {
    @Test
    void recoveryGraceUsesStoreScanStartTimeAndOwnerLeaseTtlBoundary() {
        long recoveredAt = 1_000L;
        Duration ttl = Duration.ofNanos(15_000L);

        assertTrue(
                ZLinkClientServerLocationRuntime.deferMissingDescriptors(
                        recoveredAt, recoveredAt, ttl),
                "the recovery scan keeps prior descriptors while applying new rows");
        assertTrue(
                ZLinkClientServerLocationRuntime.deferMissingDescriptors(
                        recoveredAt + ttl.toNanos() - 1, recoveredAt, ttl));
        long scanStartedBeforeTtl = recoveredAt + ttl.toNanos() - 1;
        long scanFinishedAfterTtl = recoveredAt + ttl.toNanos() + 500;
        assertTrue(
                scanFinishedAfterTtl > recoveredAt + ttl.toNanos()
                        && ZLinkClientServerLocationRuntime.deferMissingDescriptors(
                                scanStartedBeforeTtl, recoveredAt, ttl),
                "a scan crossing the TTL boundary is judged by its start time");
        assertFalse(
                ZLinkClientServerLocationRuntime.deferMissingDescriptors(
                        recoveredAt + ttl.toNanos(), recoveredAt, ttl),
                "a scan started at the TTL boundary may remove missing rows");
        assertFalse(
                ZLinkClientServerLocationRuntime.deferMissingDescriptors(
                        recoveredAt + ttl.toNanos() - 1, null, ttl),
                "Store failure clears the recovery grace origin");
        assertTrue(
                ZLinkClientServerLocationRuntime.deferMissingDescriptors(
                        recoveredAt + ttl.toNanos() - 1, recoveredAt, ttl));
        assertFalse(
                ZLinkClientServerLocationRuntime.deferMissingDescriptors(
                        recoveredAt + ttl.toNanos() - 1, recoveredAt - ttl.toNanos(), ttl),
                "each channel's recovery time expires independently");
    }

    @Test
    void recoveryScanKeepsMissingTargetsAndAppliesNewTargetsImmediately() {
        var old = descriptor("tcp://127.0.0.1:7101", "old");
        var sameEndpointRestart = descriptor("tcp://127.0.0.1:7102", "new-generation");
        var oldGeneration = descriptor("TCP://127.0.0.1:07102/", "old-generation");
        var newTarget = descriptor("tcp://127.0.0.1:7103", "new-target");

        assertEquals(
                List.of(sameEndpointRestart, newTarget, old),
                ZLinkClientServerLocationRuntime.descriptorsForScan(
                        List.of(sameEndpointRestart, newTarget), List.of(old, oldGeneration), true),
                "recovery grace retains missing endpoints while new endpoints appear now");
        assertEquals(
                List.of(sameEndpointRestart, newTarget),
                ZLinkClientServerLocationRuntime.descriptorsForScan(
                        List.of(sameEndpointRestart, newTarget),
                        List.of(old, oldGeneration),
                        false),
                "a scan started after the TTL removes old endpoints");
    }

    @ZLinkTestRepeat.RepeatTest(10)
    void storeRecoveryGraceUsesChannelSnapshotAndScanStartTime() throws Exception {
        Duration ttl = Duration.ofSeconds(15);
        AtomicLong clock = new AtomicLong(1_000L);
        TestStore store = new TestStore();
        ZLinkInMemoryLocationStore ownerStore = new ZLinkInMemoryLocationStore();
        var claim =
                ownerStore
                        .claimOwnerLease("owner", Duration.ofMinutes(2))
                        .toCompletableFuture()
                        .get(1, TimeUnit.SECONDS);
        ZLinkLocationOwnerToken owner =
                claim instanceof ZLinkOwnerLeaseClaimed claimed
                        ? claimed.token()
                        : throwUnexpectedLease();
        var previous = descriptor("tcp://127.0.0.1:7101", "previous", owner);
        var newTarget = descriptor("tcp://127.0.0.1:7102", "new", owner);
        store.rows = List.of(previous);

        ZLinkLocationOptions options = new ZLinkLocationOptions();
        options.setOwnerLeaseTtl(ttl);
        options.setPollingInterval(Duration.ofHours(1));
        var sockets = new ZLinkChannelSocketRegistry();
        var client =
                new ZLinkClientServerClientRuntime("orders", testDealer(), null, null, clock::get);
        sockets.registerClientServerClient("orders", client);
        var scheduler = Executors.newSingleThreadScheduledExecutor();
        ExecutorService infrastructure = Executors.newVirtualThreadPerTaskExecutor();
        try (var runtime =
                new ZLinkClientServerLocationRuntime(
                        store,
                        ZLinkLiveLocationRows.create(
                                ZLinkRegisteredLocationStores.fromUnified(ownerStore), options),
                        () -> owner,
                        sockets,
                        scheduler,
                        infrastructure,
                        options.pollingInterval(),
                        ttl,
                        clock::get,
                        16)) {
            var surface =
                    new ZLinkChannelRuntime.AutoConnectSurface(
                            ZLinkAutoConnectType.CLIENT_SERVER,
                            "orders",
                            ZLinkLocationRole.DEALER,
                            RoutingId.from("client"),
                            "",
                            100,
                            null,
                            List.of());
            runtime.start(List.of(surface)).toCompletableFuture().get(1, TimeUnit.SECONDS);
            assertEquals(Set.of(previous.endpoint()), client.connectedEndpointsSnapshot());

            store.failReads = true;
            runtime.tick(List.of(surface), 1L).toCompletableFuture().get(1, TimeUnit.SECONDS);
            store.failReads = false;
            store.rows = List.of(newTarget);
            clock.set(10_000L);
            runtime.tick(List.of(surface), 1L).toCompletableFuture().get(1, TimeUnit.SECONDS);
            assertEquals(
                    Set.of(previous.endpoint(), newTarget.endpoint()),
                    client.connectedEndpointsSnapshot(),
                    "new targets connect while the last valid target remains in recovery grace");

            store.rows = List.of();
            store.failReads = true;
            clock.set(10_000L + Duration.ofSeconds(5).toNanos());
            runtime.tick(List.of(surface), 1L).toCompletableFuture().get(1, TimeUnit.SECONDS);
            store.failReads = false;
            long secondRecoveredAt = 10_000L + Duration.ofSeconds(10).toNanos();
            clock.set(secondRecoveredAt);
            runtime.tick(List.of(surface), 1L).toCompletableFuture().get(1, TimeUnit.SECONDS);
            assertEquals(
                    Set.of(previous.endpoint(), newTarget.endpoint()),
                    client.connectedEndpointsSnapshot(),
                    "a later read failure starts a fresh recovery grace");

            clock.set(10_000L + Duration.ofSeconds(17).toNanos());
            runtime.tick(List.of(surface), 1L).toCompletableFuture().get(1, TimeUnit.SECONDS);
            assertEquals(
                    Set.of(previous.endpoint(), newTarget.endpoint()),
                    client.connectedEndpointsSnapshot(),
                    "a scan after the first deadline still uses the second recovery deadline");

            CompletableFuture<ZLinkLocationPage<ZLinkClientServerServerDescriptor>> blocked =
                    new CompletableFuture<>();
            store.nextRead = blocked;
            clock.set(secondRecoveredAt + ttl.toNanos() - 1L);
            CompletionStage<Void> boundaryScan = runtime.tick(List.of(surface), 1L);
            clock.incrementAndGet();
            blocked.complete(new ZLinkLocationPage<>(List.of(), null));
            boundaryScan.toCompletableFuture().get(1, TimeUnit.SECONDS);
            assertEquals(
                    Set.of(previous.endpoint(), newTarget.endpoint()),
                    client.connectedEndpointsSnapshot(),
                    "the scan start before the second TTL keeps both endpoints after a late response");

            clock.set(secondRecoveredAt + ttl.toNanos());
            runtime.tick(List.of(surface), 1L).toCompletableFuture().get(1, TimeUnit.SECONDS);
            assertTrue(client.connectedEndpointsSnapshot().isEmpty());
        } finally {
            client.close();
            scheduler.shutdownNow();
            infrastructure.shutdownNow();
        }
    }

    private static ZLinkLocationOwnerToken throwUnexpectedLease() {
        throw new AssertionError("owner lease claim failed");
    }

    private static ZLinkClientServerServerDescriptor descriptor(
            String endpoint, String rid, ZLinkLocationOwnerToken owner) {
        return new ZLinkClientServerServerDescriptor(
                "orders",
                RoutingId.from(rid),
                1L,
                1L,
                endpoint,
                100,
                ZLinkFrameworkRuntimeState.SERVING,
                "default",
                owner.ownerId(),
                owner.leaseGeneration(),
                Instant.EPOCH);
    }

    private static ZLinkBackendDealerSocket testDealer() {
        return (ZLinkBackendDealerSocket)
                Proxy.newProxyInstance(
                        ZLinkBackendDealerSocket.class.getClassLoader(),
                        new Class<?>[] {ZLinkBackendDealerSocket.class},
                        (proxy, method, args) -> {
                            if (method.getName().equals("waitForClientServerEvents")) {
                                Thread.sleep(((Duration) args[0]).toMillis());
                                return 0;
                            }
                            if (method.getName().equals("connectionAttemptsSnapshot")) {
                                return List.of();
                            }
                            return null;
                        });
    }

    private static final class TestStore extends ZLinkLocationStoreTestAdapter {
        private volatile List<ZLinkClientServerServerDescriptor> rows = List.of();
        private volatile boolean failReads;
        private volatile CompletableFuture<ZLinkLocationPage<ZLinkClientServerServerDescriptor>>
                nextRead;

        @Override
        public CompletionStage<ZLinkLocationPage<ZLinkClientServerServerDescriptor>>
                listClientServers(String channelName, ZLinkPageRequest page) {
            CompletableFuture<ZLinkLocationPage<ZLinkClientServerServerDescriptor>> pending =
                    nextRead;
            nextRead = null;
            if (pending != null) return pending;
            if (failReads) return CompletableFuture.failedFuture(new IllegalStateException("down"));
            return CompletableFuture.completedFuture(new ZLinkLocationPage<>(rows, null));
        }
    }

    private static ZLinkClientServerServerDescriptor descriptor(String endpoint, String rid) {
        return new ZLinkClientServerServerDescriptor(
                "orders",
                RoutingId.from(rid),
                1L,
                1L,
                endpoint,
                100,
                ZLinkFrameworkRuntimeState.SERVING,
                "default",
                "owner",
                1,
                Instant.EPOCH);
    }

    @Test
    void duplicateAdmitTickReturnsExistingSettlementWithoutSubmittingSecondRun() {
        ZLinkInMemoryLocationStore store = new ZLinkInMemoryLocationStore();
        ZLinkProviderLocationRepository repo = new ZLinkProviderLocationRepository(store);
        ZLinkLocationOptions options = new ZLinkLocationOptions();
        options.setPollingInterval(Duration.ofSeconds(60));
        ZLinkLiveLocationRows liveRows =
                ZLinkLiveLocationRows.create(
                        ZLinkRegisteredLocationStores.fromUnified(repo), options);
        ZLinkChannelSocketRegistry sockets = new ZLinkChannelSocketRegistry();
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        List<Runnable> queued = new CopyOnWriteArrayList<>();

        try (ZLinkClientServerLocationRuntime runtime =
                new ZLinkClientServerLocationRuntime(
                        repo,
                        liveRows,
                        () -> new ZLinkLocationOwnerToken("test-owner", 1L),
                        sockets,
                        scheduler,
                        queued::add,
                        Duration.ofSeconds(60),
                        Duration.ofSeconds(15),
                        System::nanoTime,
                        16)) {
            List<ZLinkChannelRuntime.AutoConnectSurface> surfaces = List.of();
            CompletionStage<Void> first = runtime.start(surfaces);
            assertEquals(1, queued.size(), "initial start must submit exactly one tick");

            CompletionStage<Void> second = runtime.admitTick(surfaces, 1L, true);
            assertSame(
                    first,
                    second,
                    "duplicate admitTick while a tick is in flight must return the same settlement");
            assertEquals(
                    1,
                    queued.size(),
                    "duplicate admitTick while a tick is in flight must not execute a second tick");
        } finally {
            scheduler.shutdownNow();
        }
    }
}
