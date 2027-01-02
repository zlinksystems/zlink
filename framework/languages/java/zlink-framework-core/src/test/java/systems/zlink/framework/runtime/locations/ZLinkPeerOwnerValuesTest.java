/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locations.ZLinkActivationConcurrency;
import systems.zlink.framework.locations.ZLinkCapacityUsage;
import systems.zlink.framework.locations.ZLinkLocationOptions;
import systems.zlink.framework.locations.ZLinkLocationPage;
import systems.zlink.framework.locations.ZLinkLocationRole;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.locations.ZLinkPlacementCapacity;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode.PeerAuthorityFence;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityStored;
import systems.zlink.framework.runtime.internal.locations.ZLinkAutoConnectType;
import systems.zlink.framework.runtime.internal.locations.ZLinkElapsedTime;
import systems.zlink.framework.runtime.internal.locations.ZLinkExecutionRight;
import systems.zlink.framework.runtime.internal.locations.ZLinkExecutionRight.PeerConnection;
import systems.zlink.framework.runtime.internal.locations.ZLinkExecutionRight.StoreNews;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationStoreFailure;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementAllocation;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementAllocationState;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementCapacityBundle;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreId;
import systems.zlink.framework.spots.ZLinkSpotKind;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

/** Verifies §4.1 remembered peer owner values and §7.3 route cache retention rules. */
final class ZLinkPeerOwnerValuesTest {
    private static final String MESH = "mesh";
    private static final Instant T0 = Instant.parse("2026-12-26T00:00:00Z");
    private static final ZLinkStoreId STORE_A = new ZLinkStoreId(1L, 1L);
    private static final ZLinkStoreId STORE_B = new ZLinkStoreId(2L, 2L);

    @Test
    void rememberedValueRemainsUsableWithoutFurtherReads() throws Exception {
        RoutingId peer = RoutingId.from("peer-a");
        var desc = descriptor(peer, 1, "owner-a", 3);
        var store = new FakeStore(List.of(desc), "owner-a", 3, T0, T0.plusSeconds(10));
        var clock = new AtomicLong(1);
        var resolver = new ZLinkMeshPeerAuthorityResolver(store.repo);

        var first = resolver.resolve(MESH, peer, 1).toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertEquals(Optional.of(new PeerAuthorityFence(peer, 1, "owner-a", 3)), first);

        store.resetCounts();
        store.fail.set(true);
        clock.addAndGet(Duration.ofSeconds(60).toNanos());

        var second = resolver.resolve(MESH, peer, 1).toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertEquals(first, second);
        assertEquals(0, store.descriptorReads.get());
        assertEquals(0, store.leaseReads.get());
    }

    @Test
    void pollingRefreshExtendsRememberedExpiresAtForSilentPeer() throws Exception {
        RoutingId peer = RoutingId.from("peer-silent");
        var desc = descriptor(peer, 1, "owner-silent", 2);
        var store = new FakeStore(List.of(desc), "owner-silent", 2, T0, T0.plusSeconds(10));
        var right = executionRight();
        right.storeIdentified(STORE_A);
        var resolver = new ZLinkMeshPeerAuthorityResolver(store.repo, right::hasStoreTimeReached);

        resolver.prefetch(MESH, peer, 1);
        assertEquals(1, store.descriptorReads.get());
        assertEquals(1, store.leaseReads.get());

        // Peer renews the same token to a later ExpiresAt; receiver polls before sending messages.
        store.expiresAt.set(T0.plusSeconds(40));
        store.resetCounts();
        var leaseResult =
                store.repo
                        .readOwnerLease("owner-silent", () -> false)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
        long epoch = resolver.storeEpoch();
        resolver.observeDescriptors(
                MESH, ZLinkOwnerLeaseReadOrder.begin(epoch), List.of(desc), (rid, gen) -> false);
        resolver.onOwnerLeaseRead(
                "owner-silent", ZLinkOwnerLeaseReadOrder.begin(epoch), leaseResult);
        assertEquals(1, store.leaseReads.get());

        // Confirmed Store time advances between the old and new ExpiresAt, then reads fail.
        right.storeAnswered(new StoreNews(STORE_A, T0.plusSeconds(20)));
        store.fail.set(true);
        store.resetCounts();

        var resolved =
                resolver.resolve(MESH, peer, 1).toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertEquals(Optional.of(new PeerAuthorityFence(peer, 1, "owner-silent", 2)), resolved);
        assertEquals(0, store.descriptorReads.get());
        assertEquals(0, store.leaseReads.get());
    }

    @Test
    void storeNewsUsesStoreIdAndDirectAnswersToDropExpiredValue() throws Exception {
        RoutingId peer = RoutingId.from("peer-news");
        var desc = descriptor(peer, 1, "owner-news", 4);
        var store = new FakeStore(List.of(desc), "owner-news", 4, T0, T0.plusSeconds(10));
        var right = executionRight();
        right.storeIdentified(STORE_A);
        var resolver = new ZLinkMeshPeerAuthorityResolver(store.repo, right::hasStoreTimeReached);

        assertTrue(
                resolver.resolve(MESH, peer, 1)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS)
                        .isPresent());
        store.resetCounts();

        // News from another Store ID does not drop the remembered value.
        right.probeAcknowledged(
                new PeerConnection(peer, "c1"),
                ZLinkExecutionRight.NO_CONFIRMATION,
                new StoreNews(STORE_B, T0.plusSeconds(30)));
        assertTrue(
                resolver.resolve(MESH, peer, 1)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS)
                        .isPresent());
        assertEquals(0, store.leaseReads.get());

        // News from the same Store ID reaching ExpiresAt drops the value and re-reads lease only.
        right.probeAcknowledged(
                new PeerConnection(peer, "c1"),
                ZLinkExecutionRight.NO_CONFIRMATION,
                new StoreNews(STORE_A, T0.plusSeconds(10)));
        store.storeNow.set(T0.plusSeconds(10));
        assertTrue(
                resolver.resolve(MESH, peer, 1)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS)
                        .isEmpty());
        assertEquals(0, store.descriptorReads.get());
        assertEquals(1, store.leaseReads.get());

        // A renewed lease restores acceptance on the next validation.
        store.expiresAt.set(T0.plusSeconds(30));
        assertTrue(
                resolver.resolve(MESH, peer, 1)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS)
                        .isPresent());

        // Direct Store answer reaching the renewed ExpiresAt also drops the value.
        right.storeAnswered(new StoreNews(STORE_A, T0.plusSeconds(30)));
        store.storeNow.set(T0.plusSeconds(30));
        store.resetCounts();
        assertTrue(
                resolver.resolve(MESH, peer, 1)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS)
                        .isEmpty());
        assertEquals(0, store.descriptorReads.get());
        assertEquals(1, store.leaseReads.get());
    }

    @Test
    void unverifiedPeerSharesOneReadAndDoesNotBlockOtherPeer() throws Exception {
        RoutingId peerA = RoutingId.from("peer-a");
        RoutingId peerB = RoutingId.from("peer-b");
        var descA = descriptor(peerA, 1, "owner-a", 1);
        var descB = descriptor(peerB, 1, "owner-b", 1);
        var holdA = new CompletableFuture<Void>();
        var store =
                new FakeStore(
                        List.of(descA, descB),
                        Map.of(
                                "owner-a", new ZLinkLocationOwnerToken("owner-a", 1),
                                "owner-b", new ZLinkLocationOwnerToken("owner-b", 1)),
                        T0,
                        T0.plusSeconds(10));
        store.leaseGate =
                ownerId ->
                        "owner-a".equals(ownerId) ? holdA : CompletableFuture.completedFuture(null);
        var resolver = new ZLinkMeshPeerAuthorityResolver(store.repo);

        var reqA1 = resolver.resolve(MESH, peerA, 1).toCompletableFuture();
        var reqA2 = resolver.resolve(MESH, peerA, 1).toCompletableFuture();
        var reqB = resolver.resolve(MESH, peerB, 1).toCompletableFuture();

        assertEquals(
                Optional.of(new PeerAuthorityFence(peerB, 1, "owner-b", 1)),
                reqB.get(5, TimeUnit.SECONDS));
        assertFalse(reqA1.isDone());
        assertFalse(reqA2.isDone());
        assertEquals(1, store.leaseReadsFor("owner-a"));

        holdA.complete(null);
        assertEquals(
                Optional.of(new PeerAuthorityFence(peerA, 1, "owner-a", 1)),
                reqA1.get(5, TimeUnit.SECONDS));
        assertEquals(reqA1.get(), reqA2.get());
        assertEquals(1, store.leaseReadsFor("owner-a"));

        // Unverified peer fails when Store read fails.
        RoutingId peerC = RoutingId.from("peer-c");
        store.fail.set(true);
        assertThrows(
                ExecutionException.class,
                () ->
                        resolver.resolve(MESH, peerC, 1)
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS));
    }

    @Test
    void leaseTokenMismatchRereadsDescriptorOnce() throws Exception {
        RoutingId peer = RoutingId.from("peer-reread");
        var oldDesc = descriptor(peer, 1, "owner-reread", 1);
        var newDesc = descriptor(peer, 1, "owner-reread", 2);
        // Seed the peer with token 1, then expire it and rotate the Store to token 2.
        var confirmedStoreTime = new AtomicReference<>(T0);
        var store = new FakeStore(List.of(oldDesc), "owner-reread", 1, T0, T0.plusSeconds(10));
        var resolver =
                new ZLinkMeshPeerAuthorityResolver(
                        store.repo, expiresAt -> !confirmedStoreTime.get().isBefore(expiresAt));
        assertEquals(
                Optional.of(new PeerAuthorityFence(peer, 1, "owner-reread", 1)),
                resolver.resolve(MESH, peer, 1).toCompletableFuture().get(5, TimeUnit.SECONDS));

        confirmedStoreTime.set(T0.plusSeconds(10));
        store.tokens.put("owner-reread", new ZLinkLocationOwnerToken("owner-reread", 2));
        store.descriptors.clear();
        store.descriptors.add(newDesc);
        store.expiresAt.set(T0.plusSeconds(30));
        store.resetCounts();

        var resolved =
                resolver.resolve(MESH, peer, 1).toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertEquals(Optional.of(new PeerAuthorityFence(peer, 1, "owner-reread", 2)), resolved);
        assertEquals(1, store.descriptorReads.get());
    }

    @Test
    void newTokenDescriptorStopsPreviousValueAndLifecycleIsScoped() throws Exception {
        RoutingId peer = RoutingId.from("peer-token");
        var descV1 = descriptor(peer, 1, "owner-token", 1);
        var descV2 = descriptor(peer, 1, "owner-token", 2);
        var descGen2 = descriptor(peer, 2, "owner-gen2", 5);
        var holdV2 = new CompletableFuture<Void>();
        var store =
                new FakeStore(
                        List.of(descV1, descGen2),
                        Map.of(
                                "owner-token", new ZLinkLocationOwnerToken("owner-token", 2),
                                "owner-gen2", new ZLinkLocationOwnerToken("owner-gen2", 5)),
                        T0,
                        T0.plusSeconds(10));
        store.leaseGate =
                ownerId ->
                        "owner-token".equals(ownerId)
                                ? holdV2
                                : CompletableFuture.completedFuture(null);
        var resolver = new ZLinkMeshPeerAuthorityResolver(store.repo);

        // Seed lifecycle 1 with token 1.
        store.tokens.put("owner-token", new ZLinkLocationOwnerToken("owner-token", 1));
        holdV2.complete(null);
        assertEquals(
                Optional.of(new PeerAuthorityFence(peer, 1, "owner-token", 1)),
                resolver.resolve(MESH, peer, 1).toCompletableFuture().get(5, TimeUnit.SECONDS));

        // Same RID with different lifecycle must not reuse lifecycle 1's value.
        var gen2 = resolver.resolve(MESH, peer, 2).toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertEquals(Optional.of(new PeerAuthorityFence(peer, 2, "owner-gen2", 5)), gen2);

        // New token descriptor arrives while its lease read is pending: old value is not returned.
        var slowV2 = new CompletableFuture<Void>();
        store.leaseGate =
                ownerId ->
                        "owner-token".equals(ownerId)
                                ? slowV2
                                : CompletableFuture.completedFuture(null);
        store.tokens.put("owner-token", new ZLinkLocationOwnerToken("owner-token", 2));
        resolver.observeDescriptors(
                MESH,
                ZLinkOwnerLeaseReadOrder.begin(resolver.storeEpoch()),
                List.of(descV2),
                (rid, gen) -> false);

        var waiting = resolver.resolve(MESH, peer, 1).toCompletableFuture();
        assertFalse(waiting.isDone());
        slowV2.complete(null);
        assertEquals(
                Optional.of(new PeerAuthorityFence(peer, 1, "owner-token", 2)),
                waiting.get(5, TimeUnit.SECONDS));
    }

    @Test
    void storeReplacementClearsRememberedValues() throws Exception {
        RoutingId peer = RoutingId.from("peer-replace");
        var desc = descriptor(peer, 1, "owner-replace", 1);
        var store = new FakeStore(List.of(desc), "owner-replace", 1, T0, T0.plusSeconds(10));
        var resolver = new ZLinkMeshPeerAuthorityResolver(store.repo);

        assertTrue(
                resolver.resolve(MESH, peer, 1)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS)
                        .isPresent());
        resolver.storeReplaced();
        store.fail.set(true);
        assertThrows(
                ExecutionException.class,
                () ->
                        resolver.resolve(MESH, peer, 1)
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS));
    }

    @Test
    void localNodeUsesHeldLeaseWithoutStoreReads() throws Exception {
        var backing = new ZLinkInMemoryLocationRepository();
        var executor = Executors.newSingleThreadScheduledExecutor();
        try (var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(
                                new ZLinkProviderLocationRepository(backing)),
                        "local-owner",
                        Duration.ofSeconds(30),
                        Duration.ofSeconds(5),
                        Duration.ofSeconds(3),
                        new AtomicLong()::get,
                        executor)) {
            RoutingId localRid = RoutingId.from("local-node");
            runtime.start(localRid).toCompletableFuture().get(5, TimeUnit.SECONDS);
            var store = new FakeStore(List.of(), "local-owner", 1, T0, T0.plusSeconds(30));
            store.fail.set(true);
            var resolver = new ZLinkMeshPeerAuthorityResolver(store.repo, runtime);
            assertTrue(resolver.managesLocalOwner());
            var self = resolver.resolveSelf(localRid, 9);
            assertTrue(self.isPresent());
            assertEquals("local-owner", self.orElseThrow().ownerId());
            assertEquals(
                    runtime.currentOwnerToken().leaseGeneration(),
                    self.orElseThrow().ownerLeaseGeneration());
            assertEquals(0, store.descriptorReads.get());
            assertEquals(0, store.leaseReads.get());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void routeCacheRetainsExpiredEntryOnStoreFailureAndDropsOnStoreExpiry() throws Exception {
        var actorId = "actor-cache";
        var owner = new ZLinkLocationOwnerToken("owner-cache", 1);
        var clock = new AtomicLong(1);
        var confirmedStoreTime = new AtomicReference<>(T0);
        var authorityReads = new AtomicInteger();
        var failAuthority = new AtomicBoolean();
        var snapshot = actorSnapshot(actorId, owner, "v1");
        ZLinkLocationRepository repo =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, args) ->
                                        switch (method.getName()) {
                                            case "read" -> {
                                                authorityReads.incrementAndGet();
                                                yield failAuthority.get()
                                                        ? CompletableFuture.failedFuture(
                                                                new StoreOutage())
                                                        : CompletableFuture.completedFuture(
                                                                snapshot);
                                            }
                                            case "readOwnerLease" ->
                                                    CompletableFuture.completedFuture(
                                                            new ZLinkOwnerLeaseFound(
                                                                    owner, T0.plusSeconds(20), T0));
                                            default ->
                                                    throw new UnsupportedOperationException(
                                                            method.getName());
                                        });
        var options = new ZLinkLocationOptions();
        options.setRouteCacheMaxAge(Duration.ofMillis(40));
        options.setPollingInterval(Duration.ofSeconds(30));
        var resolvers =
                new ZLinkStoreLocationResolvers(
                        ZLinkRegisteredLocationStores.fromUnified(repo), options);
        resolvers.configureRouteCache(
                Duration.ofSeconds(5),
                expiresAt -> !confirmedStoreTime.get().isBefore(expiresAt),
                clock::get);

        assertNotNull(
                resolvers.resolveActor(actorId).toCompletableFuture().get(5, TimeUnit.SECONDS));
        assertEquals(1, authorityReads.get());

        // Past RouteCacheMaxAge with Store failing: one read fails, entry retained.
        failAuthority.set(true);
        clock.addAndGet(Duration.ofMillis(100).toNanos());
        assertNotNull(
                resolvers.resolveActor(actorId).toCompletableFuture().get(5, TimeUnit.SECONDS));
        assertEquals(2, authorityReads.get());

        // Before renew interval passes, no extra Store read.
        clock.addAndGet(Duration.ofSeconds(2).toNanos());
        assertNotNull(
                resolvers.resolveActor(actorId).toCompletableFuture().get(5, TimeUnit.SECONDS));
        assertEquals(2, authorityReads.get());

        // After renew interval passes, exactly one retry runs and failure still retains the route.
        clock.addAndGet(Duration.ofSeconds(4).toNanos());
        assertNotNull(
                resolvers.resolveActor(actorId).toCompletableFuture().get(5, TimeUnit.SECONDS));
        assertEquals(3, authorityReads.get());

        // Confirmed Store time reaches ExpiresAt -> entry removed and call fails.
        confirmedStoreTime.set(T0.plusSeconds(20));
        assertThrows(
                ExecutionException.class,
                () ->
                        resolvers
                                .resolveActor(actorId)
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS));

        // RouteCacheMaxAge = 0 disables caching and outage fallback.
        var noCacheOptions = new ZLinkLocationOptions();
        noCacheOptions.setRouteCacheMaxAge(Duration.ZERO);
        var noCache =
                new ZLinkStoreLocationResolvers(
                        ZLinkRegisteredLocationStores.fromUnified(repo), noCacheOptions);
        noCache.configureRouteCache(Duration.ofSeconds(5), expiresAt -> false, clock::get);
        failAuthority.set(false);
        assertNotNull(noCache.resolveActor(actorId).toCompletableFuture().get(5, TimeUnit.SECONDS));
        failAuthority.set(true);
        assertThrows(
                ExecutionException.class,
                () -> noCache.resolveActor(actorId).toCompletableFuture().get(5, TimeUnit.SECONDS));
    }

    @Test
    void newTokenDescriptorSupersedesInFlightValidationAndWaiterReceivesNewToken()
            throws Exception {
        RoutingId peer = RoutingId.from("peer-inflight-token");
        var descV1 = descriptor(peer, 1, "owner-t1", 1);
        var descV2 = descriptor(peer, 1, "owner-t2", 2);
        var holdV1 = new CompletableFuture<Void>();
        var holdV2 = new CompletableFuture<Void>();
        var store =
                new FakeStore(
                        List.of(descV1),
                        Map.of(
                                "owner-t1", new ZLinkLocationOwnerToken("owner-t1", 1),
                                "owner-t2", new ZLinkLocationOwnerToken("owner-t2", 2)),
                        T0,
                        T0.plusSeconds(10));
        store.leaseGate =
                ownerId ->
                        switch (ownerId) {
                            case "owner-t1" -> holdV1;
                            case "owner-t2" -> holdV2;
                            default -> CompletableFuture.completedFuture(null);
                        };
        var resolver = new ZLinkMeshPeerAuthorityResolver(store.repo);

        // Start validation while verified == null; lease read for token 1 is still in flight.
        var waiter = resolver.resolve(MESH, peer, 1).toCompletableFuture();
        assertEquals(1, store.leaseReadsFor("owner-t1"));

        // A descriptor with token 2 arrives before token 1's lease read finishes.
        resolver.observeDescriptors(
                MESH,
                ZLinkOwnerLeaseReadOrder.begin(resolver.storeEpoch()),
                List.of(descV2),
                (rid, gen) -> false);

        // Old token 1 finishes successfully: must NOT satisfy waiter or be stored.
        // The request's own validation detects the descriptor token change and re-reads token 2.
        holdV1.complete(null);
        assertFalse(waiter.isDone(), "stale token validation must not complete waiter");

        // New token 2 finishes: original waiter receives token 2 (never Optional.empty()).
        holdV2.complete(null);
        assertEquals(
                Optional.of(new PeerAuthorityFence(peer, 1, "owner-t2", 2)),
                waiter.get(5, TimeUnit.SECONDS));
    }

    @Test
    void observeDescriptorsPrunesStaleEntriesIncludingEmptyListButKeepsLiveValues()
            throws Exception {
        RoutingId livePeer = RoutingId.from("peer-live");
        RoutingId unverifiedPeer = RoutingId.from("peer-unverified");
        RoutingId expiredPeer = RoutingId.from("peer-expired");
        var liveDesc = descriptor(livePeer, 1, "owner-live", 1);
        var unverifiedDesc = descriptor(unverifiedPeer, 1, "owner-unverified", 1);
        var expiredDesc = descriptor(expiredPeer, 1, "owner-expired", 1);
        var confirmedStoreTime = new AtomicReference<>(T0);
        var store =
                new FakeStore(
                        List.of(liveDesc, unverifiedDesc, expiredDesc),
                        Map.of(
                                "owner-live", new ZLinkLocationOwnerToken("owner-live", 1),
                                "owner-unverified",
                                        new ZLinkLocationOwnerToken("owner-unverified", 1),
                                "owner-expired", new ZLinkLocationOwnerToken("owner-expired", 1)),
                        T0,
                        T0.plusSeconds(10));
        var resolver =
                new ZLinkMeshPeerAuthorityResolver(
                        store.repo, expiresAt -> !confirmedStoreTime.get().isBefore(expiresAt));

        // Seed livePeer and expiredPeer; unverifiedPeer is never resolved/prefetched.
        assertTrue(
                resolver.resolve(MESH, livePeer, 1)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS)
                        .isPresent());
        assertTrue(
                resolver.resolve(MESH, expiredPeer, 1)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS)
                        .isPresent());

        // Advance confirmed Store time past expiredPeer only; livePeer has a later ExpiresAt.
        store.expiresAt.set(T0.plusSeconds(30));
        long epoch = resolver.storeEpoch();
        resolver.observeDescriptors(
                MESH,
                ZLinkOwnerLeaseReadOrder.begin(epoch),
                List.of(liveDesc),
                (rid, gen) -> false);
        resolver.onOwnerLeaseRead(
                "owner-live",
                ZLinkOwnerLeaseReadOrder.begin(epoch),
                new ZLinkOwnerLeaseFound(
                        new ZLinkLocationOwnerToken("owner-live", 1), T0.plusSeconds(30), T0));
        confirmedStoreTime.set(T0.plusSeconds(10));
        store.resetCounts();

        // Empty descriptor list must prune expiredPeer, but retain livePeer.
        resolver.observeDescriptors(
                MESH,
                ZLinkOwnerLeaseReadOrder.begin(resolver.storeEpoch()),
                List.of(),
                (rid, gen) -> false);

        // livePeer is retained (0 reads).
        assertEquals(
                Optional.of(new PeerAuthorityFence(livePeer, 1, "owner-live", 1)),
                resolver.resolve(MESH, livePeer, 1).toCompletableFuture().get(5, TimeUnit.SECONDS));
        assertEquals(0, store.descriptorReads.get());
        assertEquals(0, store.leaseReads.get());

        // unverifiedPeer and expiredPeer were pruned, so resolving them re-reads descriptors.
        store.resetCounts();
        resolver.resolve(MESH, unverifiedPeer, 1).toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertEquals(1, store.descriptorReads.get());

        store.resetCounts();
        resolver.resolve(MESH, expiredPeer, 1).toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertEquals(1, store.descriptorReads.get());
    }

    @Test
    void listPeersReadsEachOwnerLeaseOnceAndSharesResultWithPeerResolver() throws Exception {
        RoutingId peerA1 = RoutingId.from("peer-a1");
        RoutingId peerA2 = RoutingId.from("peer-a2");
        RoutingId peerB = RoutingId.from("peer-b");
        var descA1 = descriptor(peerA1, 1, "owner-a", 1);
        var descA2 = descriptor(peerA2, 1, "owner-a", 1);
        var descB = descriptor(peerB, 1, "owner-b", 1);
        var confirmedStoreTime = new AtomicReference<>(T0);
        var store =
                new FakeStore(
                        List.of(descA1, descA2, descB),
                        Map.of(
                                "owner-a", new ZLinkLocationOwnerToken("owner-a", 1),
                                "owner-b", new ZLinkLocationOwnerToken("owner-b", 1)),
                        T0,
                        T0.plusSeconds(10));
        var options = new ZLinkLocationOptions();
        options.setPollingInterval(Duration.ofSeconds(30));
        var resolvers =
                new ZLinkStoreLocationResolvers(
                        ZLinkRegisteredLocationStores.fromUnified(store.repo), options);
        var peerResolver =
                new ZLinkMeshPeerAuthorityResolver(
                        store.repo, expiresAt -> !confirmedStoreTime.get().isBefore(expiresAt));
        store.leaseObserver = peerResolver;
        resolvers.meshNodesListed(
                new ZLinkStoreLocationResolvers.MeshNodesListener() {
                    @Override
                    public long storeEpoch() {
                        return peerResolver.storeEpoch();
                    }

                    @Override
                    public void onListed(
                            String meshName,
                            ZLinkOwnerLeaseReadOrder.ReadIdentity readIdentity,
                            List<ZLinkMeshNodeDescriptor> nodes) {
                        peerResolver.observeDescriptors(
                                meshName, readIdentity, nodes, (rid, gen) -> false);
                    }
                });

        assertTrue(
                peerResolver
                        .resolve(MESH, peerA1, 1)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS)
                        .isPresent());
        store.resetCounts();

        // One listPeers check must read each owner's lease exactly once (not twice).
        var listed =
                resolvers
                        .listPeers(ZLinkAutoConnectType.ROUTE_MESH, MESH, ZLinkLocationRole.ROUTER)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
        assertEquals(3, listed.size());
        assertEquals(1, store.leaseReadsFor("owner-a"));
        assertEquals(1, store.leaseReadsFor("owner-b"));

        // Immediate second check within pollingInterval must still refresh peerResolver's
        // ExpiresAt.
        store.expiresAt.set(T0.plusSeconds(40));
        store.resetCounts();
        resolvers
                .listPeers(ZLinkAutoConnectType.ROUTE_MESH, MESH, ZLinkLocationRole.ROUTER)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
        assertEquals(1, store.leaseReadsFor("owner-a"));

        // Missing reported by listPeers must drop peerResolver's remembered value without extra
        // read.
        store.tokens.remove("owner-a");
        store.resetCounts();
        var afterMissing =
                resolvers
                        .listPeers(ZLinkAutoConnectType.ROUTE_MESH, MESH, ZLinkLocationRole.ROUTER)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
        assertEquals(1, afterMissing.size());
        assertEquals(1, store.leaseReadsFor("owner-a"));
        store.fail.set(true);
        assertThrows(
                ExecutionException.class,
                () ->
                        peerResolver
                                .resolve(MESH, peerA1, 1)
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS));
    }

    @Test
    void overlappingOwnerRefreshDoesNotRegressExpiresAtOrDropValue() throws Exception {
        RoutingId peer = RoutingId.from("peer-overlap");
        var desc = descriptor(peer, 1, "owner-overlap", 1);
        var holdFirst = new CompletableFuture<Void>();
        var firstEntered = new CompletableFuture<Void>();
        var leaseCall = new AtomicInteger();
        var confirmedStoreTime = new AtomicReference<>(T0);
        var store = new FakeStore(List.of(desc), "owner-overlap", 1, T0, T0.plusSeconds(10));
        var options = new ZLinkLocationOptions();
        options.setPollingInterval(Duration.ofSeconds(30));
        var resolvers =
                new ZLinkStoreLocationResolvers(
                        ZLinkRegisteredLocationStores.fromUnified(store.repo), options);
        var peerResolver =
                new ZLinkMeshPeerAuthorityResolver(
                        store.repo, expiresAt -> !confirmedStoreTime.get().isBefore(expiresAt));
        store.leaseObserver = peerResolver;
        resolvers.meshNodesListed(
                new ZLinkStoreLocationResolvers.MeshNodesListener() {
                    @Override
                    public long storeEpoch() {
                        return peerResolver.storeEpoch();
                    }

                    @Override
                    public void onListed(
                            String meshName,
                            ZLinkOwnerLeaseReadOrder.ReadIdentity readIdentity,
                            List<ZLinkMeshNodeDescriptor> nodes) {
                        peerResolver.observeDescriptors(
                                meshName, readIdentity, nodes, (rid, gen) -> false);
                    }
                });

        // Seed peer entry first (Rule 2: listPeers only updates resolved/prefetched peers).
        assertEquals(
                Optional.of(new PeerAuthorityFence(peer, 1, "owner-overlap", 1)),
                peerResolver.resolve(MESH, peer, 1).toCompletableFuture().get(5, TimeUnit.SECONDS));
        leaseCall.set(0);
        store.resetCounts();
        store.leaseGate =
                ownerId -> {
                    int n = leaseCall.incrementAndGet();
                    if (n == 1) {
                        firstEntered.complete(null);
                        return holdFirst;
                    }
                    store.expiresAt.set(T0.plusSeconds(40));
                    return CompletableFuture.completedFuture(null);
                };

        var scan1 =
                resolvers
                        .listPeers(ZLinkAutoConnectType.ROUTE_MESH, MESH, ZLinkLocationRole.ROUTER)
                        .toCompletableFuture();
        firstEntered.get(5, TimeUnit.SECONDS);
        var scan2 =
                resolvers
                        .listPeers(ZLinkAutoConnectType.ROUTE_MESH, MESH, ZLinkLocationRole.ROUTER)
                        .toCompletableFuture();

        // Each caller starts its own read; scan2 finishes first with T0 + 40s.
        assertEquals(2, store.leaseReadsFor("owner-overlap"));
        assertEquals(1, scan2.get(5, TimeUnit.SECONDS).size());

        // Earlier-started scan1 finishes late with T0 + 10s: must not regress ExpiresAt or drop.
        store.expiresAt.set(T0.plusSeconds(10));
        holdFirst.complete(null);
        assertEquals(1, scan1.get(5, TimeUnit.SECONDS).size());

        confirmedStoreTime.set(T0.plusSeconds(20));
        store.fail.set(true);
        store.resetCounts();
        assertEquals(
                Optional.of(new PeerAuthorityFence(peer, 1, "owner-overlap", 1)),
                peerResolver.resolve(MESH, peer, 1).toCompletableFuture().get(5, TimeUnit.SECONDS));
        assertEquals(0, store.leaseReads.get());

        // Missing from an earlier-started read must also not drop a newer Found.
        store.fail.set(false);
        confirmedStoreTime.set(T0);
        var holdMissing = new CompletableFuture<Void>();
        var missingEntered = new CompletableFuture<Void>();
        leaseCall.set(0);
        store.leaseGate =
                ownerId -> {
                    int n = leaseCall.incrementAndGet();
                    if (n == 1) {
                        missingEntered.complete(null);
                        return holdMissing.thenRun(() -> store.tokens.remove("owner-overlap"));
                    }
                    store.tokens.put(
                            "owner-overlap", new ZLinkLocationOwnerToken("owner-overlap", 1));
                    store.expiresAt.set(T0.plusSeconds(50));
                    return CompletableFuture.completedFuture(null);
                };
        var oldMissingScan =
                resolvers
                        .listPeers(ZLinkAutoConnectType.ROUTE_MESH, MESH, ZLinkLocationRole.ROUTER)
                        .toCompletableFuture();
        missingEntered.get(5, TimeUnit.SECONDS);
        var newerLiveScan =
                resolvers
                        .listPeers(ZLinkAutoConnectType.ROUTE_MESH, MESH, ZLinkLocationRole.ROUTER)
                        .toCompletableFuture();
        assertEquals(1, newerLiveScan.get(5, TimeUnit.SECONDS).size());
        holdMissing.complete(null);
        oldMissingScan.get(5, TimeUnit.SECONDS);

        confirmedStoreTime.set(T0.plusSeconds(45));
        store.fail.set(true);
        assertEquals(
                Optional.of(new PeerAuthorityFence(peer, 1, "owner-overlap", 1)),
                peerResolver.resolve(MESH, peer, 1).toCompletableFuture().get(5, TimeUnit.SECONDS));
    }

    @Test
    void ongoingOutageRetriesInBackgroundWithoutBlockingMessagesAndPreservesOrder()
            throws Exception {
        var actorId = "actor-bg";
        var owner = new ZLinkLocationOwnerToken("owner-bg", 1);
        var clock = new AtomicLong(1);
        var failAuthority = new AtomicBoolean();
        var holdRetry = new CompletableFuture<Void>();
        var retryEntered = new CompletableFuture<Void>();
        var authorityReads = new AtomicInteger();
        var snapshot = actorSnapshot(actorId, owner, "v1");
        ZLinkLocationRepository repo =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, args) ->
                                        switch (method.getName()) {
                                            case "read" -> {
                                                int n = authorityReads.incrementAndGet();
                                                if (n == 3) {
                                                    retryEntered.complete(null);
                                                    yield holdRetry.thenCompose(
                                                            ignored ->
                                                                    CompletableFuture.failedFuture(
                                                                            new StoreOutage()));
                                                }
                                                yield failAuthority.get()
                                                        ? CompletableFuture.failedFuture(
                                                                new StoreOutage())
                                                        : CompletableFuture.completedFuture(
                                                                snapshot);
                                            }
                                            case "readOwnerLease" ->
                                                    CompletableFuture.completedFuture(
                                                            new ZLinkOwnerLeaseFound(
                                                                    owner, T0.plusSeconds(20), T0));
                                            default ->
                                                    throw new UnsupportedOperationException(
                                                            method.getName());
                                        });
        var options = new ZLinkLocationOptions();
        options.setRouteCacheMaxAge(Duration.ofMillis(40));
        options.setPollingInterval(Duration.ofSeconds(30));
        var resolvers =
                new ZLinkStoreLocationResolvers(
                        ZLinkRegisteredLocationStores.fromUnified(repo), options);
        resolvers.configureRouteCache(Duration.ofSeconds(5), expiresAt -> false, clock::get);

        // Warm cache (read #1).
        assertNotNull(
                resolvers.resolveActor(actorId).toCompletableFuture().get(5, TimeUnit.SECONDS));

        // First failure after RouteCacheMaxAge waits for the read (read #2).
        failAuthority.set(true);
        clock.addAndGet(Duration.ofMillis(100).toNanos());
        assertNotNull(
                resolvers.resolveActor(actorId).toCompletableFuture().get(5, TimeUnit.SECONDS));
        assertEquals(2, authorityReads.get());

        // Past renewInterval during ongoing outage: triggers background read #3, does NOT block
        // callers.
        clock.addAndGet(Duration.ofSeconds(6).toNanos());
        var first = resolvers.resolveActor(actorId).toCompletableFuture();
        var second = resolvers.resolveActor(actorId).toCompletableFuture();
        retryEntered.get(5, TimeUnit.SECONDS);
        assertTrue(first.isDone(), "ongoing outage must not block message on retry read");
        assertTrue(second.isDone());
        assertEquals(3, authorityReads.get());

        holdRetry.complete(null);
        // After the held background read fails, the next interval starts a new background read
        // that succeeds and clears outage state (cache refreshed cleanly).
        failAuthority.set(false);
        clock.addAndGet(Duration.ofSeconds(6).toNanos());
        assertNotNull(
                resolvers.resolveActor(actorId).toCompletableFuture().get(5, TimeUnit.SECONDS));

        resolvers.close();
    }

    @Test
    void routeFallbackUsesReplacementEntryInsteadOfFailing() throws Exception {
        var actorId = "actor-replace";
        var owner = new ZLinkLocationOwnerToken("owner-replace", 1);
        var clock = new AtomicLong(1);
        var holdFirstExpired = new CompletableFuture<Void>();
        var firstExpiredEntered = new CompletableFuture<Void>();
        var readCount = new AtomicInteger();
        var v1 = actorSnapshot(actorId, owner, "v1");
        var v2 = actorSnapshot(actorId, new ZLinkLocationOwnerToken("owner-replace", 2), "v2");
        ZLinkLocationRepository repo =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, args) ->
                                        switch (method.getName()) {
                                            case "read" -> {
                                                int n = readCount.incrementAndGet();
                                                if (n == 1)
                                                    yield CompletableFuture.completedFuture(v1);
                                                if (n == 2) {
                                                    firstExpiredEntered.complete(null);
                                                    yield holdFirstExpired.thenCompose(
                                                            ignored ->
                                                                    CompletableFuture.failedFuture(
                                                                            new StoreOutage()));
                                                }
                                                yield CompletableFuture.completedFuture(v2);
                                            }
                                            case "readOwnerLease" -> {
                                                String ownerId = (String) args[0];
                                                long gen = readCount.get() >= 3 ? 2 : 1;
                                                yield CompletableFuture.completedFuture(
                                                        new ZLinkOwnerLeaseFound(
                                                                new ZLinkLocationOwnerToken(
                                                                        ownerId, gen),
                                                                T0.plusSeconds(30),
                                                                T0));
                                            }
                                            default ->
                                                    throw new UnsupportedOperationException(
                                                            method.getName());
                                        });
        var options = new ZLinkLocationOptions();
        options.setRouteCacheMaxAge(Duration.ofMillis(40));
        var resolvers =
                new ZLinkStoreLocationResolvers(
                        ZLinkRegisteredLocationStores.fromUnified(repo), options);
        resolvers.configureRouteCache(Duration.ofSeconds(5), expiresAt -> false, clock::get);

        assertEquals(
                1L,
                resolvers
                        .resolveActor(actorId)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS)
                        .ownerLeaseGeneration());
        clock.addAndGet(Duration.ofMillis(100).toNanos());

        // Read #2 starts with stale v1 and will fail after read #3 installs v2.
        var failing = resolvers.resolveActor(actorId).toCompletableFuture();
        firstExpiredEntered.get(5, TimeUnit.SECONDS);
        assertEquals(
                2L,
                resolvers
                        .resolveActor(actorId)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS)
                        .ownerLeaseGeneration());
        holdFirstExpired.complete(null);

        assertEquals(2L, failing.get(5, TimeUnit.SECONDS).ownerLeaseGeneration());
    }

    @Test
    void listPeersDropsOldTokenAndRefreshesOtherOwnerAndNotifiesRuntimeBeforeAllLeasesReturn()
            throws Exception {
        RoutingId peerA = RoutingId.from("peer-phase-a");
        RoutingId peerB = RoutingId.from("peer-phase-b");
        var descA1 = descriptor(peerA, 1, "owner-a", 1);
        var descA2 = descriptor(peerA, 1, "owner-a", 2);
        var descB = descriptor(peerB, 1, "owner-b", 1);
        var holdA = new CompletableFuture<Void>();
        var aEntered = new CompletableFuture<Void>();
        var bFinished = new CompletableFuture<Void>();
        var bReads = new AtomicInteger();
        var runtimeListed = new CompletableFuture<List<ZLinkMeshNodeDescriptor>>();
        var confirmedStoreTime = new AtomicReference<>(T0);
        var descriptors = new java.util.concurrent.CopyOnWriteArrayList<>(List.of(descA1, descB));
        var tokens =
                new java.util.concurrent.ConcurrentHashMap<>(
                        Map.of(
                                "owner-a", new ZLinkLocationOwnerToken("owner-a", 1),
                                "owner-b", new ZLinkLocationOwnerToken("owner-b", 1)));
        var storeNow = new AtomicReference<>(T0);
        var expiresAt = new AtomicReference<>(T0.plusSeconds(10));
        var fail = new AtomicBoolean();
        var leaseGate =
                new AtomicReference<Function<String, CompletionStage<Void>>>(
                        ownerId -> CompletableFuture.completedFuture(null));
        var peerResolverRef = new AtomicReference<ZLinkMeshPeerAuthorityResolver>();
        ZLinkLocationRepository repo =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, args) ->
                                        switch (method.getName()) {
                                            case "listMeshNodes" ->
                                                    fail.get()
                                                            ? CompletableFuture.failedFuture(
                                                                    new StoreOutage())
                                                            : CompletableFuture.completedFuture(
                                                                    new ZLinkLocationPage<>(
                                                                            List.copyOf(
                                                                                    descriptors),
                                                                            null));
                                            case "readOwnerLease" -> {
                                                String ownerId = (String) args[0];
                                                if ("owner-b".equals(ownerId)) {
                                                    bReads.incrementAndGet();
                                                }
                                                if (fail.get()) {
                                                    yield CompletableFuture.failedFuture(
                                                            new StoreOutage());
                                                }
                                                var observer = peerResolverRef.get();
                                                var readId =
                                                        observer == null
                                                                ? null
                                                                : ZLinkOwnerLeaseReadOrder.begin(
                                                                        observer.storeEpoch());
                                                ZLinkLocationOwnerToken token = tokens.get(ownerId);
                                                yield leaseGate
                                                        .get()
                                                        .apply(ownerId)
                                                        .thenApply(
                                                                ignored -> {
                                                                    systems.zlink.framework.runtime
                                                                                    .internal
                                                                                    .locations
                                                                                    .ZLinkOwnerLeaseReadResult
                                                                            result =
                                                                                    token == null
                                                                                            ? new ZLinkOwnerLeaseMissing()
                                                                                            : new ZLinkOwnerLeaseFound(
                                                                                                    token,
                                                                                                    expiresAt
                                                                                                            .get(),
                                                                                                    storeNow
                                                                                                            .get());
                                                                    if (observer != null) {
                                                                        observer.onOwnerLeaseRead(
                                                                                ownerId, readId,
                                                                                result);
                                                                    }
                                                                    if ("owner-b".equals(ownerId)) {
                                                                        bFinished.complete(null);
                                                                    }
                                                                    return result;
                                                                });
                                            }
                                            case "toString" -> "phase-store";
                                            default ->
                                                    throw new UnsupportedOperationException(
                                                            method.getName());
                                        });
        var options = new ZLinkLocationOptions();
        options.setPollingInterval(Duration.ofSeconds(30));
        var resolvers =
                new ZLinkStoreLocationResolvers(
                        ZLinkRegisteredLocationStores.fromUnified(repo), options);
        var peerResolver =
                new ZLinkMeshPeerAuthorityResolver(
                        repo,
                        expiresAtInstant -> !confirmedStoreTime.get().isBefore(expiresAtInstant));
        peerResolverRef.set(peerResolver);
        resolvers.meshNodesListed(
                new ZLinkStoreLocationResolvers.MeshNodesListener() {
                    @Override
                    public long storeEpoch() {
                        return peerResolver.storeEpoch();
                    }

                    @Override
                    public void onListed(
                            String meshName,
                            ZLinkOwnerLeaseReadOrder.ReadIdentity readIdentity,
                            List<ZLinkMeshNodeDescriptor> nodes) {
                        runtimeListed.complete(nodes);
                        peerResolver.observeDescriptors(
                                meshName, readIdentity, nodes, (rid, gen) -> false);
                    }
                });

        // Seed both peers with ExpiresAt = T0 + 10s.
        assertEquals(
                Optional.of(new PeerAuthorityFence(peerA, 1, "owner-a", 1)),
                peerResolver
                        .resolve(MESH, peerA, 1)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS));
        assertEquals(
                Optional.of(new PeerAuthorityFence(peerB, 1, "owner-b", 1)),
                peerResolver
                        .resolve(MESH, peerB, 1)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS));

        // Now list returns new token 2 for peerA, and owner-b has renewed ExpiresAt = T0 + 40s.
        // Owner-a's lease read is blocked; owner-b responds immediately.
        bReads.set(0);
        descriptors.clear();
        descriptors.addAll(List.of(descA2, descB));
        tokens.put("owner-a", new ZLinkLocationOwnerToken("owner-a", 2));
        expiresAt.set(T0.plusSeconds(40));
        leaseGate.set(
                ownerId -> {
                    if ("owner-a".equals(ownerId)) {
                        aEntered.complete(null);
                        return holdA;
                    }
                    return CompletableFuture.completedFuture(null);
                });

        var scan =
                resolvers
                        .listPeers(ZLinkAutoConnectType.ROUTE_MESH, MESH, ZLinkLocationRole.ROUTER)
                        .toCompletableFuture();
        aEntered.get(5, TimeUnit.SECONDS);
        bFinished.get(5, TimeUnit.SECONDS);

        // Execution right notification must arrive before owner-a's lease read finishes.
        assertTrue(
                runtimeListed.isDone(),
                "meshNodesListed must be notified without waiting for lease reads");

        // Owner-b's ExpiresAt must already be refreshed even though owner-a is blocked (0 extra
        // reads).
        confirmedStoreTime.set(T0.plusSeconds(20));
        assertEquals(1, bReads.get());
        assertEquals(
                Optional.of(new PeerAuthorityFence(peerB, 1, "owner-b", 1)),
                peerResolver.resolve(MESH, peerB, 1).toCompletableFuture().get(5, TimeUnit.SECONDS),
                "owner-b ExpiresAt must refresh before owner-a responds");
        assertEquals(1, bReads.get(), "owner-b must use refreshed ExpiresAt without re-reading");

        // Old token 1 for peerA must NOT be returned while owner-a's lease read is blocked.
        var afterTokenChange = peerResolver.resolve(MESH, peerA, 1).toCompletableFuture();
        assertFalse(
                afterTokenChange.isDone(),
                "old token value must be dropped as soon as new token descriptor is listed");

        holdA.complete(null);
        assertEquals(
                Optional.of(new PeerAuthorityFence(peerA, 1, "owner-a", 2)),
                afterTokenChange.get(5, TimeUnit.SECONDS));
        scan.get(5, TimeUnit.SECONDS);
    }

    @Test
    void nonCommunicationFailureDoesNotBypassStoreReadForExpiredRoute() throws Exception {
        var actorId = "actor-non-comm";
        var spotId = "spot-non-comm";
        var owner = new ZLinkLocationOwnerToken("owner-non-comm", 1);
        var clock = new AtomicLong(1);
        var mode = new AtomicReference<>("ok");
        var holdRead = new CompletableFuture<Void>();
        var readEntered = new CompletableFuture<Void>();
        var actorSnap = actorSnapshot(actorId, owner, "v1");
        var spotSnap = spotSnapshot(spotId, owner, "v1");
        ZLinkLocationRepository repo =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, args) ->
                                        switch (method.getName()) {
                                            case "read" -> {
                                                String key = (String) args[0];
                                                String m = mode.get();
                                                if ("corrupt".equals(m)) {
                                                    yield CompletableFuture.failedFuture(
                                                            new IllegalStateException(
                                                                    "corrupt record"));
                                                }
                                                if ("hold".equals(m)) {
                                                    readEntered.complete(null);
                                                    yield holdRead.thenCompose(
                                                            ignored ->
                                                                    CompletableFuture.failedFuture(
                                                                            new IllegalStateException(
                                                                                    "corrupt")));
                                                }
                                                yield CompletableFuture.completedFuture(
                                                        key.contains("spot")
                                                                ? spotSnap
                                                                : actorSnap);
                                            }
                                            case "readOwnerLease" ->
                                                    CompletableFuture.completedFuture(
                                                            new ZLinkOwnerLeaseFound(
                                                                    owner, T0.plusSeconds(20), T0));
                                            default ->
                                                    throw new UnsupportedOperationException(
                                                            method.getName());
                                        });
        var options = new ZLinkLocationOptions();
        options.setRouteCacheMaxAge(Duration.ofMillis(40));
        var resolvers =
                new ZLinkStoreLocationResolvers(
                        ZLinkRegisteredLocationStores.fromUnified(repo), options);
        resolvers.configureRouteCache(Duration.ofSeconds(5), expiresAt -> false, clock::get);

        // Warm both caches.
        assertNotNull(
                resolvers.resolveActor(actorId).toCompletableFuture().get(5, TimeUnit.SECONDS));
        assertNotNull(resolvers.resolveSpot(spotId).toCompletableFuture().get(5, TimeUnit.SECONDS));

        // Trigger a non-communication failure on an unrelated expired read (or direct readActor).
        mode.set("corrupt");
        assertThrows(
                ExecutionException.class,
                () -> resolvers.readActor("other").toCompletableFuture().get(5, TimeUnit.SECONDS));

        // Now expire both actor and spot entries: MUST re-read and wait (not return stale route).
        mode.set("hold");
        clock.addAndGet(Duration.ofMillis(100).toNanos());
        var actorResolve = resolvers.resolveActor(actorId).toCompletableFuture();
        assertFalse(
                actorResolve.isDone(),
                "resolveActor must re-read Store after non-communication failure");
        readEntered.get(5, TimeUnit.SECONDS);

        var spotResolve = resolvers.resolveSpot(spotId).toCompletableFuture();
        assertFalse(
                spotResolve.isDone(),
                "resolveSpot must re-read Store after non-communication failure");

        holdRead.complete(null);
        assertThrows(ExecutionException.class, () -> actorResolve.get(5, TimeUnit.SECONDS));
        assertThrows(ExecutionException.class, () -> spotResolve.get(5, TimeUnit.SECONDS));
    }

    @Test
    void defaultRenewIntervalRetriesAndCloseCancelsBackgroundRefresh() throws Exception {
        var actorId = "actor-default-renew";
        var owner = new ZLinkLocationOwnerToken("owner-default-renew", 1);
        var authorityReads = new AtomicInteger();
        var fail = new AtomicBoolean();
        var bgEntered = new CompletableFuture<Void>();
        var bgGate = new CompletableFuture<Void>();
        var bgCancelled = new CompletableFuture<Boolean>();
        var snapshot = actorSnapshot(actorId, owner, "v1");
        ZLinkLocationRepository repo =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, args) ->
                                        switch (method.getName()) {
                                            case "read" -> {
                                                int n = authorityReads.incrementAndGet();
                                                var cancellation =
                                                        (systems.zlink.framework.runtime.internal
                                                                        .locations
                                                                        .ZLinkStoreCancellation)
                                                                args[1];
                                                if (n == 3) {
                                                    bgEntered.complete(null);
                                                    yield bgGate.thenApply(
                                                            ignored -> {
                                                                bgCancelled.complete(
                                                                        cancellation
                                                                                .isCancellationRequested());
                                                                return snapshot;
                                                            });
                                                }
                                                yield fail.get()
                                                        ? CompletableFuture.failedFuture(
                                                                new StoreOutage())
                                                        : CompletableFuture.completedFuture(
                                                                snapshot);
                                            }
                                            case "readOwnerLease" ->
                                                    CompletableFuture.completedFuture(
                                                            new ZLinkOwnerLeaseFound(
                                                                    owner, T0.plusSeconds(20), T0));
                                            default ->
                                                    throw new UnsupportedOperationException(
                                                            method.getName());
                                        });
        var options = new ZLinkLocationOptions();
        options.setRouteCacheMaxAge(Duration.ofMillis(20));
        options.setOwnerLeaseRenewInterval(Duration.ofMillis(30));
        // Deliberately do NOT call configureRouteCache!
        var resolvers =
                new ZLinkStoreLocationResolvers(
                        ZLinkRegisteredLocationStores.fromUnified(repo), options);

        assertNotNull(
                resolvers.resolveActor(actorId).toCompletableFuture().get(5, TimeUnit.SECONDS));
        fail.set(true);
        awaitCondition(
                () -> {
                    assertNotNull(
                            resolvers
                                    .resolveActor(actorId)
                                    .toCompletableFuture()
                                    .get(5, TimeUnit.SECONDS));
                    return authorityReads.get() == 2;
                },
                "route cache max age must trigger a retry read");
        assertEquals(2, authorityReads.get());

        // Trigger background retry once the default renew interval elapses.
        awaitCondition(
                () -> {
                    assertNotNull(
                            resolvers
                                    .resolveActor(actorId)
                                    .toCompletableFuture()
                                    .get(5, TimeUnit.SECONDS));
                    return authorityReads.get() == 3;
                },
                "default renew interval must trigger background retry");
        bgEntered.get(5, TimeUnit.SECONDS);
        assertEquals(
                3, authorityReads.get(), "default renew interval must trigger background retry");

        resolvers.close();
        bgGate.complete(null);
        assertTrue(
                bgCancelled.get(5, TimeUnit.SECONDS),
                "close must cancel the in-flight background refresh read");
        assertThrows(
                IllegalArgumentException.class,
                () -> resolvers.configureRouteCache(Duration.ZERO, expiresAt -> false));
    }

    @FunctionalInterface
    private interface ThrowingBooleanSupplier {
        boolean getAsBoolean() throws Exception;
    }

    private static void awaitCondition(ThrowingBooleanSupplier condition, String message)
            throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, message);
            java.util.concurrent.locks.LockSupport.parkNanos(1_000_000L);
        }
    }

    private static ZLinkAuthoritySnapshot spotSnapshot(
            String spotId, ZLinkLocationOwnerToken owner, String version) {
        var node = new ZLinkMeshNodeDescriptorKey(MESH, RoutingId.from("node"));
        byte[] payload =
                new ZLinkServiceAuthorityPayloadCodec()
                        .encodeUser(
                                ZLinkServiceAuthorityPayloadCodec.State.READY,
                                "room",
                                spotId,
                                owner.ownerId(),
                                owner.leaseGeneration(),
                                node.meshName(),
                                node.rid(),
                                1);
        return new ZLinkAuthorityStored(
                        version,
                        payload,
                        1,
                        1,
                        owner.ownerId(),
                        owner.leaseGeneration(),
                        new ZLinkPlacementAllocation(
                                ZLinkPlacementAllocationState.ACTIVE,
                                ZLinkPlacementObjectKind.USER_SPOT,
                                "room",
                                node,
                                1,
                                ZLinkPlacementCapacityBundle.spot(
                                        ZLinkPlacementObjectKind.USER_SPOT, "room", 1)),
                        T0)
                .snapshot(ZLinkAuthorityKeyCodec.spot(spotId));
    }

    private static ZLinkExecutionRight executionRight() {
        return new ZLinkExecutionRight(
                ZLinkElapsedTime.of(() -> 0L),
                Duration.ofSeconds(5),
                Duration.ofSeconds(3),
                Duration.ofSeconds(60),
                true,
                () -> {});
    }

    private static ZLinkAuthoritySnapshot actorSnapshot(
            String actorId, ZLinkLocationOwnerToken owner, String version) {
        var node = new ZLinkMeshNodeDescriptorKey(MESH, RoutingId.from("node"));
        byte[] payload =
                new ZLinkActorAuthorityPayloadCodec()
                        .encode(
                                ZLinkActorAuthorityPayloadCodec.State.READY,
                                "player",
                                actorId,
                                "entry",
                                1,
                                ZLinkSpotKind.ENTRY.value(),
                                owner.ownerId(),
                                owner.leaseGeneration(),
                                node.meshName(),
                                node.rid(),
                                1);
        return new ZLinkAuthorityStored(
                        version,
                        payload,
                        1,
                        1,
                        owner.ownerId(),
                        owner.leaseGeneration(),
                        new ZLinkPlacementAllocation(
                                ZLinkPlacementAllocationState.ACTIVE,
                                ZLinkPlacementObjectKind.ACTOR,
                                "player",
                                node,
                                1,
                                ZLinkPlacementCapacityBundle.actor(1)),
                        T0)
                .snapshot(ZLinkAuthorityKeyCodec.actor(actorId));
    }

    private static ZLinkMeshNodeDescriptor descriptor(
            RoutingId rid, long lifecycle, String ownerId, long leaseGeneration) {
        return new ZLinkMeshNodeDescriptor(
                MESH,
                rid,
                lifecycle,
                1,
                "tcp://127.0.0.1:7000",
                Map.of(),
                1,
                List.of(),
                ZLinkMeshNodeObjectRole.SERVER,
                Optional.empty(),
                100,
                new ZLinkPlacementCapacity(
                        new ZLinkCapacityUsage(0, 0, 0),
                        new ZLinkCapacityUsage(0, 0, 0),
                        List.of()),
                new ZLinkActivationConcurrency(0, 1),
                Optional.empty(),
                ZLinkFrameworkRuntimeState.SERVING,
                "security",
                ownerId,
                leaseGeneration,
                T0);
    }

    private static final class StoreOutage extends RuntimeException
            implements ZLinkLocationStoreFailure {
        StoreOutage() {
            super("store unavailable");
        }
    }

    private static final class FakeStore {
        final List<ZLinkMeshNodeDescriptor> descriptors;
        final Map<String, ZLinkLocationOwnerToken> tokens;
        final AtomicReference<Instant> storeNow;
        final AtomicReference<Instant> expiresAt;
        final AtomicBoolean fail = new AtomicBoolean();
        final AtomicInteger descriptorReads = new AtomicInteger();
        final AtomicInteger leaseReads = new AtomicInteger();
        final Map<String, AtomicInteger> leaseReadsByOwner =
                new java.util.concurrent.ConcurrentHashMap<>();
        volatile Function<String, CompletionStage<Void>> leaseGate =
                ownerId -> CompletableFuture.completedFuture(null);
        volatile ZLinkLocationRepository.PeerOwnerReadObserver leaseObserver;
        final ZLinkLocationRepository repo;

        FakeStore(
                List<ZLinkMeshNodeDescriptor> descriptors,
                String ownerId,
                long leaseGen,
                Instant now,
                Instant expires) {
            this(
                    descriptors,
                    Map.of(ownerId, new ZLinkLocationOwnerToken(ownerId, leaseGen)),
                    now,
                    expires);
        }

        FakeStore(
                List<ZLinkMeshNodeDescriptor> descriptors,
                Map<String, ZLinkLocationOwnerToken> tokens,
                Instant now,
                Instant expires) {
            this.descriptors = new java.util.concurrent.CopyOnWriteArrayList<>(descriptors);
            this.tokens = new java.util.concurrent.ConcurrentHashMap<>(tokens);
            this.storeNow = new AtomicReference<>(now);
            this.expiresAt = new AtomicReference<>(expires);
            this.repo =
                    (ZLinkLocationRepository)
                            Proxy.newProxyInstance(
                                    ZLinkLocationRepository.class.getClassLoader(),
                                    new Class<?>[] {ZLinkLocationRepository.class},
                                    (proxy, method, args) ->
                                            switch (method.getName()) {
                                                case "listMeshNodes" -> {
                                                    descriptorReads.incrementAndGet();
                                                    yield fail.get()
                                                            ? CompletableFuture.failedFuture(
                                                                    new StoreOutage())
                                                            : CompletableFuture.completedFuture(
                                                                    new ZLinkLocationPage<>(
                                                                            this.descriptors,
                                                                            null));
                                                }
                                                case "readOwnerLease" -> {
                                                    String ownerId = (String) args[0];
                                                    leaseReads.incrementAndGet();
                                                    leaseReadsByOwner
                                                            .computeIfAbsent(
                                                                    ownerId,
                                                                    ignored -> new AtomicInteger())
                                                            .incrementAndGet();
                                                    if (fail.get()) {
                                                        yield CompletableFuture.failedFuture(
                                                                new StoreOutage());
                                                    }
                                                    var observer = leaseObserver;
                                                    var readId =
                                                            observer == null
                                                                    ? null
                                                                    : ZLinkOwnerLeaseReadOrder
                                                                            .begin(
                                                                                    observer
                                                                                            .storeEpoch());
                                                    ZLinkLocationOwnerToken token =
                                                            this.tokens.get(ownerId);
                                                    yield leaseGate
                                                            .apply(ownerId)
                                                            .thenApply(
                                                                    ignored -> {
                                                                        systems.zlink.framework
                                                                                        .runtime
                                                                                        .internal
                                                                                        .locations
                                                                                        .ZLinkOwnerLeaseReadResult
                                                                                result =
                                                                                        token
                                                                                                        == null
                                                                                                ? new ZLinkOwnerLeaseMissing()
                                                                                                : new ZLinkOwnerLeaseFound(
                                                                                                        token,
                                                                                                        expiresAt
                                                                                                                .get(),
                                                                                                        storeNow
                                                                                                                .get());
                                                                        if (observer != null) {
                                                                            observer
                                                                                    .onOwnerLeaseRead(
                                                                                            ownerId,
                                                                                            readId,
                                                                                            result);
                                                                        }
                                                                        return result;
                                                                    });
                                                }
                                                case "toString" ->
                                                        "fake-store-" + UUID.randomUUID();
                                                default ->
                                                        throw new UnsupportedOperationException(
                                                                method.getName());
                                            });
        }

        int leaseReadsFor(String ownerId) {
            var count = leaseReadsByOwner.get(ownerId);
            return count == null ? 0 : count.get();
        }

        void resetCounts() {
            descriptorReads.set(0);
            leaseReads.set(0);
            leaseReadsByOwner.clear();
        }
    }
}
