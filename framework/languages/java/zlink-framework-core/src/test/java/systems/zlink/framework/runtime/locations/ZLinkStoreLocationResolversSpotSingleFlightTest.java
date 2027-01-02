package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.*;

import static systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshotFixture.authoritySnapshot;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locations.ZLinkLocationOptions;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityReadResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationStoreFailure;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementAllocation;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementAllocationState;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementCapacityBundle;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation;
import systems.zlink.framework.spots.ZLinkSpotKind;
import systems.zlink.framework.spots.ZLinkStoreSpotHandleResolver;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

final class ZLinkStoreLocationResolversSpotSingleFlightTest {
    private static final Instant NOW = Instant.parse("2027-01-02T00:00:00Z");
    private static final RoutingId NODE_A = RoutingId.from("node-a");
    private static final RoutingId NODE_B = RoutingId.from("node-b");

    private static final class StoreDownException extends RuntimeException
            implements ZLinkLocationStoreFailure {
        StoreDownException(String message) {
            super(message);
        }
    }

    @Test
    void concurrentExpiredSpotResolvesCoalesceIntoSingleStoreReadAndRefreshCache()
            throws Exception {
        var reads = new AtomicInteger();
        var gatedRefresh = new CompletableFuture<ZLinkAuthorityReadResult>();
        var clockNanos = new AtomicLong(1_000_000_000L);
        var v1 = spotSnapshot(ZLinkServiceAuthorityPayloadCodec.State.READY, 1, NODE_A, "v1");
        var v2 = spotSnapshot(ZLinkServiceAuthorityPayloadCodec.State.READY, 2, NODE_B, "v2");
        var store =
                repository(
                        (method, args) ->
                                switch (method) {
                                    case "read" ->
                                            reads.incrementAndGet() == 1
                                                    ? CompletableFuture.completedFuture(v1)
                                                    : gatedRefresh;
                                    case "readOwnerLease" ->
                                            CompletableFuture.completedFuture(
                                                    new ZLinkOwnerLeaseFound(
                                                            new ZLinkLocationOwnerToken(
                                                                    "owner-a", 7),
                                                            NOW.plusSeconds(60),
                                                            NOW));
                                    default -> throw new UnsupportedOperationException(method);
                                });
        var options = new ZLinkLocationOptions();
        options.setRouteCacheMaxAge(Duration.ofSeconds(10));
        try (var resolver =
                new ZLinkStoreLocationResolvers(
                        ZLinkRegisteredLocationStores.fromUnified(store), options)) {
            resolver.configureRouteCache(
                    Duration.ofSeconds(5), expiresAt -> false, clockNanos::get);

            // Warm cache with v1.
            var initial =
                    resolver.resolveSpot("room-a").toCompletableFuture().get(30, TimeUnit.SECONDS);
            assertEquals(1L, initial.spotGeneration());
            assertEquals(1, reads.get());

            // Advance past RouteCacheMaxAge so the cache entry is expired (still retained as
            // stale).
            clockNanos.addAndGet(Duration.ofSeconds(15).toNanos());

            // Issue 16 concurrent resolves while refresh is in flight.
            int concurrency = 16;
            List<CompletableFuture<ZLinkStoreLocationResolvers.SpotRoute>> futures =
                    new ArrayList<>(concurrency);
            for (int i = 0; i < concurrency; i++) {
                futures.add(resolver.resolveSpot("room-a").toCompletableFuture());
            }
            assertEquals(
                    2,
                    reads.get(),
                    "concurrent expired spot resolves must coalesce into a single Store read");

            gatedRefresh.complete(v2);
            for (var future : futures) {
                var route = future.get(30, TimeUnit.SECONDS);
                assertEquals(2L, route.spotGeneration());
                assertEquals(NODE_B, route.nodeRid());
            }

            // Cache must be refreshed so subsequent lookup does not hit Store.
            var after =
                    resolver.resolveSpot("room-a").toCompletableFuture().get(30, TimeUnit.SECONDS);
            assertEquals(2L, after.spotGeneration());
            assertEquals(2, reads.get());
        }
    }

    @Test
    void explicitInvalidationPreventsJoiningOldReadAndBlocksOldResultFromCaching()
            throws Exception {
        var reads = new AtomicInteger();
        var read1 = new CompletableFuture<ZLinkAuthorityReadResult>();
        var read2 = new CompletableFuture<ZLinkAuthorityReadResult>();
        var oldSnap = spotSnapshot(ZLinkServiceAuthorityPayloadCodec.State.READY, 1, NODE_A, "v1");
        var newSnap = spotSnapshot(ZLinkServiceAuthorityPayloadCodec.State.READY, 2, NODE_B, "v2");
        var store =
                repository(
                        (method, args) ->
                                switch (method) {
                                    case "read" -> reads.incrementAndGet() == 1 ? read1 : read2;
                                    case "readOwnerLease" ->
                                            CompletableFuture.completedFuture(
                                                    new ZLinkOwnerLeaseFound(
                                                            new ZLinkLocationOwnerToken(
                                                                    "owner-a", 7),
                                                            NOW.plusSeconds(60),
                                                            NOW));
                                    default -> throw new UnsupportedOperationException(method);
                                });
        try (var resolver =
                new ZLinkStoreLocationResolvers(
                        ZLinkRegisteredLocationStores.fromUnified(store),
                        new ZLinkLocationOptions())) {
            var first = resolver.resolveSpot("room-a").toCompletableFuture();
            assertEquals(1, reads.get());

            resolver.invalidateSpotRoute("room-a");

            var second = resolver.resolveSpot("room-a").toCompletableFuture();
            assertEquals(
                    2,
                    reads.get(),
                    "resolve after invalidation must not join pre-invalidation read");

            read1.complete(oldSnap);
            assertEquals(1L, first.get(30, TimeUnit.SECONDS).spotGeneration());

            // Pre-invalidation read must not have cached oldSnap.
            var third = resolver.resolveSpot("room-a").toCompletableFuture();
            assertEquals(2, reads.get(), "caller after read2 started should join read2");

            read2.complete(newSnap);
            assertEquals(2L, second.get(30, TimeUnit.SECONDS).spotGeneration());
            assertEquals(2L, third.get(30, TimeUnit.SECONDS).spotGeneration());

            // Cache now holds v2.
            var cached =
                    resolver.resolveSpot("room-a").toCompletableFuture().get(30, TimeUnit.SECONDS);
            assertEquals(2L, cached.spotGeneration());
            assertEquals(2, reads.get());
        }
    }

    @Test
    void cancellingOneCoalescedCallerDoesNotCancelOtherCallersOrCachePopulation() throws Exception {
        var reads = new AtomicInteger();
        var gated = new CompletableFuture<ZLinkAuthorityReadResult>();
        var snap = spotSnapshot(ZLinkServiceAuthorityPayloadCodec.State.READY, 3, NODE_A, "v3");
        var store =
                repository(
                        (method, args) ->
                                switch (method) {
                                    case "read" -> {
                                        reads.incrementAndGet();
                                        yield gated;
                                    }
                                    case "readOwnerLease" ->
                                            CompletableFuture.completedFuture(
                                                    new ZLinkOwnerLeaseFound(
                                                            new ZLinkLocationOwnerToken(
                                                                    "owner-a", 7),
                                                            NOW.plusSeconds(60),
                                                            NOW));
                                    default -> throw new UnsupportedOperationException(method);
                                });
        try (var resolver =
                new ZLinkStoreLocationResolvers(
                        ZLinkRegisteredLocationStores.fromUnified(store),
                        new ZLinkLocationOptions())) {
            var starter = resolver.resolveSpot("room-a").toCompletableFuture();
            var joiner1 = resolver.resolveSpot("room-a").toCompletableFuture();
            var joiner2 = resolver.resolveSpot("room-a").toCompletableFuture();
            assertEquals(1, reads.get());

            assertTrue(starter.cancel(true));
            assertTrue(joiner1.cancel(true));

            gated.complete(snap);

            assertThrows(CancellationException.class, starter::join);
            assertThrows(CancellationException.class, joiner1::join);
            assertEquals(3L, joiner2.get(30, TimeUnit.SECONDS).spotGeneration());

            var after =
                    resolver.resolveSpot("room-a").toCompletableFuture().get(30, TimeUnit.SECONDS);
            assertEquals(3L, after.spotGeneration());
            assertEquals(1, reads.get());
        }
    }

    @Test
    void repeatedSameVersionExternalObservationDoesNotBreakInFlightCoalescing() throws Exception {
        var reads = new AtomicInteger();
        var leaseReads = new AtomicInteger();
        var gatedRefresh = new CompletableFuture<ZLinkAuthorityReadResult>();
        var gatedExternalLease = new CompletableFuture<ZLinkOwnerLeaseFound>();
        var clockNanos = new AtomicLong(1_000_000_000L);
        var v1 = spotSnapshot(ZLinkServiceAuthorityPayloadCodec.State.READY, 1, NODE_A, "v1");
        var lease =
                new ZLinkOwnerLeaseFound(
                        new ZLinkLocationOwnerToken("owner-a", 7), NOW.plusSeconds(60), NOW);
        var store =
                repository(
                        (method, args) ->
                                switch (method) {
                                    case "read" ->
                                            reads.incrementAndGet() == 1
                                                    ? CompletableFuture.completedFuture(v1)
                                                    : gatedRefresh;
                                    case "readOwnerLease" ->
                                            leaseReads.incrementAndGet() == 1
                                                    ? CompletableFuture.completedFuture(lease)
                                                    : gatedExternalLease;
                                    default -> throw new UnsupportedOperationException(method);
                                });
        var options = new ZLinkLocationOptions();
        options.setRouteCacheMaxAge(Duration.ofSeconds(10));
        try (var resolver =
                new ZLinkStoreLocationResolvers(
                        ZLinkRegisteredLocationStores.fromUnified(store), options)) {
            resolver.configureRouteCache(
                    Duration.ofSeconds(5), expiresAt -> false, clockNanos::get);

            // Warm cache with v1, then expire.
            resolver.resolveSpot("room-a").toCompletableFuture().get(30, TimeUnit.SECONDS);
            clockNanos.addAndGet(Duration.ofSeconds(15).toNanos());

            // Start refresh read #2.
            var first = resolver.resolveSpot("room-a").toCompletableFuture();
            assertEquals(2, reads.get());

            // Repeated external resolveReadySpot with the SAME storeVersion while read #2 is
            // within routeCacheMaxAge must not drop joinable.
            var externalCalls =
                    new ArrayList<CompletableFuture<ZLinkStoreLocationResolvers.SpotRoute>>();
            for (int i = 0; i < 5; i++) {
                externalCalls.add(resolver.resolveReadySpot("room-a", v1).toCompletableFuture());
                clockNanos.addAndGet(Duration.ofSeconds(1).toNanos());
            }

            var second = resolver.resolveSpot("room-a").toCompletableFuture();
            assertEquals(
                    2,
                    reads.get(),
                    "same-version external observation must not break in-flight coalescing");

            gatedExternalLease.complete(lease);
            gatedRefresh.complete(v1);
            for (var call : externalCalls) {
                assertEquals(1L, call.get(30, TimeUnit.SECONDS).spotGeneration());
            }
            assertEquals(1L, first.get(30, TimeUnit.SECONDS).spotGeneration());
            assertEquals(1L, second.get(30, TimeUnit.SECONDS).spotGeneration());
        }
    }

    @Test
    void lateOldVersionReadCannotOverwriteOrEraseNewerCachedVersion() throws Exception {
        var reads = new AtomicInteger();
        var oldRead = new CompletableFuture<ZLinkAuthorityReadResult>();
        var v1 = spotSnapshot(ZLinkServiceAuthorityPayloadCodec.State.READY, 1, NODE_A, "v1");
        var v2 = spotSnapshot(ZLinkServiceAuthorityPayloadCodec.State.READY, 2, NODE_B, "v2");
        var store =
                repository(
                        (method, args) ->
                                switch (method) {
                                    case "read" -> {
                                        reads.incrementAndGet();
                                        yield oldRead;
                                    }
                                    case "readOwnerLease" ->
                                            CompletableFuture.completedFuture(
                                                    new ZLinkOwnerLeaseFound(
                                                            new ZLinkLocationOwnerToken(
                                                                    "owner-a", 7),
                                                            NOW.plusSeconds(60),
                                                            NOW));
                                    default -> throw new UnsupportedOperationException(method);
                                });
        try (var resolver =
                new ZLinkStoreLocationResolvers(
                        ZLinkRegisteredLocationStores.fromUnified(store),
                        new ZLinkLocationOptions())) {
            var staleCaller = resolver.resolveSpot("room-a").toCompletableFuture();
            assertEquals(1, reads.get());

            // Newer version is observed and cached while oldRead is still in flight.
            resolver.resolveReadySpot("room-a", v2).toCompletableFuture().get(30, TimeUnit.SECONDS);

            // Late oldRead completes with v1; must not overwrite or erase v2 in cache.
            oldRead.complete(v1);
            assertEquals(1L, staleCaller.get(30, TimeUnit.SECONDS).spotGeneration());

            var after =
                    resolver.resolveSpot("room-a").toCompletableFuture().get(30, TimeUnit.SECONDS);
            assertEquals(2L, after.spotGeneration());
            assertEquals(NODE_B, after.nodeRid());
            assertEquals(1, reads.get());
        }
    }

    @Test
    void joinedCallersRecheckOnceCoalescedWhenInitialReadReturnsMissingCreatingOrClosing()
            throws Exception {
        for (String initialKind : List.of("missing", "creating", "closing")) {
            var reads = new AtomicInteger();
            var read1 = new CompletableFuture<ZLinkAuthorityReadResult>();
            var read2 = new CompletableFuture<ZLinkAuthorityReadResult>();
            var ready =
                    spotSnapshot(ZLinkServiceAuthorityPayloadCodec.State.READY, 4, NODE_B, "v4");
            ZLinkAuthorityReadResult initialResult =
                    switch (initialKind) {
                        case "missing" -> new ZLinkAuthorityMissing(NOW);
                        case "creating" ->
                                spotSnapshot(
                                        ZLinkServiceAuthorityPayloadCodec.State.CREATING,
                                        3,
                                        NODE_A,
                                        "v3-creating");
                        case "closing" ->
                                spotSnapshot(
                                        ZLinkServiceAuthorityPayloadCodec.State.CLOSING,
                                        3,
                                        NODE_A,
                                        "v3-closing");
                        default -> throw new AssertionError(initialKind);
                    };
            var store =
                    repository(
                            (method, args) ->
                                    switch (method) {
                                        case "read" -> reads.incrementAndGet() == 1 ? read1 : read2;
                                        case "readOwnerLease" ->
                                                CompletableFuture.completedFuture(
                                                        new ZLinkOwnerLeaseFound(
                                                                new ZLinkLocationOwnerToken(
                                                                        "owner-a", 7),
                                                                NOW.plusSeconds(60),
                                                                NOW));
                                        default -> throw new UnsupportedOperationException(method);
                                    });
            try (var resolver =
                    new ZLinkStoreLocationResolvers(
                            ZLinkRegisteredLocationStores.fromUnified(store),
                            new ZLinkLocationOptions())) {
                // Starter A begins read #1 before Spot creation finishes.
                var starter = resolver.resolveSpot("room-a").toCompletableFuture();
                assertEquals(1, reads.get());

                // Spot is created; joiners B and C arrive while read #1 is still in flight.
                var joinerB = resolver.resolveSpot("room-a").toCompletableFuture();
                var joinerC = resolver.resolveSpot("room-a").toCompletableFuture();
                assertEquals(1, reads.get(), initialKind + ": B and C should join read #1");

                // Read #1 returns Missing / Creating / Closing.
                read1.complete(initialResult);

                var starterRoute = starter.get(30, TimeUnit.SECONDS);
                if (initialKind.equals("closing")) {
                    assertNotNull(starterRoute);
                    assertEquals(
                            ZLinkServiceAuthorityPayloadCodec.State.CLOSING,
                            starterRoute.authorityState());
                } else {
                    assertNull(starterRoute, initialKind + ": starter receives original result");
                }

                // Joiners B and C must re-check with a single coalesced read #2.
                assertEquals(
                        2,
                        reads.get(),
                        initialKind + ": joiners must coalesce into a single re-check read");

                read2.complete(ready);
                assertEquals(4L, joinerB.get(30, TimeUnit.SECONDS).spotGeneration());
                assertEquals(4L, joinerC.get(30, TimeUnit.SECONDS).spotGeneration());
                assertEquals(2, reads.get());
            }
        }
    }

    @Test
    void communicationFailureFallsBackToStaleAndBackgroundRefreshIsNotJoinable() throws Exception {
        var reads = new AtomicInteger();
        var clockNanos = new AtomicLong(1_000_000_000L);
        var backgroundRead = new CompletableFuture<ZLinkAuthorityReadResult>();
        var backgroundCancellation = new AtomicReference<ZLinkStoreCancellation>();
        var v1 = spotSnapshot(ZLinkServiceAuthorityPayloadCodec.State.READY, 1, NODE_A, "v1");
        var v2 = spotSnapshot(ZLinkServiceAuthorityPayloadCodec.State.READY, 2, NODE_B, "v2");
        var store =
                repository(
                        (method, args) ->
                                switch (method) {
                                    case "read" -> {
                                        int n = reads.incrementAndGet();
                                        if (n == 1) {
                                            yield CompletableFuture.completedFuture(v1);
                                        }
                                        if (n == 2) {
                                            yield CompletableFuture.failedFuture(
                                                    new StoreDownException("etcd down"));
                                        }
                                        backgroundCancellation.set(
                                                (ZLinkStoreCancellation) args[1]);
                                        yield backgroundRead;
                                    }
                                    case "readOwnerLease" ->
                                            CompletableFuture.completedFuture(
                                                    new ZLinkOwnerLeaseFound(
                                                            new ZLinkLocationOwnerToken(
                                                                    "owner-a", 7),
                                                            NOW.plusSeconds(60),
                                                            NOW));
                                    default -> throw new UnsupportedOperationException(method);
                                });
        var options = new ZLinkLocationOptions();
        options.setRouteCacheMaxAge(Duration.ofSeconds(10));
        try (var resolver =
                new ZLinkStoreLocationResolvers(
                        ZLinkRegisteredLocationStores.fromUnified(store), options)) {
            resolver.configureRouteCache(
                    Duration.ofSeconds(5), expiresAt -> false, clockNanos::get);

            // Warm cache, then expire.
            assertEquals(
                    1L,
                    resolver.resolveSpot("room-a")
                            .toCompletableFuture()
                            .get(30, TimeUnit.SECONDS)
                            .spotGeneration());
            clockNanos.addAndGet(Duration.ofSeconds(15).toNanos());

            // Read #2 fails with communication failure -> falls back to stale v1.
            var fallback1 =
                    resolver.resolveSpot("room-a").toCompletableFuture().get(30, TimeUnit.SECONDS);
            assertEquals(1L, fallback1.spotGeneration());
            assertEquals(2, reads.get());

            // Before renewInterval elapses, repeated resolves use stale without reading Store.
            clockNanos.addAndGet(Duration.ofSeconds(2).toNanos());
            for (int i = 0; i < 5; i++) {
                assertEquals(
                        1L,
                        resolver.resolveSpot("room-a")
                                .toCompletableFuture()
                                .get(30, TimeUnit.SECONDS)
                                .spotGeneration());
            }
            assertEquals(2, reads.get());

            // After renewInterval elapses, exactly one background refresh starts.
            clockNanos.addAndGet(Duration.ofSeconds(5).toNanos());
            assertEquals(
                    1L,
                    resolver.resolveSpot("room-a")
                            .toCompletableFuture()
                            .get(30, TimeUnit.SECONDS)
                            .spotGeneration());
            assertEquals(3, reads.get());
            assertNotNull(backgroundCancellation.get());
            assertFalse(backgroundCancellation.get().isCancellationRequested());

            // Clear unreachable state via another spot's successful read while backgroundRead is
            // still in flight; foreground resolveSpot("room-a") must NOT join backgroundRead
            // because backgroundRead uses this::isClosed cancellation.
            backgroundRead.complete(v2);
            var recovered =
                    resolver.resolveSpot("room-a").toCompletableFuture().get(30, TimeUnit.SECONDS);
            assertEquals(2L, recovered.spotGeneration());
        }
    }

    @Test
    void foregroundResolveDoesNotJoinBackgroundRefreshWithDifferentCancellation() throws Exception {
        var roomAReads = new AtomicInteger();
        var clockNanos = new AtomicLong(1_000_000_000L);
        var backgroundRead = new CompletableFuture<ZLinkAuthorityReadResult>();
        var foregroundRead = new CompletableFuture<ZLinkAuthorityReadResult>();
        var v1 = spotSnapshot(ZLinkServiceAuthorityPayloadCodec.State.READY, 1, NODE_A, "v1");
        var v2 = spotSnapshot(ZLinkServiceAuthorityPayloadCodec.State.READY, 2, NODE_B, "v2");
        var store =
                repository(
                        (method, args) ->
                                switch (method) {
                                    case "read" -> {
                                        String key = String.valueOf(args[0]);
                                        if (key.contains("room-b")) {
                                            yield CompletableFuture.completedFuture(
                                                    new ZLinkAuthorityMissing(NOW));
                                        }
                                        int n = roomAReads.incrementAndGet();
                                        if (n == 1) {
                                            yield CompletableFuture.completedFuture(v1);
                                        }
                                        if (n == 2) {
                                            yield CompletableFuture.failedFuture(
                                                    new StoreDownException("etcd down"));
                                        }
                                        yield n == 3 ? backgroundRead : foregroundRead;
                                    }
                                    case "readOwnerLease" ->
                                            CompletableFuture.completedFuture(
                                                    new ZLinkOwnerLeaseFound(
                                                            new ZLinkLocationOwnerToken(
                                                                    "owner-a", 7),
                                                            NOW.plusSeconds(60),
                                                            NOW));
                                    default -> throw new UnsupportedOperationException(method);
                                });
        var options = new ZLinkLocationOptions();
        options.setRouteCacheMaxAge(Duration.ofSeconds(10));
        try (var resolver =
                new ZLinkStoreLocationResolvers(
                        ZLinkRegisteredLocationStores.fromUnified(store), options)) {
            resolver.configureRouteCache(
                    Duration.ofSeconds(5), expiresAt -> false, clockNanos::get);

            // Warm cache, expire, fail once to mark Store unreachable.
            resolver.resolveSpot("room-a").toCompletableFuture().get(30, TimeUnit.SECONDS);
            clockNanos.addAndGet(Duration.ofSeconds(15).toNanos());
            resolver.resolveSpot("room-a").toCompletableFuture().get(30, TimeUnit.SECONDS);
            assertEquals(2, roomAReads.get());

            // Advance past renewInterval so background refresh (#3, with this::isClosed) starts.
            clockNanos.addAndGet(Duration.ofSeconds(6).toNanos());
            resolver.resolveSpot("room-a").toCompletableFuture().get(30, TimeUnit.SECONDS);
            assertEquals(3, roomAReads.get());

            // Another key's read succeeds, clearing unreachable state while backgroundRead is in
            // flight.
            assertNull(
                    resolver.resolveSpot("room-b").toCompletableFuture().get(30, TimeUnit.SECONDS));

            // Foreground resolveSpot("room-a") must start its own read (#4), not join #3.
            var fg = resolver.resolveSpot("room-a").toCompletableFuture();
            assertEquals(
                    4,
                    roomAReads.get(),
                    "foreground resolve must not join background refresh with different cancellation");

            foregroundRead.complete(v2);
            assertEquals(2L, fg.get(30, TimeUnit.SECONDS).spotGeneration());
            backgroundRead.complete(v1);
        }
    }

    @Test
    void routeCacheMaxAgeZeroPreservesDirectUncachedReads() throws Exception {
        var reads = new AtomicInteger();
        var v1 = spotSnapshot(ZLinkServiceAuthorityPayloadCodec.State.READY, 1, NODE_A, "v1");
        var store =
                repository(
                        (method, args) ->
                                switch (method) {
                                    case "read" -> {
                                        reads.incrementAndGet();
                                        yield CompletableFuture.completedFuture(v1);
                                    }
                                    case "readOwnerLease" ->
                                            CompletableFuture.completedFuture(
                                                    new ZLinkOwnerLeaseFound(
                                                            new ZLinkLocationOwnerToken(
                                                                    "owner-a", 7),
                                                            NOW.plusSeconds(60),
                                                            NOW));
                                    default -> throw new UnsupportedOperationException(method);
                                });
        var options = new ZLinkLocationOptions();
        options.setRouteCacheMaxAge(Duration.ZERO);
        try (var resolver =
                new ZLinkStoreLocationResolvers(
                        ZLinkRegisteredLocationStores.fromUnified(store), options)) {
            assertEquals(
                    1L,
                    resolver.resolveSpot("room-a")
                            .toCompletableFuture()
                            .get(30, TimeUnit.SECONDS)
                            .spotGeneration());
            assertEquals(
                    1L,
                    resolver.resolveSpot("room-a")
                            .toCompletableFuture()
                            .get(30, TimeUnit.SECONDS)
                            .spotGeneration());
            assertEquals(2, reads.get());
        }
    }

    @Test
    void spotHandleResolverResolveBySpotIdPerformsSingleStoreReadOnCacheMiss() throws Exception {
        var reads = new AtomicInteger();
        var v1 = spotSnapshot(ZLinkServiceAuthorityPayloadCodec.State.READY, 1, NODE_A, "v1");
        var store =
                repository(
                        (method, args) ->
                                switch (method) {
                                    case "read" -> {
                                        reads.incrementAndGet();
                                        yield CompletableFuture.completedFuture(v1);
                                    }
                                    case "readOwnerLease" ->
                                            CompletableFuture.completedFuture(
                                                    new ZLinkOwnerLeaseFound(
                                                            new ZLinkLocationOwnerToken(
                                                                    "owner-a", 7),
                                                            NOW.plusSeconds(60),
                                                            NOW));
                                    default -> throw new UnsupportedOperationException(method);
                                });
        var options = new ZLinkLocationOptions();
        options.setRouteCacheMaxAge(Duration.ZERO);
        try (var resolvers =
                new ZLinkStoreLocationResolvers(
                        ZLinkRegisteredLocationStores.fromUnified(store), options)) {
            var addresses =
                    new ZLinkStoreLocationResolvers.AddressResolvers(List.of("game"), resolvers);
            var handleResolver = new ZLinkStoreSpotHandleResolver(addresses);
            var resolved =
                    handleResolver
                            .resolve("room-a")
                            .toCompletableFuture()
                            .get(30, TimeUnit.SECONDS);
            assertTrue(resolved.isPresent());
            assertEquals(NODE_A, resolved.get().targetNodeRid());
            assertEquals(
                    1,
                    reads.get(),
                    "ZLinkStoreSpotHandleResolver.resolve(String) must resolve in a single lookup");
        }
    }

    @Test
    void spotRouteCacheAgeIsMeasuredFromReadStartNotReadEnd() throws Exception {
        var reads = new AtomicInteger();
        var gatedFirstRead = new CompletableFuture<ZLinkAuthorityReadResult>();
        var clockNanos = new AtomicLong(1_000_000_000L);
        var v1 = spotSnapshot(ZLinkServiceAuthorityPayloadCodec.State.READY, 1, NODE_A, "v1");
        var v2 = spotSnapshot(ZLinkServiceAuthorityPayloadCodec.State.READY, 2, NODE_B, "v2");
        var store =
                repository(
                        (method, args) ->
                                switch (method) {
                                    case "read" -> {
                                        int n = reads.incrementAndGet();
                                        yield n == 1
                                                ? gatedFirstRead
                                                : CompletableFuture.completedFuture(v2);
                                    }
                                    case "readOwnerLease" ->
                                            CompletableFuture.completedFuture(
                                                    new ZLinkOwnerLeaseFound(
                                                            new ZLinkLocationOwnerToken(
                                                                    "owner-a", 7),
                                                            NOW.plusSeconds(60),
                                                            NOW));
                                    default -> throw new UnsupportedOperationException(method);
                                });
        var options = new ZLinkLocationOptions();
        options.setRouteCacheMaxAge(Duration.ofSeconds(15));
        try (var resolver =
                new ZLinkStoreLocationResolvers(
                        ZLinkRegisteredLocationStores.fromUnified(store), options)) {
            resolver.configureRouteCache(
                    Duration.ofSeconds(5), expiresAt -> false, clockNanos::get);

            // Read starts at t=0 and takes 10s before completing.
            var first = resolver.resolveSpot("room-a").toCompletableFuture();
            assertEquals(1, reads.get());
            clockNanos.addAndGet(Duration.ofSeconds(10).toNanos());
            gatedFirstRead.complete(v1);
            assertEquals(1L, first.get(30, TimeUnit.SECONDS).spotGeneration());

            // At t=14s from start (4s after completion): still fresh cache hit.
            clockNanos.addAndGet(Duration.ofSeconds(4).toNanos());
            assertEquals(
                    1L,
                    resolver.resolveSpot("room-a")
                            .toCompletableFuture()
                            .get(30, TimeUnit.SECONDS)
                            .spotGeneration());
            assertEquals(1, reads.get());

            // At t=15s from start (5s after completion): expired, must re-read from Store.
            clockNanos.addAndGet(Duration.ofSeconds(1).toNanos());
            assertEquals(
                    2L,
                    resolver.resolveSpot("room-a")
                            .toCompletableFuture()
                            .get(30, TimeUnit.SECONDS)
                            .spotGeneration());
            assertEquals(2, reads.get());
        }
    }

    @Test
    void expiredInFlightSpotReadIsNotJoinedAfterRouteCacheMaxAge() throws Exception {
        var reads = new AtomicInteger();
        var slowFirstRead = new CompletableFuture<ZLinkAuthorityReadResult>();
        var clockNanos = new AtomicLong(1_000_000_000L);
        var v1 = spotSnapshot(ZLinkServiceAuthorityPayloadCodec.State.READY, 1, NODE_A, "v1");
        var v2 = spotSnapshot(ZLinkServiceAuthorityPayloadCodec.State.READY, 2, NODE_B, "v2");
        var store =
                repository(
                        (method, args) ->
                                switch (method) {
                                    case "read" -> {
                                        int n = reads.incrementAndGet();
                                        yield n == 1
                                                ? slowFirstRead
                                                : CompletableFuture.completedFuture(v2);
                                    }
                                    case "readOwnerLease" ->
                                            CompletableFuture.completedFuture(
                                                    new ZLinkOwnerLeaseFound(
                                                            new ZLinkLocationOwnerToken(
                                                                    "owner-a", 7),
                                                            NOW.plusSeconds(60),
                                                            NOW));
                                    default -> throw new UnsupportedOperationException(method);
                                });
        var options = new ZLinkLocationOptions();
        options.setRouteCacheMaxAge(Duration.ofSeconds(15));
        try (var resolver =
                new ZLinkStoreLocationResolvers(
                        ZLinkRegisteredLocationStores.fromUnified(store), options)) {
            resolver.configureRouteCache(
                    Duration.ofSeconds(5), expiresAt -> false, clockNanos::get);

            // Slow read B starts at t=0 and stays in flight past routeCacheMaxAge.
            var slow = resolver.resolveSpot("room-a").toCompletableFuture();
            assertEquals(1, reads.get());

            clockNanos.addAndGet(Duration.ofSeconds(15).toNanos());

            // Caller A must not join B because B is at least routeCacheMaxAge old.
            var fresh =
                    resolver.resolveSpot("room-a").toCompletableFuture().get(30, TimeUnit.SECONDS);
            assertEquals(2L, fresh.spotGeneration());
            assertEquals(NODE_B, fresh.nodeRid());
            assertEquals(2, reads.get());

            // Completing slow read B afterwards must not clobber A's fresher cached route.
            slowFirstRead.complete(v1);
            assertEquals(1L, slow.get(30, TimeUnit.SECONDS).spotGeneration());
            assertEquals(
                    2L,
                    resolver.resolveSpot("room-a")
                            .toCompletableFuture()
                            .get(30, TimeUnit.SECONDS)
                            .spotGeneration());
            assertEquals(2, reads.get());
        }
    }

    @Test
    void actorRouteCacheAgeIsMeasuredFromReadStartNotReadEnd() throws Exception {
        var reads = new AtomicInteger();
        var gatedFirstRead = new CompletableFuture<ZLinkAuthorityReadResult>();
        var clockNanos = new AtomicLong(1_000_000_000L);
        var v1 = actorSnapshot("actor-a", 1, NODE_A, "v1");
        var v2 = actorSnapshot("actor-a", 2, NODE_B, "v2");
        var store =
                repository(
                        (method, args) ->
                                switch (method) {
                                    case "read" -> {
                                        int n = reads.incrementAndGet();
                                        if (n == 1) {
                                            yield gatedFirstRead;
                                        }
                                        if (n == 2) {
                                            yield CompletableFuture.failedFuture(
                                                    new StoreDownException("store outage"));
                                        }
                                        yield CompletableFuture.completedFuture(v2);
                                    }
                                    case "readOwnerLease" ->
                                            CompletableFuture.completedFuture(
                                                    new ZLinkOwnerLeaseFound(
                                                            new ZLinkLocationOwnerToken(
                                                                    "owner-a", 7),
                                                            NOW.plusSeconds(60),
                                                            NOW));
                                    default -> throw new UnsupportedOperationException(method);
                                });
        var options = new ZLinkLocationOptions();
        options.setRouteCacheMaxAge(Duration.ofSeconds(15));
        try (var resolver =
                new ZLinkStoreLocationResolvers(
                        ZLinkRegisteredLocationStores.fromUnified(store), options)) {
            resolver.configureRouteCache(
                    Duration.ofSeconds(5), expiresAt -> false, clockNanos::get);

            // Read starts at t=0 and takes 10s before completing.
            var first = resolver.resolveActor("actor-a").toCompletableFuture();
            assertEquals(1, reads.get());
            clockNanos.addAndGet(Duration.ofSeconds(10).toNanos());
            gatedFirstRead.complete(v1);
            assertEquals(NODE_A, first.get(30, TimeUnit.SECONDS).nodeRid());

            // At t=14s from start (4s after completion): still fresh cache hit.
            clockNanos.addAndGet(Duration.ofSeconds(4).toNanos());
            assertEquals(
                    NODE_A,
                    resolver.resolveActor("actor-a")
                            .toCompletableFuture()
                            .get(30, TimeUnit.SECONDS)
                            .nodeRid());
            assertEquals(1, reads.get());

            // At t=15s from start (5s after completion): expired, attempts Store read;
            // on Store communication failure, retains stale entry while lease is live.
            clockNanos.addAndGet(Duration.ofSeconds(1).toNanos());
            assertEquals(
                    NODE_A,
                    resolver.resolveActor("actor-a")
                            .toCompletableFuture()
                            .get(30, TimeUnit.SECONDS)
                            .nodeRid());
            assertEquals(2, reads.get());

            // After Store recovers (past renewInterval), refresh succeeds with v2.
            clockNanos.addAndGet(Duration.ofSeconds(6).toNanos());
            resolver.resolveActor("actor-a").toCompletableFuture().get(30, TimeUnit.SECONDS);
            assertEquals(
                    NODE_B,
                    resolver.resolveActor("actor-a")
                            .toCompletableFuture()
                            .get(30, TimeUnit.SECONDS)
                            .nodeRid());
        }
    }

    private static ZLinkAuthoritySnapshot actorSnapshot(
            String actorId, long objectGeneration, RoutingId nodeRid, String storeVersion) {
        byte[] payload =
                new ZLinkActorAuthorityPayloadCodec()
                        .encode(
                                ZLinkActorAuthorityPayloadCodec.State.READY,
                                "Player",
                                actorId,
                                "entry-1",
                                1L,
                                ZLinkSpotKind.ENTRY.value(),
                                "owner-a",
                                7L,
                                "game",
                                nodeRid,
                                13L);
        return authoritySnapshot(
                storeVersion,
                payload,
                objectGeneration,
                11L,
                "owner-a",
                7L,
                new ZLinkPlacementAllocation(
                        ZLinkPlacementAllocationState.ACTIVE,
                        ZLinkPlacementObjectKind.ACTOR,
                        "Player",
                        new ZLinkMeshNodeDescriptorKey("game", nodeRid),
                        13L,
                        ZLinkPlacementCapacityBundle.actor(1)),
                Optional.empty(),
                NOW);
    }

    private static ZLinkAuthoritySnapshot spotSnapshot(
            ZLinkServiceAuthorityPayloadCodec.State state,
            long spotGeneration,
            RoutingId nodeRid,
            String storeVersion) {
        byte[] payload =
                new ZLinkServiceAuthorityPayloadCodec()
                        .encodeUser(
                                state, "RoomSpot", "room-a", "owner-a", 7L, "game", nodeRid, 13L);
        return authoritySnapshot(
                storeVersion,
                payload,
                spotGeneration,
                11L,
                "owner-a",
                7L,
                new ZLinkPlacementAllocation(
                        ZLinkPlacementAllocationState.ACTIVE,
                        ZLinkPlacementObjectKind.USER_SPOT,
                        "RoomSpot",
                        new ZLinkMeshNodeDescriptorKey("game", nodeRid),
                        13L,
                        ZLinkPlacementCapacityBundle.spot(
                                ZLinkPlacementObjectKind.USER_SPOT, "RoomSpot", 1)),
                Optional.empty(),
                NOW);
    }

    private static ZLinkLocationRepository repository(
            java.util.function.BiFunction<String, Object[], Object> handler) {
        return (ZLinkLocationRepository)
                Proxy.newProxyInstance(
                        ZLinkStoreLocationResolversSpotSingleFlightTest.class.getClassLoader(),
                        new Class<?>[] {ZLinkLocationRepository.class},
                        (proxy, method, args) -> handler.apply(method.getName(), args));
    }
}
