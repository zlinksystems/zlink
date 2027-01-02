/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locations.ZLinkActivationConcurrency;
import systems.zlink.framework.locations.ZLinkCapacityUsage;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.locations.ZLinkPlacementCapacity;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode.PeerAuthorityFence;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseMissing;
import systems.zlink.framework.runtime.locations.ZLinkOwnerLeaseReadOrder.ReadIdentity;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Verifies graceful owner lease release retention and discard rules (Location runtime §4.1, §12).
 */
final class ZLinkGracefulOwnerLeaseReleaseTest {
    private static final String MESH = "mesh";
    private static final Instant T0 = Instant.parse("2027-01-02T00:00:00Z");

    private static ZLinkMeshNodeDescriptor descriptor(
            RoutingId rid, long lifecycle, String ownerId, long leaseGen) {
        return new ZLinkMeshNodeDescriptor(
                MESH,
                rid,
                lifecycle,
                1L,
                "tcp://127.0.0.1:9001",
                Map.of("events", 100),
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
                "plaintext",
                ownerId,
                leaseGen,
                T0);
    }

    private static void seedVerified(
            ZLinkMeshPeerAuthorityResolver resolver,
            ZLinkMeshNodeDescriptor desc,
            Instant now,
            Instant expiresAt) {
        ReadIdentity dId = ZLinkOwnerLeaseReadOrder.begin(resolver.storeEpoch());
        resolver.observeDescriptors(MESH, dId, List.of(desc), (rid, gen) -> true);
        ReadIdentity lId = ZLinkOwnerLeaseReadOrder.begin(resolver.storeEpoch());
        resolver.onOwnerLeaseRead(
                desc.ownerId(),
                lId,
                new ZLinkOwnerLeaseFound(
                        new ZLinkLocationOwnerToken(desc.ownerId(), desc.leaseGeneration()),
                        expiresAt,
                        now));
    }

    @Test
    void gracefulLeaseReleaseExcludesTargetImmediatelyAndKeepsInboundSource() throws Exception {
        RoutingId rid = RoutingId.from("peer-graceful");
        var store = new ZLinkInMemoryLocationRepository(Clock.fixed(T0, ZoneOffset.UTC));
        var now = new AtomicReference<>(T0);
        var retains = new AtomicBoolean(true);
        var resolver =
                new ZLinkMeshPeerAuthorityResolver(
                        store, expiresAt -> !now.get().isBefore(expiresAt));
        resolver.bindRouteRetention(MESH, (r, g) -> retains.get() && r.equals(rid) && g == 1L);

        var desc = descriptor(rid, 1L, "owner-1", 1L);
        seedVerified(resolver, desc, T0, T0.plusSeconds(60));
        assertFalse(resolver.excludesChannelTarget(MESH, rid, 1L));
        assertEquals(
                Optional.of(new PeerAuthorityFence(rid, 1L, "owner-1", 1L)),
                resolver.resolve(MESH, rid, 1L).toCompletableFuture().get(5, TimeUnit.SECONDS));

        // Exact read returns Missing with storeNow < expiresAt -> graceful release.
        resolver.onOwnerLeaseRead(
                "owner-1",
                ZLinkOwnerLeaseReadOrder.begin(resolver.storeEpoch()),
                new ZLinkOwnerLeaseMissing(T0.plusSeconds(5)));

        // Excluded as new channel target immediately, but still usable for inbound source.
        assertTrue(resolver.excludesChannelTarget(MESH, rid, 1L));
        assertEquals(
                Optional.of(new PeerAuthorityFence(rid, 1L, "owner-1", 1L)),
                resolver.resolve(MESH, rid, 1L).toCompletableFuture().get(5, TimeUnit.SECONDS));

        // Discarding the ended admission drops the graceful-release value.
        retains.set(false);
        resolver.onEndedAdmissionRemoved(MESH, rid, 1L);
        assertEquals(
                Optional.empty(),
                resolver.resolve(MESH, rid, 1L).toCompletableFuture().get(5, TimeUnit.SECONDS));
    }

    @Test
    void missingWithoutRetainedRouteDiscardsImmediatelyAndLateMissingDoesNotRevive()
            throws Exception {
        RoutingId rid = RoutingId.from("peer-no-route");
        var store = new ZLinkInMemoryLocationRepository(Clock.fixed(T0, ZoneOffset.UTC));
        var retains = new AtomicBoolean(false);
        var resolver = new ZLinkMeshPeerAuthorityResolver(store, expiresAt -> false);
        resolver.bindRouteRetention(MESH, (r, g) -> retains.get());

        var desc = descriptor(rid, 1L, "owner-2", 1L);
        seedVerified(resolver, desc, T0, T0.plusSeconds(60));

        // Without a retained route, Missing does not enter graceful release.
        resolver.onOwnerLeaseRead(
                "owner-2",
                ZLinkOwnerLeaseReadOrder.begin(resolver.storeEpoch()),
                new ZLinkOwnerLeaseMissing(T0.plusSeconds(5)));

        retains.set(true);
        assertEquals(
                Optional.empty(),
                resolver.resolve(MESH, rid, 1L).toCompletableFuture().get(5, TimeUnit.SECONDS));

        // Late Missing after discard must not revive the value.
        resolver.onOwnerLeaseRead(
                "owner-2",
                ZLinkOwnerLeaseReadOrder.begin(resolver.storeEpoch()),
                new ZLinkOwnerLeaseMissing(T0.plusSeconds(10)));
        assertEquals(
                Optional.empty(),
                resolver.resolve(MESH, rid, 1L).toCompletableFuture().get(5, TimeUnit.SECONDS));
    }

    @Test
    void nonGracefulPeerEndedAdmissionRemovalKeepsRememberedOwner() throws Exception {
        RoutingId rid = RoutingId.from("peer-non-graceful");
        var store = new ZLinkInMemoryLocationRepository(Clock.fixed(T0, ZoneOffset.UTC));
        var resolver = new ZLinkMeshPeerAuthorityResolver(store, expiresAt -> false);
        resolver.bindRouteRetention(MESH, (r, g) -> true);

        var desc = descriptor(rid, 1L, "owner-3", 1L);
        seedVerified(resolver, desc, T0, T0.plusSeconds(60));

        // Ended admission removed (e.g. same-generation re-admission) without graceful release.
        resolver.onEndedAdmissionRemoved(MESH, rid, 1L);

        assertFalse(resolver.excludesChannelTarget(MESH, rid, 1L));
        assertEquals(
                Optional.of(new PeerAuthorityFence(rid, 1L, "owner-3", 1L)),
                resolver.resolve(MESH, rid, 1L).toCompletableFuture().get(5, TimeUnit.SECONDS));
    }

    @Test
    void gracefulLeaseReleaseDiscardsOnExpiryDifferentTokenStoreReplacementAndNonGracefulMissing()
            throws Exception {
        RoutingId rid = RoutingId.from("peer-discard");
        var store = new ZLinkInMemoryLocationRepository(Clock.fixed(T0, ZoneOffset.UTC));
        var now = new AtomicReference<>(T0);
        var resolver =
                new ZLinkMeshPeerAuthorityResolver(
                        store, expiresAt -> !now.get().isBefore(expiresAt));
        resolver.bindRouteRetention(MESH, (r, g) -> true);

        var desc = descriptor(rid, 1L, "owner-4", 1L);

        // 1. Confirmed store time reaches ExpiresAt -> discarded.
        seedVerified(resolver, desc, T0, T0.plusSeconds(60));
        resolver.onOwnerLeaseRead(
                "owner-4",
                ZLinkOwnerLeaseReadOrder.begin(resolver.storeEpoch()),
                new ZLinkOwnerLeaseMissing(T0.plusSeconds(10)));
        now.set(T0.plusSeconds(60));
        assertEquals(
                Optional.empty(),
                resolver.resolve(MESH, rid, 1L).toCompletableFuture().get(5, TimeUnit.SECONDS));
        now.set(T0);

        // 2. Different token observed -> discarded.
        seedVerified(resolver, desc, T0, T0.plusSeconds(60));
        resolver.onOwnerLeaseRead(
                "owner-4",
                ZLinkOwnerLeaseReadOrder.begin(resolver.storeEpoch()),
                new ZLinkOwnerLeaseMissing(T0.plusSeconds(10)));
        resolver.onOwnerLeaseRead(
                "owner-4",
                ZLinkOwnerLeaseReadOrder.begin(resolver.storeEpoch()),
                new ZLinkOwnerLeaseFound(
                        new ZLinkLocationOwnerToken("owner-4", 2L),
                        T0.plusSeconds(120),
                        T0.plusSeconds(15)));
        assertEquals(
                Optional.empty(),
                resolver.resolve(MESH, rid, 1L).toCompletableFuture().get(5, TimeUnit.SECONDS));

        // 3. Store replaced -> discarded.
        seedVerified(resolver, desc, T0, T0.plusSeconds(60));
        resolver.onOwnerLeaseRead(
                "owner-4",
                ZLinkOwnerLeaseReadOrder.begin(resolver.storeEpoch()),
                new ZLinkOwnerLeaseMissing(T0.plusSeconds(10)));
        resolver.storeReplaced();
        assertEquals(
                Optional.empty(),
                resolver.resolve(MESH, rid, 1L).toCompletableFuture().get(5, TimeUnit.SECONDS));

        // 4. Missing with storeNow >= expiresAt -> discarded immediately.
        seedVerified(resolver, desc, T0, T0.plusSeconds(60));
        resolver.onOwnerLeaseRead(
                "owner-4",
                ZLinkOwnerLeaseReadOrder.begin(resolver.storeEpoch()),
                new ZLinkOwnerLeaseMissing(T0.plusSeconds(60)));
        assertEquals(
                Optional.empty(),
                resolver.resolve(MESH, rid, 1L).toCompletableFuture().get(5, TimeUnit.SECONDS));
    }

    @Test
    void nonGracefulResolveSkipsRouteRetentionOnFastAndLockedPaths() throws Exception {
        RoutingId rid = RoutingId.from("peer-normal-fast");
        var store = new ZLinkInMemoryLocationRepository(Clock.fixed(T0, ZoneOffset.UTC));
        var resolver = new ZLinkMeshPeerAuthorityResolver(store, expiresAt -> false);
        var checks = new java.util.concurrent.atomic.AtomicInteger();
        resolver.bindRouteRetention(
                MESH,
                (r, g) -> {
                    checks.incrementAndGet();
                    return false;
                });

        var desc = descriptor(rid, 1L, "owner-normal", 1L);
        seedVerified(resolver, desc, T0, T0.plusSeconds(60));

        assertEquals(
                Optional.of(new PeerAuthorityFence(rid, 1L, "owner-normal", 1L)),
                resolver.resolve(MESH, rid, 1L).toCompletableFuture().get(5, TimeUnit.SECONDS));
        assertEquals(0, checks.get());
    }

    @Test
    void inMemoryStorePreservesStoreNowOnMissingLease() throws Exception {
        var store = new ZLinkInMemoryLocationRepository(Clock.fixed(T0, ZoneOffset.UTC));
        var result =
                store.readOwnerLease("absent-owner").toCompletableFuture().get(5, TimeUnit.SECONDS);
        var missing = assertInstanceOf(ZLinkOwnerLeaseMissing.class, result);
        assertEquals(T0, missing.storeNow());
    }
}
