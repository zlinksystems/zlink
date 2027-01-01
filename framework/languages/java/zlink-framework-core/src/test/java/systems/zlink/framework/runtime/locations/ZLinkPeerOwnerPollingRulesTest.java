/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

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
import systems.zlink.framework.spots.ZLinkSpotKind;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Deterministic tests exercising the {@code listPeers} notification path for overlapping peer owner
 * validations, Store replacement, connected-peer retention, route cache recovery, and waiter
 * completion.
 */
final class ZLinkPeerOwnerPollingRulesTest {
    private static final String MESH = "mesh";
    private static final Instant T0 = Instant.parse("2026-12-26T00:00:00Z");

    @Test
    void ownerObservationRevision() {
        var rid = RoutingId.from("revision");
        var first = descriptor(rid, 1, "owner", 1);
        var next = descriptor(rid, 1, "owner", 2);
        var store = new ControlledStore(List.of(first), "owner", 1, T0, T0.plusSeconds(30));
        var fixture = new Fixture(store, new AtomicReference<>(T0), (id, gen) -> true);
        var resolver = fixture.peerResolver;
        fixture.listPeers().join();
        var leaseRead = ZLinkOwnerLeaseReadOrder.begin(resolver.storeEpoch());
        resolver.observeDescriptors(
                MESH,
                ZLinkOwnerLeaseReadOrder.begin(resolver.storeEpoch()),
                List.of(first),
                (id, gen) -> true);
        resolver.onOwnerLeaseRead("owner", leaseRead, new ZLinkOwnerLeaseMissing());
        assertTrue(resolver.excludesChannelTarget(MESH, rid, 1));
        var pending = ZLinkOwnerLeaseReadOrder.begin(resolver.storeEpoch());
        resolver.observeDescriptors(
                MESH,
                ZLinkOwnerLeaseReadOrder.begin(resolver.storeEpoch()),
                List.of(next),
                (id, gen) -> true);
        resolver.onOwnerLeaseRead(
                "owner",
                pending,
                new ZLinkOwnerLeaseFound(
                        new ZLinkLocationOwnerToken("owner", 1), T0.plusSeconds(60), T0));
        assertFalse(resolver.excludesChannelTarget(MESH, rid, 1));
        resolver.onOwnerLeaseRead(
                "owner",
                ZLinkOwnerLeaseReadOrder.begin(resolver.storeEpoch()),
                new ZLinkOwnerLeaseMissing());
        assertTrue(resolver.excludesChannelTarget(MESH, rid, 1));
    }

    @Test
    void placementAndDiscoveryObservations() {
        var rid = RoutingId.from("placement");
        var row = descriptor(rid, 1, "owner", 1);
        var store = new ControlledStore(List.of(row), "owner", 1, T0, T0.plusSeconds(30));
        var fixture = new Fixture(store, new AtomicReference<>(T0), (id, gen) -> true);
        fixture.listPeers().join();
        store.descriptors.set(List.of());
        fixture.resolvers
                .scanPeers(ZLinkAutoConnectType.ROUTE_MESH, MESH, null, () -> false)
                .toCompletableFuture()
                .join();
        fixture.resolvers
                .listPeers(ZLinkAutoConnectType.ROUTE_MESH, MESH, ZLinkLocationRole.ROUTER)
                .toCompletableFuture()
                .join();
        assertFalse(fixture.peerResolver.excludesChannelTarget(MESH, rid, 1));
        fixture.listPeers().join();
        assertTrue(fixture.peerResolver.excludesChannelTarget(MESH, rid, 1));
    }

    @Test
    void automaticSelectionObservation() {
        var rows =
                java.util.stream.IntStream.range(0, 1000)
                        .mapToObj(i -> descriptor(RoutingId.from("peer-" + i), 1, "owner", 1))
                        .toList();
        var now = new AtomicReference<>(T0);
        var store = new ControlledStore(rows, "owner", 1, T0, T0.plusSeconds(30));
        var connected = new AtomicBoolean(true);
        var fixture = new Fixture(store, now, (rid, gen) -> connected.get());
        var resolver = fixture.peerResolver;
        fixture.listPeers().join();
        store.resetCounts();
        int lists = store.listCalls.get();
        for (var row : rows) assertFalse(resolver.excludesChannelTarget(MESH, row.rid(), 1));
        assertEquals(0, store.leaseReads.get());
        assertEquals(lists, store.listCalls.get());
        assertEquals(0, store.descriptorReads.get());
        var rid = rows.getFirst().rid();
        var earlier = ZLinkOwnerLeaseReadOrder.begin(resolver.storeEpoch());
        resolver.onOwnerLeaseRead(
                "owner",
                ZLinkOwnerLeaseReadOrder.begin(resolver.storeEpoch()),
                new ZLinkOwnerLeaseMissing());
        assertTrue(resolver.excludesChannelTarget(MESH, rid, 1));
        resolver.onOwnerLeaseRead(
                "owner",
                earlier,
                new ZLinkOwnerLeaseFound(
                        new ZLinkLocationOwnerToken("owner", 1), T0.plusSeconds(60), T0));
        assertTrue(resolver.excludesChannelTarget(MESH, rid, 1));
        assertFalse(resolver.excludesChannelTarget(MESH, rid, 2));
        resolver.onOwnerLeaseRead(
                "owner",
                ZLinkOwnerLeaseReadOrder.begin(resolver.storeEpoch()),
                new ZLinkOwnerLeaseFound(
                        new ZLinkLocationOwnerToken("owner", 2), T0.plusSeconds(30), T0));
        assertTrue(resolver.excludesChannelTarget(MESH, rid, 1));
        fixture.listPeers().join();
        assertFalse(resolver.excludesChannelTarget(MESH, rid, 1));
        store.descriptors.set(List.of());
        fixture.resolvers
                .scanPeers(ZLinkAutoConnectType.ROUTE_MESH, MESH, null, () -> false)
                .toCompletableFuture()
                .join();
        assertFalse(resolver.excludesChannelTarget(MESH, rid, 1));
        now.set(T0.plusSeconds(30));
        assertTrue(resolver.excludesChannelTarget(MESH, rid, 1));
        now.set(T0);
        assertFalse(resolver.excludesChannelTarget(MESH, rid, 1));
        fixture.listPeers().join();
        assertTrue(resolver.excludesChannelTarget(MESH, rid, 1));
        connected.set(false);
        fixture.listPeers().join();
        assertFalse(resolver.excludesChannelTarget(MESH, rid, 1));
    }

    @Test
    void lateDescriptorMissingDoesNotDropNewerVerifiedValue() throws Exception {
        RoutingId peer = RoutingId.from("peer-late-missing");
        var desc = descriptor(peer, 1, "owner-late-missing", 1);
        var holdFind = new CompletableFuture<Void>();
        var findEntered = new CompletableFuture<Void>();
        var confirmed = new AtomicReference<>(T0);
        var store =
                new ControlledStore(List.of(desc), "owner-late-missing", 1, T0, T0.plusSeconds(30));
        store.listGate =
                call -> {
                    if (call == 1) {
                        findEntered.complete(null);
                        return holdFind.thenApply(ignored -> List.of());
                    }
                    return CompletableFuture.completedFuture(List.of(desc));
                };
        var fixture = new Fixture(store, confirmed);

        var waiter = fixture.peerResolver.resolve(MESH, peer, 1).toCompletableFuture();
        findEntered.get(5, TimeUnit.SECONDS);

        fixture.listPeers().get(5, TimeUnit.SECONDS);
        assertEquals(
                Optional.of(new PeerAuthorityFence(peer, 1, "owner-late-missing", 1)),
                waiter.get(5, TimeUnit.SECONDS));

        holdFind.complete(null);
        store.fail.set(true);
        store.resetCounts();
        assertEquals(
                Optional.of(new PeerAuthorityFence(peer, 1, "owner-late-missing", 1)),
                fixture.peerResolver
                        .resolve(MESH, peer, 1)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS));
        assertEquals(0, store.leaseReads.get());
    }

    @Test
    void lateOldDescriptorDoesNotOverrideNewerVerifiedToken() throws Exception {
        RoutingId peer = RoutingId.from("peer-late-old");
        var descA = descriptor(peer, 1, "owner-late-old", 1);
        var descB = descriptor(peer, 1, "owner-late-old", 2);
        var holdFind = new CompletableFuture<Void>();
        var findEntered = new CompletableFuture<Void>();
        var holdLeaseB = new CompletableFuture<Void>();
        var leaseBEntered = new CompletableFuture<Void>();
        var listCount = new AtomicInteger();
        var confirmed = new AtomicReference<>(T0);
        var store =
                new ControlledStore(List.of(descA), "owner-late-old", 1, T0, T0.plusSeconds(30));
        store.listGate =
                call -> {
                    if (call == 1) {
                        findEntered.complete(null);
                        return holdFind.thenApply(ignored -> List.of(descA));
                    }
                    return CompletableFuture.completedFuture(List.of(descB));
                };
        store.leaseGate =
                ownerId -> {
                    if (listCount.incrementAndGet() == 1) {
                        leaseBEntered.complete(null);
                        return holdLeaseB;
                    }
                    return CompletableFuture.completedFuture(null);
                };
        var fixture = new Fixture(store, confirmed);

        var waiter = fixture.peerResolver.resolve(MESH, peer, 1).toCompletableFuture();
        findEntered.get(5, TimeUnit.SECONDS);

        store.tokens.put("owner-late-old", new ZLinkLocationOwnerToken("owner-late-old", 2));
        var scan = fixture.listPeers();
        leaseBEntered.get(5, TimeUnit.SECONDS);
        holdLeaseB.complete(null);
        scan.get(5, TimeUnit.SECONDS);

        holdFind.complete(null);
        assertEquals(
                Optional.of(new PeerAuthorityFence(peer, 1, "owner-late-old", 2)),
                waiter.get(5, TimeUnit.SECONDS));
        store.fail.set(true);
        assertEquals(
                Optional.of(new PeerAuthorityFence(peer, 1, "owner-late-old", 2)),
                fixture.peerResolver
                        .resolve(MESH, peer, 1)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS));
    }

    @Test
    void pollingCompletionDetachesWaiterBeforeNewTokenDescriptorArrives() throws Exception {
        RoutingId peer = RoutingId.from("peer-detach-waiter");
        var descA = descriptor(peer, 1, "owner-detach", 1);
        var descB = descriptor(peer, 1, "owner-detach", 2);
        var holdFind = new CompletableFuture<Void>();
        var findEntered = new CompletableFuture<Void>();
        var holdLeaseB = new CompletableFuture<Void>();
        var leaseBEntered = new CompletableFuture<Void>();
        var leaseCall = new AtomicInteger();
        var listCall = new AtomicInteger();
        var store = new ControlledStore(List.of(descA), "owner-detach", 1, T0, T0.plusSeconds(30));
        store.listGate =
                call -> {
                    int n = listCall.incrementAndGet();
                    if (n == 1) {
                        findEntered.complete(null);
                        return holdFind.thenApply(ignored -> List.of(descA));
                    }
                    return CompletableFuture.completedFuture(
                            n == 2 ? List.of(descA) : List.of(descB));
                };
        store.leaseGate =
                ownerId -> {
                    if (leaseCall.incrementAndGet() == 1) {
                        return CompletableFuture.completedFuture(null);
                    }
                    leaseBEntered.complete(null);
                    return holdLeaseB;
                };
        var fixture = new Fixture(store, new AtomicReference<>(T0));

        var firstWaiter = fixture.peerResolver.resolve(MESH, peer, 1).toCompletableFuture();
        findEntered.get(5, TimeUnit.SECONDS);

        // Polling verifies token 1 and completes firstWaiter while holdFind is still pending.
        fixture.listPeers().get(5, TimeUnit.SECONDS);
        assertEquals(
                Optional.of(new PeerAuthorityFence(peer, 1, "owner-detach", 1)),
                firstWaiter.get(5, TimeUnit.SECONDS));

        // Polling then installs token 2's descriptor while token 2's lease read waits.
        store.tokens.put("owner-detach", new ZLinkLocationOwnerToken("owner-detach", 2));
        var secondScan = fixture.listPeers();
        leaseBEntered.get(5, TimeUnit.SECONDS);

        // A new request during token 2 verification must wait for token 2, not reuse token 1.
        var secondWaiter = fixture.peerResolver.resolve(MESH, peer, 1).toCompletableFuture();
        assertFalse(secondWaiter.isDone(), "new request must not reuse a completed waiter");

        // Late completion of the earlier request must leave the new waiter intact.
        holdFind.complete(null);
        assertFalse(secondWaiter.isDone());

        holdLeaseB.complete(null);
        secondScan.get(5, TimeUnit.SECONDS);
        assertEquals(
                Optional.of(new PeerAuthorityFence(peer, 1, "owner-detach", 2)),
                secondWaiter.get(5, TimeUnit.SECONDS));
    }

    @Test
    void cancelledPollingDoesNotLeaveWaitingResolvePending() throws Exception {
        RoutingId peer = RoutingId.from("peer-cancel-poll");
        var desc = descriptor(peer, 1, "owner-cancel-poll", 1);
        var holdFind = new CompletableFuture<Void>();
        var findEntered = new CompletableFuture<Void>();
        var holdLease = new CompletableFuture<Void>();
        var leaseEntered = new CompletableFuture<Void>();
        var cancelPoll = new AtomicBoolean();
        var store =
                new ControlledStore(List.of(desc), "owner-cancel-poll", 1, T0, T0.plusSeconds(30));
        store.listGate =
                call -> {
                    if (call == 1) {
                        findEntered.complete(null);
                        return holdFind.thenApply(ignored -> List.of(desc));
                    }
                    return CompletableFuture.completedFuture(List.of(desc));
                };
        store.leaseGate =
                ownerId -> {
                    if (leaseEntered.complete(null)) {
                        return holdLease;
                    }
                    return CompletableFuture.completedFuture(null);
                };
        var fixture = new Fixture(store, new AtomicReference<>(T0));

        var waiter = fixture.peerResolver.resolve(MESH, peer, 1).toCompletableFuture();
        findEntered.get(5, TimeUnit.SECONDS);

        var scan = fixture.listPeers(cancelPoll::get);
        leaseEntered.get(5, TimeUnit.SECONDS);
        cancelPoll.set(true);
        holdLease.complete(null);
        assertThrows(ExecutionException.class, () -> scan.get(5, TimeUnit.SECONDS));

        holdFind.complete(null);
        assertEquals(
                Optional.of(new PeerAuthorityFence(peer, 1, "owner-cancel-poll", 1)),
                waiter.get(5, TimeUnit.SECONDS));
    }

    @Test
    void preReplacementListPeersDoesNotApplyToNewStore() throws Exception {
        RoutingId peer = RoutingId.from("peer-pre-list");
        var desc = descriptor(peer, 1, "owner-pre-list", 1);
        var holdList = new CompletableFuture<Void>();
        var listEntered = new CompletableFuture<Void>();
        var store = new ControlledStore(List.of(desc), "owner-pre-list", 1, T0, T0.plusSeconds(30));
        store.listGate =
                call -> {
                    if (call == 1) {
                        listEntered.complete(null);
                        return holdList.thenApply(ignored -> List.of(desc));
                    }
                    return CompletableFuture.completedFuture(List.of());
                };
        var fixture = new Fixture(store, new AtomicReference<>(T0));

        var preScan = fixture.listPeers();
        listEntered.get(5, TimeUnit.SECONDS);

        fixture.peerResolver.storeReplaced();
        holdList.complete(null);
        preScan.get(5, TimeUnit.SECONDS);

        assertEquals(
                Optional.empty(),
                fixture.peerResolver
                        .resolve(MESH, peer, 1)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS));
    }

    @Test
    void preReplacementLeaseReadDoesNotAffectNewStoreEntry() throws Exception {
        RoutingId peer = RoutingId.from("peer-pre-lease");
        var desc = descriptor(peer, 1, "owner-pre-lease", 1);
        var holdOldLease = new CompletableFuture<Void>();
        var oldLeaseEntered = new CompletableFuture<Void>();
        var leaseCall = new AtomicInteger();
        var confirmed = new AtomicReference<>(T0);
        var store =
                new ControlledStore(List.of(desc), "owner-pre-lease", 1, T0, T0.plusSeconds(30));
        store.leaseGate =
                ownerId -> {
                    if (leaseCall.incrementAndGet() == 1) {
                        oldLeaseEntered.complete(null);
                        return holdOldLease;
                    }
                    return CompletableFuture.completedFuture(null);
                };
        var fixture = new Fixture(store, confirmed);

        var preScan = fixture.listPeers();
        oldLeaseEntered.get(5, TimeUnit.SECONDS);

        fixture.peerResolver.storeReplaced();
        assertEquals(
                Optional.of(new PeerAuthorityFence(peer, 1, "owner-pre-lease", 1)),
                fixture.peerResolver
                        .resolve(MESH, peer, 1)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS));

        store.tokens.remove("owner-pre-lease");
        holdOldLease.complete(null);
        preScan.get(5, TimeUnit.SECONDS);

        store.fail.set(true);
        store.resetCounts();
        assertEquals(
                Optional.of(new PeerAuthorityFence(peer, 1, "owner-pre-lease", 1)),
                fixture.peerResolver
                        .resolve(MESH, peer, 1)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS));
        assertEquals(0, store.leaseReads.get());
    }

    @Test
    void resolveRestartsOnNewStoreWhenEntryIsReplacedMidLookup() throws Exception {
        RoutingId peer = RoutingId.from("peer-mid-replace");
        var descOld = descriptor(peer, 1, "owner-old", 1);
        var descNew = descriptor(peer, 1, "owner-new", 2);
        var confirmed = new AtomicReference<>(T0);
        var replacedOnce = new AtomicBoolean();
        var resolverRef = new AtomicReference<ZLinkMeshPeerAuthorityResolver>();
        var store =
                new ControlledStore(
                        List.of(descOld),
                        Map.of(
                                "owner-old", new ZLinkLocationOwnerToken("owner-old", 1),
                                "owner-new", new ZLinkLocationOwnerToken("owner-new", 2)),
                        T0,
                        T0.plusSeconds(10));
        var resolver =
                new ZLinkMeshPeerAuthorityResolver(
                        store.repo,
                        expiresAt -> {
                            boolean expired = !confirmed.get().isBefore(expiresAt);
                            if (expired && replacedOnce.compareAndSet(false, true)) {
                                store.descriptors.set(List.of(descNew));
                                store.expiresAt.set(T0.plusSeconds(30));
                                resolverRef.get().storeReplaced();
                            }
                            return expired;
                        });
        resolverRef.set(resolver);

        assertEquals(
                Optional.of(new PeerAuthorityFence(peer, 1, "owner-old", 1)),
                resolver.resolve(MESH, peer, 1).toCompletableFuture().get(5, TimeUnit.SECONDS));

        // Next resolve observes the old entry, sees it expired, and triggers storeReplaced()
        // before entering synchronized(entry). It must restart against the new Store snapshot.
        confirmed.set(T0.plusSeconds(10));
        assertEquals(
                Optional.of(new PeerAuthorityFence(peer, 1, "owner-new", 2)),
                resolver.resolve(MESH, peer, 1).toCompletableFuture().get(5, TimeUnit.SECONDS));
        assertTrue(replacedOnce.get());
    }

    enum LeaseAnswer {
        MISSING,
        EXPIRED,
        FAILED,
        CANCELLED
    }

    @ParameterizedTest
    @EnumSource(LeaseAnswer.class)
    void aPeerWithoutVerifiedAuthorityIsCheckedAgainOnTheNextRequest(LeaseAnswer answer)
            throws Exception {
        var peer = RoutingId.from("session-owner");
        var store =
                new ControlledStore(
                        List.of(descriptor(peer, 1, "gateway", 1)),
                        "gateway",
                        1,
                        T0,
                        T0.plusSeconds(30));
        var resolver = new Fixture(store, new AtomicReference<>(T0)).peerResolver;
        var entered = new CompletableFuture<Void>();
        var release = new CompletableFuture<Void>();
        store.leaseGate =
                owner -> {
                    entered.complete(null);
                    return release;
                };
        resolver.prefetch(MESH, peer, 1);
        entered.get(5, TimeUnit.SECONDS);
        var pending = resolver.resolve(MESH, peer, 1).toCompletableFuture();
        assertFalse(pending.isDone());
        assertEquals(1, store.leaseReads.get());
        switch (answer) {
            case MISSING -> store.tokens.clear();
            case EXPIRED -> store.expiresAt.set(T0);
            case FAILED -> release.completeExceptionally(new StoreOutage());
            case CANCELLED -> release.cancel(false);
        }
        if (answer == LeaseAnswer.MISSING || answer == LeaseAnswer.EXPIRED) {
            release.complete(null);
            assertEquals(Optional.empty(), pending.get(5, TimeUnit.SECONDS));
        } else {
            assertThrows(
                    java.util.concurrent.ExecutionException.class,
                    () -> pending.get(5, TimeUnit.SECONDS));
        }

        store.tokens.put("gateway", new ZLinkLocationOwnerToken("gateway", 1));
        store.expiresAt.set(T0.plusSeconds(30));
        store.leaseGate = owner -> CompletableFuture.completedFuture(null);
        assertEquals(
                Optional.of(new PeerAuthorityFence(peer, 1, "gateway", 1)),
                resolver.resolve(MESH, peer, 1).toCompletableFuture().get(5, TimeUnit.SECONDS));
        assertEquals(2, store.leaseReads.get());
    }

    @Test
    void storeReplacementCompletesWaiterOffCallerThreadEvenWithoutOldStoreReply() throws Exception {
        RoutingId peer = RoutingId.from("peer-unanswered-old");
        var desc = descriptor(peer, 1, "owner-unanswered", 1);
        var readEntered = new CompletableFuture<Void>();
        var neverReplied = new CompletableFuture<Void>();
        var store =
                new ControlledStore(List.of(desc), "owner-unanswered", 1, T0, T0.plusSeconds(30));
        store.leaseGate =
                ownerId -> {
                    readEntered.complete(null);
                    return neverReplied;
                };
        var fixture = new Fixture(store, new AtomicReference<>(T0));

        var waiter = fixture.peerResolver.resolve(MESH, peer, 1).toCompletableFuture();
        readEntered.get(5, TimeUnit.SECONDS);

        var continuationThread = new CompletableFuture<Thread>();
        waiter.thenRun(() -> continuationThread.complete(Thread.currentThread()));

        Thread callerThread = Thread.currentThread();
        fixture.peerResolver.storeReplaced();

        assertNotSame(callerThread, continuationThread.get(5, TimeUnit.SECONDS));
        assertEquals(Optional.empty(), waiter.get(5, TimeUnit.SECONDS));
    }

    @Test
    void pollingLeaseFailureDoesNotFailWaitingResolve() throws Exception {
        RoutingId peer = RoutingId.from("peer-poll-fail");
        var desc = descriptor(peer, 1, "owner-poll-fail", 1);
        var holdPollLease = new CompletableFuture<Void>();
        var pollLeaseEntered = new CompletableFuture<Void>();
        var holdResolveLease = new CompletableFuture<Void>();
        var resolveLeaseEntered = new CompletableFuture<Void>();
        var leaseCall = new AtomicInteger();
        var confirmed = new AtomicReference<>(T0);
        var store =
                new ControlledStore(List.of(desc), "owner-poll-fail", 1, T0, T0.plusSeconds(10));
        store.leaseGate =
                ownerId -> {
                    int n = leaseCall.incrementAndGet();
                    if (n == 1) {
                        return CompletableFuture.completedFuture(null);
                    }
                    if (n == 2) {
                        pollLeaseEntered.complete(null);
                        return holdPollLease.thenCompose(
                                ignored -> CompletableFuture.failedFuture(new StoreOutage()));
                    }
                    resolveLeaseEntered.complete(null);
                    return holdResolveLease;
                };
        var fixture = new Fixture(store, confirmed);

        assertTrue(
                fixture.peerResolver
                        .resolve(MESH, peer, 1)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS)
                        .isPresent());

        var scan = fixture.listPeers();
        pollLeaseEntered.get(5, TimeUnit.SECONDS);

        confirmed.set(T0.plusSeconds(10));
        store.expiresAt.set(T0.plusSeconds(30));
        var waiter = fixture.peerResolver.resolve(MESH, peer, 1).toCompletableFuture();
        resolveLeaseEntered.get(5, TimeUnit.SECONDS);

        holdPollLease.complete(null);
        assertThrows(ExecutionException.class, () -> scan.get(5, TimeUnit.SECONDS));
        assertFalse(waiter.isDone(), "polling lease failure must not fail waiting resolve");

        holdResolveLease.complete(null);
        assertEquals(
                Optional.of(new PeerAuthorityFence(peer, 1, "owner-poll-fail", 1)),
                waiter.get(5, TimeUnit.SECONDS));
    }

    @Test
    void pollingDifferentTokenPreservesSingleDescriptorRereadForWaitingResolve() throws Exception {
        RoutingId peer = RoutingId.from("peer-diff-token");
        var desc1 = descriptor(peer, 1, "owner-diff-token", 1);
        var desc2 = descriptor(peer, 1, "owner-diff-token", 2);
        var holdPollLease = new CompletableFuture<Void>();
        var pollLeaseEntered = new CompletableFuture<Void>();
        var holdResolveLease = new CompletableFuture<Void>();
        var resolveLeaseEntered = new CompletableFuture<Void>();
        var leaseCall = new AtomicInteger();
        var listCall = new AtomicInteger();
        var confirmed = new AtomicReference<>(T0);
        var store =
                new ControlledStore(List.of(desc1), "owner-diff-token", 1, T0, T0.plusSeconds(10));
        store.listGate =
                call -> {
                    int n = listCall.incrementAndGet();
                    return CompletableFuture.completedFuture(List.of(n <= 2 ? desc1 : desc2));
                };
        store.leaseGate =
                ownerId -> {
                    int n = leaseCall.incrementAndGet();
                    if (n == 1) {
                        return CompletableFuture.completedFuture(null);
                    }
                    if (n == 2) {
                        pollLeaseEntered.complete(null);
                        return holdPollLease;
                    }
                    if (n == 3) {
                        resolveLeaseEntered.complete(null);
                        return holdResolveLease;
                    }
                    return CompletableFuture.completedFuture(null);
                };
        var fixture = new Fixture(store, confirmed);

        assertEquals(
                Optional.of(new PeerAuthorityFence(peer, 1, "owner-diff-token", 1)),
                fixture.peerResolver
                        .resolve(MESH, peer, 1)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS));

        var scan = fixture.listPeers();
        pollLeaseEntered.get(5, TimeUnit.SECONDS);

        confirmed.set(T0.plusSeconds(10));
        store.expiresAt.set(T0.plusSeconds(30));
        var waiter = fixture.peerResolver.resolve(MESH, peer, 1).toCompletableFuture();
        resolveLeaseEntered.get(5, TimeUnit.SECONDS);

        store.tokens.put("owner-diff-token", new ZLinkLocationOwnerToken("owner-diff-token", 2));
        holdPollLease.complete(null);
        scan.get(5, TimeUnit.SECONDS);

        holdResolveLease.complete(null);
        assertEquals(
                Optional.of(new PeerAuthorityFence(peer, 1, "owner-diff-token", 2)),
                waiter.get(5, TimeUnit.SECONDS));
    }

    @Test
    void connectedPeerSurvivesListAbsenceAndRefillsOnReturn() throws Exception {
        RoutingId peer = RoutingId.from("peer-absent-return");
        var desc = descriptor(peer, 1, "owner-absent-return", 1);
        var store =
                new ControlledStore(
                        List.of(desc), "owner-absent-return", 1, T0, T0.plusSeconds(30));
        store.tokens.remove("owner-absent-return");
        var fixture = new Fixture(store, new AtomicReference<>(T0), (rid, gen) -> true);
        assertEquals(
                Optional.empty(),
                fixture.peerResolver
                        .resolve(MESH, peer, 1)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS));

        // Peer disappears from one descriptor list; its cached descriptor must remain.
        store.descriptors.set(List.of());
        fixture.listPeers().get(5, TimeUnit.SECONDS);

        store.resetCounts();
        assertEquals(
                Optional.empty(),
                fixture.peerResolver
                        .resolve(MESH, peer, 1)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS));
        assertEquals(0, store.descriptorReads.get());
        assertEquals(1, store.leaseReads.get());

        // Peer returns to the list with a live lease.
        store.descriptors.set(List.of(desc));
        store.tokens.put(
                "owner-absent-return", new ZLinkLocationOwnerToken("owner-absent-return", 1));
        fixture.listPeers().get(5, TimeUnit.SECONDS);

        // With the Store now unavailable, polling must already have refilled the connected peer.
        store.fail.set(true);
        store.resetCounts();
        assertEquals(
                Optional.of(new PeerAuthorityFence(peer, 1, "owner-absent-return", 1)),
                fixture.peerResolver
                        .resolve(MESH, peer, 1)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS));
        assertEquals(0, store.descriptorReads.get());
        assertEquals(0, store.leaseReads.get());
    }

    @Test
    void connectedPeerRefillsByPollingAloneAfterStoreReplacement() throws Exception {
        RoutingId peer = RoutingId.from("peer-replace-refill");
        var descOld = descriptor(peer, 1, "owner-replace-old", 1);
        var descNew = descriptor(peer, 1, "owner-replace-new", 2);
        var store =
                new ControlledStore(
                        List.of(descOld),
                        Map.of(
                                "owner-replace-old",
                                        new ZLinkLocationOwnerToken("owner-replace-old", 1),
                                "owner-replace-new",
                                        new ZLinkLocationOwnerToken("owner-replace-new", 2)),
                        T0,
                        T0.plusSeconds(30));
        var fixture = new Fixture(store, new AtomicReference<>(T0), (rid, gen) -> true);

        assertEquals(
                Optional.of(new PeerAuthorityFence(peer, 1, "owner-replace-old", 1)),
                fixture.peerResolver
                        .resolve(MESH, peer, 1)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS));

        // Replace Store and run polling without sending any message first.
        fixture.peerResolver.storeReplaced();
        store.descriptors.set(List.of(descNew));
        fixture.listPeers().get(5, TimeUnit.SECONDS);

        // After polling, a message must succeed even if the Store has now stopped.
        store.fail.set(true);
        store.resetCounts();
        assertEquals(
                Optional.of(new PeerAuthorityFence(peer, 1, "owner-replace-new", 2)),
                fixture.peerResolver
                        .resolve(MESH, peer, 1)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS));
        assertEquals(0, store.descriptorReads.get());
        assertEquals(0, store.leaseReads.get());
    }

    @Test
    void listPeersSuccessClearsCommunicationFailureRespectingStartOrder() throws Exception {
        var actorA = "actor-a";
        var actorB = "actor-b";
        var owner = new ZLinkLocationOwnerToken("owner-cache-clear", 1);
        var clock = new AtomicLong(1);
        var failAuthority = new AtomicBoolean();
        var holdList = new CompletableFuture<Void>();
        var listEntered = new CompletableFuture<Void>();
        var listCall = new AtomicInteger();
        var authorityReads = new AtomicInteger();
        var snapA = actorSnapshot(actorA, owner, "v1");
        var snapB = actorSnapshot(actorB, owner, "v1");
        ZLinkLocationRepository repo =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, args) ->
                                        switch (method.getName()) {
                                            case "read" -> {
                                                authorityReads.incrementAndGet();
                                                if (failAuthority.get()) {
                                                    yield CompletableFuture.failedFuture(
                                                            new StoreOutage());
                                                }
                                                String key = (String) args[0];
                                                yield CompletableFuture.completedFuture(
                                                        key.contains(actorA) ? snapA : snapB);
                                            }
                                            case "readOwnerLease" ->
                                                    CompletableFuture.completedFuture(
                                                            new ZLinkOwnerLeaseFound(
                                                                    owner, T0.plusSeconds(30), T0));
                                            case "listMeshNodes" -> {
                                                int n = listCall.incrementAndGet();
                                                if (n == 1) {
                                                    listEntered.complete(null);
                                                    yield holdList.thenApply(
                                                            ignored ->
                                                                    new ZLinkLocationPage<>(
                                                                            List.of(), null));
                                                }
                                                yield CompletableFuture.completedFuture(
                                                        new ZLinkLocationPage<>(List.of(), null));
                                            }
                                            case "toString" -> "cache-clear-store";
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

        assertNotNull(
                resolvers.resolveActor(actorA).toCompletableFuture().get(5, TimeUnit.SECONDS));
        assertNotNull(
                resolvers.resolveActor(actorB).toCompletableFuture().get(5, TimeUnit.SECONDS));
        assertEquals(2, authorityReads.get());

        var oldList =
                resolvers
                        .listPeers(ZLinkAutoConnectType.ROUTE_MESH, MESH, ZLinkLocationRole.ROUTER)
                        .toCompletableFuture();
        listEntered.get(5, TimeUnit.SECONDS);

        failAuthority.set(true);
        clock.addAndGet(Duration.ofMillis(100).toNanos());
        assertNotNull(
                resolvers.resolveActor(actorA).toCompletableFuture().get(5, TimeUnit.SECONDS));
        assertEquals(3, authorityReads.get());

        holdList.complete(null);
        oldList.get(5, TimeUnit.SECONDS);
        assertNotNull(
                resolvers.resolveActor(actorB).toCompletableFuture().get(5, TimeUnit.SECONDS));
        assertEquals(3, authorityReads.get(), "earlier list success must not clear later failure");

        failAuthority.set(false);
        resolvers
                .listPeers(ZLinkAutoConnectType.ROUTE_MESH, MESH, ZLinkLocationRole.ROUTER)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
        assertNotNull(
                resolvers.resolveActor(actorB).toCompletableFuture().get(5, TimeUnit.SECONDS));
        assertEquals(
                4,
                authorityReads.get(),
                "newer list success must make next expired use re-read Store");
    }

    @Test
    void listPeersSkipsDisconnectedUnresolvedPeersAndUpdatesOnlyListedKeys() throws Exception {
        RoutingId resolvedPeer = RoutingId.from("peer-listed-resolved");
        RoutingId unrequestedPeer = RoutingId.from("peer-listed-other");
        var descResolved = descriptor(resolvedPeer, 1, "owner-listed-1", 1);
        var descOther = descriptor(unrequestedPeer, 1, "owner-listed-2", 1);
        var store =
                new ControlledStore(
                        List.of(descResolved, descOther),
                        Map.of(
                                "owner-listed-1", new ZLinkLocationOwnerToken("owner-listed-1", 1),
                                "owner-listed-2", new ZLinkLocationOwnerToken("owner-listed-2", 1)),
                        T0,
                        T0.plusSeconds(30));
        var fixture = new Fixture(store, new AtomicReference<>(T0));

        assertTrue(
                fixture.peerResolver
                        .resolve(MESH, resolvedPeer, 1)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS)
                        .isPresent());
        fixture.listPeers().get(5, TimeUnit.SECONDS);

        store.resetCounts();
        assertTrue(
                fixture.peerResolver
                        .resolve(MESH, unrequestedPeer, 1)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS)
                        .isPresent());
        assertEquals(
                1,
                store.descriptorReads.get(),
                "listPeers must not insert disconnected unresolved peer entries");

        RoutingId otherOwnerPeer = RoutingId.from("peer-other-owner");
        var descOtherOwner = descriptor(otherOwnerPeer, 1, "owner-listed-2", 1);
        store.descriptors.set(List.of(descResolved, descOther, descOtherOwner));
        assertTrue(
                fixture.peerResolver
                        .resolve(MESH, otherOwnerPeer, 1)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS)
                        .isPresent());
        RoutingId otherSameOwner = RoutingId.from("peer-same-owner");
        var descSameOwner = descriptor(otherSameOwner, 1, "owner-listed-1", 1);
        store.descriptors.set(List.of(descResolved, descOther, descOtherOwner, descSameOwner));
        assertTrue(
                fixture.peerResolver
                        .resolve(MESH, otherSameOwner, 1)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS)
                        .isPresent());
        store.tokens.remove("owner-listed-1");
        long epoch = fixture.peerResolver.storeEpoch();
        fixture.peerResolver.onOwnerLeaseRead(
                "owner-listed-1",
                ZLinkOwnerLeaseReadOrder.begin(epoch),
                new ZLinkOwnerLeaseMissing());
        store.fail.set(true);
        assertEquals(
                Optional.of(new PeerAuthorityFence(otherOwnerPeer, 1, "owner-listed-2", 1)),
                fixture.peerResolver
                        .resolve(MESH, otherOwnerPeer, 1)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS));
        assertThrows(
                ExecutionException.class,
                () ->
                        fixture.peerResolver
                                .resolve(MESH, otherSameOwner, 1)
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS));
        assertThrows(
                ExecutionException.class,
                () ->
                        fixture.peerResolver
                                .resolve(MESH, resolvedPeer, 1)
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS));
    }

    @Test
    void lateListAbsenceDoesNotDropEntryWithNewerLeaseRead() throws Exception {
        RoutingId peer = RoutingId.from("peer-late-list");
        var desc = descriptor(peer, 1, "owner-late-list", 1);
        var confirmed = new AtomicReference<>(T0);
        var holdList = new CompletableFuture<Void>();
        var listEntered = new CompletableFuture<Void>();
        var listCall = new AtomicInteger();
        var store = new ControlledStore(List.of(desc), "owner-late-list", 1, T0, T0.plusSeconds(5));
        store.tokens.remove("owner-late-list");
        store.listGate =
                call -> {
                    int n = listCall.incrementAndGet();
                    if (n == 2) {
                        listEntered.complete(null);
                        return holdList.thenApply(ignored -> List.of());
                    }
                    return CompletableFuture.completedFuture(List.of(desc));
                };
        var fixture = new Fixture(store, confirmed);

        // Seed entry with cached descriptor and no usable value.
        assertEquals(
                Optional.empty(),
                fixture.peerResolver
                        .resolve(MESH, peer, 1)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS));

        // Start listPeers L1 that will report the peer as absent.
        var l1 = fixture.listPeers();
        listEntered.get(5, TimeUnit.SECONDS);

        // After L1 started, a lease read on the cached descriptor runs and returns an expired
        // lease (so verified remains null, while appliedLeaseSeq is newer than L1).
        store.tokens.put("owner-late-list", new ZLinkLocationOwnerToken("owner-late-list", 1));
        confirmed.set(T0.plusSeconds(10));
        assertEquals(
                Optional.empty(),
                fixture.peerResolver
                        .resolve(MESH, peer, 1)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS));

        // L1 completes with an empty list; it must keep the descriptor seen by the newer lease.
        holdList.complete(null);
        l1.get(5, TimeUnit.SECONDS);

        store.expiresAt.set(T0.plusSeconds(30));
        store.resetCounts();
        assertEquals(
                Optional.of(new PeerAuthorityFence(peer, 1, "owner-late-list", 1)),
                fixture.peerResolver
                        .resolve(MESH, peer, 1)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS));
        assertEquals(0, store.descriptorReads.get());
        assertEquals(1, store.leaseReads.get());
    }

    @Test
    void waiterCompletesOnFailureStoreReplacementAndListAbsence() throws Exception {
        RoutingId peerAbsent = RoutingId.from("peer-absent");
        var descAbsent = descriptor(peerAbsent, 1, "owner-absent", 1);
        var holdLease = new CompletableFuture<Void>();
        var leaseEntered = new CompletableFuture<Void>();
        var store =
                new ControlledStore(List.of(descAbsent), "owner-absent", 1, T0, T0.plusSeconds(30));
        store.leaseGate =
                ownerId -> {
                    if (leaseEntered.complete(null)) {
                        return holdLease;
                    }
                    return CompletableFuture.completedFuture(null);
                };
        var fixture = new Fixture(store, new AtomicReference<>(T0));
        var waiterAbsent = fixture.peerResolver.resolve(MESH, peerAbsent, 1).toCompletableFuture();
        leaseEntered.get(5, TimeUnit.SECONDS);
        store.descriptors.set(List.of());
        fixture.listPeers().get(5, TimeUnit.SECONDS);
        assertFalse(waiterAbsent.isDone());
        holdLease.complete(null);
        assertEquals(
                Optional.of(new PeerAuthorityFence(peerAbsent, 1, "owner-absent", 1)),
                waiterAbsent.get(5, TimeUnit.SECONDS));

        RoutingId peerReplace = RoutingId.from("peer-replace-waiter");
        var descReplace = descriptor(peerReplace, 1, "owner-replace-waiter", 1);
        var holdReplace = new CompletableFuture<Void>();
        var replaceEntered = new CompletableFuture<Void>();
        var store2 =
                new ControlledStore(
                        List.of(descReplace), "owner-replace-waiter", 1, T0, T0.plusSeconds(30));
        store2.leaseGate =
                ownerId -> {
                    replaceEntered.complete(null);
                    return holdReplace;
                };
        var fixture2 = new Fixture(store2, new AtomicReference<>(T0));
        var waiterReplace =
                fixture2.peerResolver.resolve(MESH, peerReplace, 1).toCompletableFuture();
        replaceEntered.get(5, TimeUnit.SECONDS);
        fixture2.peerResolver.storeReplaced();
        assertEquals(Optional.empty(), waiterReplace.get(5, TimeUnit.SECONDS));
        holdReplace.complete(null);

        RoutingId peerFail = RoutingId.from("peer-fail-waiter");
        var store3 = new ControlledStore(List.of(), "owner-fail-waiter", 1, T0, T0.plusSeconds(30));
        store3.fail.set(true);
        var fixture3 = new Fixture(store3, new AtomicReference<>(T0));
        assertThrows(
                ExecutionException.class,
                () ->
                        fixture3.peerResolver
                                .resolve(MESH, peerFail, 1)
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS));
    }

    private static final class Fixture {
        final ZLinkStoreLocationResolvers resolvers;
        final ZLinkMeshPeerAuthorityResolver peerResolver;

        Fixture(ControlledStore store, AtomicReference<Instant> confirmedStoreTime) {
            this(store, confirmedStoreTime, (rid, gen) -> false);
        }

        Fixture(
                ControlledStore store,
                AtomicReference<Instant> confirmedStoreTime,
                java.util.function.BiPredicate<RoutingId, Long> isConnected) {
            var options = new ZLinkLocationOptions();
            options.setPollingInterval(Duration.ofSeconds(30));
            this.resolvers =
                    new ZLinkStoreLocationResolvers(
                            ZLinkRegisteredLocationStores.fromUnified(store.repo), options);
            this.peerResolver =
                    new ZLinkMeshPeerAuthorityResolver(
                            store.repo, expiresAt -> !confirmedStoreTime.get().isBefore(expiresAt));
            store.leaseObserver = this.peerResolver;
            this.resolvers.meshNodesListed(
                    new ZLinkStoreLocationResolvers.MeshNodesListener() {
                        @Override
                        public long storeEpoch() {
                            return peerResolver.storeEpoch();
                        }

                        @Override
                        public void onFullScan(
                                String meshName, ZLinkOwnerLeaseReadOrder.ReadIdentity identity) {
                            peerResolver.completeScan(meshName, identity);
                        }

                        @Override
                        public void onListed(
                                String meshName,
                                ZLinkOwnerLeaseReadOrder.ReadIdentity readIdentity,
                                List<ZLinkMeshNodeDescriptor> nodes) {
                            peerResolver.observeDescriptors(
                                    meshName, readIdentity, nodes, isConnected);
                        }
                    });
        }

        CompletableFuture<?> listPeers() {
            return listPeers(() -> false);
        }

        CompletableFuture<?> listPeers(Supplier<Boolean> cancelled) {
            return resolvers
                    .scanPeers(
                            ZLinkAutoConnectType.ROUTE_MESH,
                            MESH,
                            ZLinkLocationRole.ROUTER,
                            cancelled::get)
                    .thenApply(
                            scan -> {
                                scan.confirmAbsence().run();
                                return scan.rows();
                            })
                    .toCompletableFuture();
        }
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

    private static final class ControlledStore {
        final AtomicReference<List<ZLinkMeshNodeDescriptor>> descriptors;
        final Map<String, ZLinkLocationOwnerToken> tokens;
        final AtomicReference<Instant> storeNow;
        final AtomicReference<Instant> expiresAt;
        final AtomicBoolean fail = new AtomicBoolean();
        final AtomicInteger descriptorReads = new AtomicInteger();
        final AtomicInteger leaseReads = new AtomicInteger();
        final AtomicInteger listCalls = new AtomicInteger();
        volatile Function<Integer, CompletionStage<List<ZLinkMeshNodeDescriptor>>> listGate;
        volatile Function<String, CompletionStage<Void>> leaseGate =
                ownerId -> CompletableFuture.completedFuture(null);
        volatile ZLinkLocationRepository.PeerOwnerReadObserver leaseObserver;
        final ZLinkLocationRepository repo;

        ControlledStore(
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

        ControlledStore(
                List<ZLinkMeshNodeDescriptor> descriptors,
                Map<String, ZLinkLocationOwnerToken> tokens,
                Instant now,
                Instant expires) {
            this.descriptors = new AtomicReference<>(List.copyOf(descriptors));
            this.tokens = new java.util.concurrent.ConcurrentHashMap<>(tokens);
            this.storeNow = new AtomicReference<>(now);
            this.expiresAt = new AtomicReference<>(expires);
            this.listGate = call -> CompletableFuture.completedFuture(this.descriptors.get());
            this.repo =
                    (ZLinkLocationRepository)
                            Proxy.newProxyInstance(
                                    ZLinkLocationRepository.class.getClassLoader(),
                                    new Class<?>[] {ZLinkLocationRepository.class},
                                    (proxy, method, args) ->
                                            switch (method.getName()) {
                                                case "listMeshNodes" -> {
                                                    descriptorReads.incrementAndGet();
                                                    int call = listCalls.incrementAndGet();
                                                    if (fail.get()) {
                                                        yield CompletableFuture.failedFuture(
                                                                new StoreOutage());
                                                    }
                                                    yield listGate.apply(call)
                                                            .thenApply(
                                                                    items ->
                                                                            new ZLinkLocationPage<>(
                                                                                    items, null));
                                                }
                                                case "readOwnerLease" -> {
                                                    String ownerId = (String) args[0];
                                                    leaseReads.incrementAndGet();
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
                                                    yield leaseGate
                                                            .apply(ownerId)
                                                            .thenApply(
                                                                    ignored -> {
                                                                        ZLinkLocationOwnerToken
                                                                                token =
                                                                                        this.tokens
                                                                                                .get(
                                                                                                        ownerId);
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
                                                case "toString" -> "controlled-store";
                                                default ->
                                                        throw new UnsupportedOperationException(
                                                                method.getName());
                                            });
        }

        void resetCounts() {
            descriptorReads.set(0);
            leaseReads.set(0);
        }
    }
}
