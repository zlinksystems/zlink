/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStoreReadFound;
import systems.zlink.framework.locationprovider.ZLinkStoreReadMissing;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanCursor;
import systems.zlink.framework.locationprovider.ZLinkStoreScanItem;
import systems.zlink.framework.locationprovider.ZLinkStoreScanPage;
import systems.zlink.framework.locationprovider.ZLinkStoreScanPageResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreValue;
import systems.zlink.framework.locationprovider.ZLinkStoreVersion;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.locations.ZLinkActivationConcurrency;
import systems.zlink.framework.locations.ZLinkCapacityUsage;
import systems.zlink.framework.locations.ZLinkLocationOptions;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.locations.ZLinkPlacementCapacity;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode.PeerAuthorityFence;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationStoreFailure;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteIntent;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimed;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseRecordCodec;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

/**
 * Verifies §4.1 single-point observation of MeshNode descriptor and owner lease reads through
 * {@link ZLinkProviderLocationRepository}.
 */
final class ZLinkPeerOwnerStoreObservationTest {
    private static final String MESH = "mesh";
    private static final Instant T0 = Instant.parse("2026-12-26T00:00:00Z");

    @Test
    void listLiveMeshNodesDropsOldTokenBeforeLeaseReturnsAndPublishesNewValueAfter()
            throws Exception {
        RoutingId peer = RoutingId.from("peer-live-list");
        var fixture = new Fixture();
        var token1 = fixture.claimAndPublish(peer, 1, "owner-a", 1);

        assertEquals(
                Optional.of(
                        new PeerAuthorityFence(
                                peer, 1, token1.ownerId(), token1.leaseGeneration())),
                fixture.resolve(peer, 1));

        // Rotate owner-a to generation 2 and publish descriptor revision 2 from another host.
        var token2 = fixture.replaceOwnerLeaseAndPublish(peer, 1, "owner-a", 2);

        // Hold owner-a's lease read so listLiveMeshNodes receives the new descriptor before
        // lease verification finishes.
        var leaseEntered = new CompletableFuture<Void>();
        var holdLease = new CompletableFuture<Void>();
        fixture.provider.readGate =
                key -> {
                    if (key.equals(ZLinkOwnerLeaseRecordCodec.key("owner-a"))) {
                        leaseEntered.complete(null);
                        return holdLease;
                    }
                    return CompletableFuture.completedFuture(null);
                };

        var liveList = fixture.resolvers.listLiveMeshNodes(MESH).toCompletableFuture();
        leaseEntered.get(5, TimeUnit.SECONDS);

        // While the new token's lease read is still pending, the previous token must not be
        // returned.
        var duringRead = fixture.peerResolver.resolve(MESH, peer, 1).toCompletableFuture();
        assertFalse(
                duringRead.isDone(),
                "old token value must not be returned after listLiveMeshNodes read a new token");

        holdLease.complete(null);
        assertEquals(1, liveList.get(5, TimeUnit.SECONDS).size());
        assertEquals(
                Optional.of(
                        new PeerAuthorityFence(
                                peer, 1, token2.ownerId(), token2.leaseGeneration())),
                duringRead.get(5, TimeUnit.SECONDS));
    }

    @Test
    void nonPollingOwnerLeaseReadDropsValueOnMissingOrDifferentTokenAndRetainsOnFailure()
            throws Exception {
        RoutingId peer = RoutingId.from("peer-lease-read");
        var fixture = new Fixture();
        var token1 = fixture.claimAndPublish(peer, 1, "owner-b", 1);

        assertEquals(
                Optional.of(
                        new PeerAuthorityFence(
                                peer, 1, token1.ownerId(), token1.leaseGeneration())),
                fixture.resolve(peer, 1));

        // 1. Communication failure during a non-polling read must keep the remembered value.
        fixture.provider.failReads.set(true);
        assertThrows(
                ExecutionException.class,
                () ->
                        fixture.repo
                                .readOwnerLease("owner-b", () -> false)
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS));
        assertEquals(
                Optional.of(
                        new PeerAuthorityFence(
                                peer, 1, token1.ownerId(), token1.leaseGeneration())),
                fixture.resolve(peer, 1));
        fixture.provider.failReads.set(false);

        // 2. Non-polling read returning Missing must drop the remembered value.
        fixture.provider.readOverride =
                key ->
                        key.equals(ZLinkOwnerLeaseRecordCodec.key("owner-b"))
                                ? CompletableFuture.completedFuture(new ZLinkStoreReadMissing(T0))
                                : null;
        fixture.repo
                .readOwnerLease("owner-b", () -> false)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
        fixture.provider.failReads.set(true);
        assertThrows(
                ExecutionException.class,
                () -> fixture.resolve(peer, 1),
                "Missing from a non-polling lease read must drop the remembered value");
        fixture.provider.failReads.set(false);
        fixture.provider.readOverride = key -> null;

        // Re-seed with token1, then observe a different token from a non-polling lease read.
        assertEquals(
                Optional.of(
                        new PeerAuthorityFence(
                                peer, 1, token1.ownerId(), token1.leaseGeneration())),
                fixture.resolve(peer, 1));
        long differentGen = token1.leaseGeneration() + 10L;
        fixture.provider.readOverride =
                key ->
                        key.equals(ZLinkOwnerLeaseRecordCodec.key("owner-b"))
                                ? CompletableFuture.completedFuture(
                                        new ZLinkStoreReadFound(
                                                new ZLinkStoreValue(
                                                        ZLinkOwnerLeaseRecordCodec.valueCondition(
                                                                        "owner-b", differentGen)
                                                                .expected(),
                                                        new ZLinkStoreVersion("99"),
                                                        T0.plusSeconds(30),
                                                        T0)))
                                : null;
        fixture.repo
                .readOwnerLease("owner-b", () -> false)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
        fixture.provider.failReads.set(true);
        assertThrows(
                ExecutionException.class,
                () -> fixture.resolve(peer, 1),
                "different token from a non-polling lease read must drop the remembered value");
    }

    @Test
    void lateEarlierLeaseAndDescriptorResponsesDoNotOverwriteNewerValues() throws Exception {
        RoutingId peer = RoutingId.from("peer-late");
        var fixture = new Fixture();
        var token1 = fixture.claimAndPublish(peer, 1, "owner-late", 1);

        assertEquals(
                Optional.of(
                        new PeerAuthorityFence(
                                peer, 1, token1.ownerId(), token1.leaseGeneration())),
                fixture.resolve(peer, 1));

        // Start lease read #1 that will return Missing after lease read #2 finishes with a later
        // ExpiresAt.
        var readCall = new AtomicInteger();
        var firstEntered = new CompletableFuture<Void>();
        var holdFirst = new CompletableFuture<Void>();
        fixture.provider.readGate =
                key -> {
                    if (key.equals(ZLinkOwnerLeaseRecordCodec.key("owner-late"))
                            && readCall.incrementAndGet() == 1) {
                        firstEntered.complete(null);
                        return holdFirst;
                    }
                    return CompletableFuture.completedFuture(null);
                };
        fixture.provider.readTransform =
                (key, result) -> {
                    if (key.equals(ZLinkOwnerLeaseRecordCodec.key("owner-late"))
                            && result instanceof ZLinkStoreReadFound found) {
                        // Return Missing only for the first call once released.
                        return new ZLinkStoreReadFound(
                                new ZLinkStoreValue(
                                        found.value().bytes(),
                                        found.value().version(),
                                        T0.plusSeconds(40),
                                        T0));
                    }
                    return result;
                };
        var firstLeaseRead =
                fixture.repo.readOwnerLease("owner-late", () -> false).toCompletableFuture();
        firstEntered.get(5, TimeUnit.SECONDS);

        // Lease read #2 starts and finishes before #1 returns.
        fixture.repo
                .readOwnerLease("owner-late", () -> false)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);

        // Now force #1 to answer Missing and complete after #2.
        fixture.provider.readTransform =
                (key, result) ->
                        key.equals(ZLinkOwnerLeaseRecordCodec.key("owner-late"))
                                ? new ZLinkStoreReadMissing(T0)
                                : result;
        holdFirst.complete(null);
        firstLeaseRead.get(5, TimeUnit.SECONDS);

        // Confirmed Store time advances past initial ExpiresAt (T0+10) but before T0+40; reads
        // fail so only the remembered value from #2 can satisfy resolve().
        fixture.confirmedStoreTime.set(T0.plusSeconds(20));
        fixture.provider.failReads.set(true);
        assertEquals(
                Optional.of(
                        new PeerAuthorityFence(
                                peer, 1, token1.ownerId(), token1.leaseGeneration())),
                fixture.resolve(peer, 1),
                "late Missing answer from an earlier read must not erase a newer verification");

        // Now test late descriptor scan: scan #1 starts with token1, scan #2 returns token2,
        // then scan #1 completes with token1. Token1 must not be restored.
        fixture.confirmedStoreTime.set(T0);
        fixture.provider.failReads.set(false);
        fixture.provider.readGate = key -> CompletableFuture.completedFuture(null);
        fixture.provider.readTransform = (key, result) -> result;
        var scanCall = new AtomicInteger();
        var scan1Entered = new CompletableFuture<Void>();
        var holdScan1 = new CompletableFuture<Void>();
        var oldPage =
                fixture.provider
                        .scan(
                                new ZLinkStoreScanRequest("mesh-node\0" + MESH + "\0", null, 100),
                                () -> false)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
        var token2 = fixture.replaceOwnerLeaseAndPublish(peer, 1, "owner-late", 2);
        fixture.provider.scanOverride =
                request -> {
                    if (scanCall.incrementAndGet() == 1) {
                        scan1Entered.complete(null);
                        return holdScan1.thenApply(ignored -> oldPage);
                    }
                    return null;
                };
        var scan1 = fixture.resolvers.listMeshNodes(MESH).toCompletableFuture();
        scan1Entered.get(5, TimeUnit.SECONDS);
        fixture.resolvers.listMeshNodes(MESH).toCompletableFuture().get(5, TimeUnit.SECONDS);
        holdScan1.complete(null);
        scan1.get(5, TimeUnit.SECONDS);

        // Next resolve sees token2 with 0 descriptor reads, never old token1.
        fixture.provider.scanOverride =
                request -> {
                    throw new AssertionError("descriptor scan must not be needed for token2");
                };
        assertEquals(
                Optional.of(
                        new PeerAuthorityFence(
                                peer, 1, token2.ownerId(), token2.leaseGeneration())),
                fixture.resolve(peer, 1));
    }

    @Test
    void untrackedPeersAreNotCreatedAndOwnerChangeReindexesSafely() throws Exception {
        RoutingId untracked = RoutingId.from("peer-untracked");
        RoutingId tracked = RoutingId.from("peer-tracked");
        var fixture = new Fixture();
        fixture.claimAndPublish(untracked, 1, "owner-u", 1);
        var tokenA = fixture.claimAndPublish(tracked, 1, "owner-old", 1);

        // Resolve only tracked; untracked must not be inserted by listLiveMeshNodes.
        assertEquals(
                Optional.of(
                        new PeerAuthorityFence(
                                tracked, 1, tokenA.ownerId(), tokenA.leaseGeneration())),
                fixture.resolve(tracked, 1));
        fixture.resolvers.listLiveMeshNodes(MESH).toCompletableFuture().get(5, TimeUnit.SECONDS);

        fixture.provider.failReads.set(true);
        assertThrows(
                ExecutionException.class,
                () -> fixture.resolve(untracked, 1),
                "observation must not create entries for untracked peers");
        fixture.provider.failReads.set(false);

        // Change tracked peer's owner from owner-old to owner-new via another host publishing it.
        fixture.releaseOwnerLease("owner-old");
        var tokenB = fixture.claimAndPublish(tracked, 1, "owner-new", 2);
        fixture.resolvers.listMeshNodes(MESH).toCompletableFuture().get(5, TimeUnit.SECONDS);

        // Old owner-old Missing must not disturb owner-new verification.
        fixture.provider.readOverride =
                key ->
                        key.equals(ZLinkOwnerLeaseRecordCodec.key("owner-old"))
                                ? CompletableFuture.completedFuture(new ZLinkStoreReadMissing(T0))
                                : null;
        fixture.repo
                .readOwnerLease("owner-old", () -> false)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
        fixture.provider.readOverride = key -> null;

        // Verify owner-new via non-polling readOwnerLease, then fail reads: owner-new must work.
        fixture.repo
                .readOwnerLease("owner-new", () -> false)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
        fixture.provider.failReads.set(true);
        assertEquals(
                Optional.of(
                        new PeerAuthorityFence(
                                tracked, 1, tokenB.ownerId(), tokenB.leaseGeneration())),
                fixture.resolve(tracked, 1));
    }

    @Test
    void storeReplacementIgnoresEarlierEpochReadsAndCorruptReadDoesNotFailCaller()
            throws Exception {
        RoutingId peer = RoutingId.from("peer-epoch");
        var fixture = new Fixture();
        var token = fixture.claimAndPublish(peer, 1, "owner-epoch", 1);

        assertEquals(
                Optional.of(
                        new PeerAuthorityFence(peer, 1, token.ownerId(), token.leaseGeneration())),
                fixture.resolve(peer, 1));

        // Start a lease read in epoch 0 and hold it across storeReplaced().
        var firstEntered = new CompletableFuture<Void>();
        var holdFirst = new CompletableFuture<Void>();
        var gatedOnce = new AtomicBoolean();
        fixture.provider.readGate =
                key -> {
                    if (key.equals(ZLinkOwnerLeaseRecordCodec.key("owner-epoch"))
                            && gatedOnce.compareAndSet(false, true)) {
                        firstEntered.complete(null);
                        return holdFirst;
                    }
                    return CompletableFuture.completedFuture(null);
                };
        fixture.provider.readTransform =
                (key, result) ->
                        key.equals(ZLinkOwnerLeaseRecordCodec.key("owner-epoch"))
                                ? new ZLinkStoreReadMissing(T0)
                                : result;
        var staleRead =
                fixture.repo.readOwnerLease("owner-epoch", () -> false).toCompletableFuture();
        firstEntered.get(5, TimeUnit.SECONDS);

        // Replace Store and re-resolve in epoch 1.
        fixture.peerResolver.storeReplaced();
        fixture.provider.readTransform = (key, result) -> result;
        assertEquals(
                Optional.of(
                        new PeerAuthorityFence(peer, 1, token.ownerId(), token.leaseGeneration())),
                fixture.resolve(peer, 1));

        // Release epoch 0 Missing response; epoch 1 value must stay intact.
        fixture.provider.readTransform =
                (key, result) ->
                        key.equals(ZLinkOwnerLeaseRecordCodec.key("owner-epoch"))
                                ? new ZLinkStoreReadMissing(T0)
                                : result;
        holdFirst.complete(null);
        staleRead.get(5, TimeUnit.SECONDS);

        fixture.provider.failReads.set(true);
        assertEquals(
                Optional.of(
                        new PeerAuthorityFence(peer, 1, token.ownerId(), token.leaseGeneration())),
                fixture.resolve(peer, 1));

        // Corrupt lease bytes must not cause observation to mask or replace the remembered value
        // before the caller handles the corrupt record.
        fixture.provider.failReads.set(false);
        fixture.provider.readTransform = (key, result) -> result;
        fixture.provider.readOverride =
                key ->
                        key.equals(ZLinkOwnerLeaseRecordCodec.key("owner-epoch"))
                                ? CompletableFuture.completedFuture(
                                        new ZLinkStoreReadFound(
                                                new ZLinkStoreValue(
                                                        "not-json".getBytes(StandardCharsets.UTF_8),
                                                        new ZLinkStoreVersion("99"),
                                                        T0.plusSeconds(30),
                                                        T0)))
                                : null;
        assertThrows(
                ExecutionException.class,
                () ->
                        fixture.repo
                                .readOwnerLease("owner-epoch", () -> false)
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS));
        fixture.provider.failReads.set(true);
        assertEquals(
                Optional.of(
                        new PeerAuthorityFence(peer, 1, token.ownerId(), token.leaseGeneration())),
                fixture.resolve(peer, 1));
    }

    @Test
    void multiPageScanKeepsFirstPageOrderWhenNewerOwnerArrivesBetweenPages() throws Exception {
        RoutingId peer1 = RoutingId.from("peer-p1");
        RoutingId peer2 = RoutingId.from("peer-p2");
        var fixture = new Fixture();
        fixture.claimAndPublish(peer1, 1, "owner-p1", 1);
        var tokenA = fixture.claimAndPublish(peer2, 1, "owner-p2-a", 1);
        assertEquals(
                Optional.of(
                        new PeerAuthorityFence(
                                peer2, 1, tokenA.ownerId(), tokenA.leaseGeneration())),
                fixture.resolve(peer2, 1));

        // Capture a 2-page snapshot of the Store: page 1 has peer1 + cursor, page 2 has peer2(A).
        String prefix = "mesh-node\0" + MESH + "\0";
        var allItems =
                ((ZLinkStoreScanPageResult)
                                fixture.backing
                                        .scan(
                                                new ZLinkStoreScanRequest(prefix, null, 100),
                                                () -> false)
                                        .toCompletableFuture()
                                        .get(5, TimeUnit.SECONDS))
                        .value()
                        .items();
        assertEquals(2, allItems.size());
        var cursor = new ZLinkStoreScanCursor("page-2");
        var page1 =
                new ZLinkStoreScanPageResult(
                        new ZLinkStoreScanPage(List.of(allItems.get(0)), cursor, T0));
        var page2 =
                new ZLinkStoreScanPageResult(
                        new ZLinkStoreScanPage(List.of(allItems.get(1)), null, T0));
        fixture.provider.scanOverride =
                request ->
                        prefix.equals(request.prefix()) && request.cursor() == null
                                ? CompletableFuture.completedFuture(page1)
                                : null;
        var page1Result =
                fixture.repo
                        .listMeshNodes(
                                MESH,
                                new systems.zlink.framework.locations.ZLinkPageRequest(100, null))
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
        String continuation = page1Result.continuationToken();
        assertEquals(true, continuation != null);

        // Between page 1 and page 2, peer2 rotates to owner-p2-b and is observed and verified.
        fixture.releaseOwnerLease("owner-p2-a");
        var tokenB = fixture.claimAndPublish(peer2, 1, "owner-p2-b", 2);
        fixture.provider.scanOverride = request -> null;
        fixture.resolvers.listLiveMeshNodes(MESH).toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertEquals(
                Optional.of(
                        new PeerAuthorityFence(
                                peer2, 1, tokenB.ownerId(), tokenB.leaseGeneration())),
                fixture.resolve(peer2, 1));

        // Now page 2 starts and completes with stale owner-p2-a; owner-p2-b must remain.
        fixture.provider.scanOverride =
                request ->
                        prefix.equals(request.prefix()) && cursor.equals(request.cursor())
                                ? CompletableFuture.completedFuture(page2)
                                : null;
        fixture.repo
                .listMeshNodes(
                        MESH,
                        new systems.zlink.framework.locations.ZLinkPageRequest(100, continuation))
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
        fixture.provider.failReads.set(true);
        assertEquals(
                Optional.of(
                        new PeerAuthorityFence(
                                peer2, 1, tokenB.ownerId(), tokenB.leaseGeneration())),
                fixture.resolve(peer2, 1),
                "second page of an earlier snapshot must not overwrite a newer owner");
    }

    @Test
    void multiPageScanAfterStoreReplacementDoesNotApplyOldPageToNewEpoch() throws Exception {
        RoutingId peer1 = RoutingId.from("peer-e1");
        RoutingId peer2 = RoutingId.from("peer-e2");
        var fixture = new Fixture();
        fixture.claimAndPublish(peer1, 1, "owner-e1", 1);
        fixture.claimAndPublish(peer2, 1, "owner-e2-a", 1);
        String prefix = "mesh-node\0" + MESH + "\0";
        var allItems =
                ((ZLinkStoreScanPageResult)
                                fixture.backing
                                        .scan(
                                                new ZLinkStoreScanRequest(prefix, null, 100),
                                                () -> false)
                                        .toCompletableFuture()
                                        .get(5, TimeUnit.SECONDS))
                        .value()
                        .items();
        assertEquals(2, allItems.size());
        var cursor = new ZLinkStoreScanCursor("epoch-page-2");
        var page1 =
                new ZLinkStoreScanPageResult(
                        new ZLinkStoreScanPage(List.of(allItems.get(0)), cursor, T0));
        var page2 =
                new ZLinkStoreScanPageResult(
                        new ZLinkStoreScanPage(List.of(allItems.get(1)), null, T0));
        fixture.provider.scanOverride =
                request ->
                        prefix.equals(request.prefix()) && request.cursor() == null
                                ? CompletableFuture.completedFuture(page1)
                                : null;

        var page1Result =
                fixture.repo
                        .listMeshNodes(
                                MESH,
                                new systems.zlink.framework.locations.ZLinkPageRequest(100, null))
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
        String continuation = page1Result.continuationToken();
        assertEquals(true, continuation != null);

        // Replace Store (same sequence as ZLinkLocationRuntime.forgetStoreCore) and resolve
        // peer2 under owner-e2-b in the new epoch.
        fixture.repo.storeReplaced();
        fixture.peerResolver.storeReplaced();
        fixture.releaseOwnerLease("owner-e2-a");
        var tokenB = fixture.claimAndPublish(peer2, 1, "owner-e2-b", 2);
        fixture.provider.scanOverride = request -> null;
        assertEquals(
                Optional.of(
                        new PeerAuthorityFence(
                                peer2, 1, tokenB.ownerId(), tokenB.leaseGeneration())),
                fixture.resolve(peer2, 1));

        // Start old snapshot's page 2 in the new epoch; it must not alter the new epoch's entry.
        fixture.provider.scanOverride =
                request ->
                        prefix.equals(request.prefix()) && cursor.equals(request.cursor())
                                ? CompletableFuture.completedFuture(page2)
                                : null;
        fixture.repo
                .listMeshNodes(
                        MESH,
                        new systems.zlink.framework.locations.ZLinkPageRequest(100, continuation))
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
        fixture.provider.failReads.set(true);
        assertEquals(
                Optional.of(
                        new PeerAuthorityFence(
                                peer2, 1, tokenB.ownerId(), tokenB.leaseGeneration())),
                fixture.resolve(peer2, 1),
                "page from before store replacement must not be applied in the new epoch");
    }

    @Test
    void unknownScanCursorIsNotObservedAsNewer() throws Exception {
        // A continuation token minted while no peer observer was attached carries no ReadIdentity
        // (v1), so replaying it under an observed repository must not overwrite a newer owner.
        RoutingId peer = RoutingId.from("peer-unknown-cursor");
        var fixture = new Fixture();
        var token1 = fixture.claimAndPublish(peer, 1, "owner-uc-1", 1);
        assertEquals(
                Optional.of(
                        new PeerAuthorityFence(
                                peer, 1, token1.ownerId(), token1.leaseGeneration())),
                fixture.resolve(peer, 1));

        fixture.releaseOwnerLease("owner-uc-1");
        fixture.claimAndPublish(peer, 1, "owner-uc-2", 2);
        String prefix = "mesh-node\0" + MESH + "\0";
        var updatedPage =
                fixture.backing
                        .scan(new ZLinkStoreScanRequest(prefix, null, 100), () -> false)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
        var unseen = new ZLinkStoreScanCursor("never-returned");
        var mintProvider = new ControllableProvider(fixture.backing);
        mintProvider.scanOverride =
                request ->
                        prefix.equals(request.prefix()) && request.cursor() == null
                                ? CompletableFuture.completedFuture(
                                        new ZLinkStoreScanPageResult(
                                                new ZLinkStoreScanPage(List.of(), unseen, T0)))
                                : null;
        String tokenWithoutOrder =
                new ZLinkProviderLocationRepository(mintProvider)
                        .listMeshNodes(
                                MESH,
                                new systems.zlink.framework.locations.ZLinkPageRequest(100, null))
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS)
                        .continuationToken();
        fixture.provider.scanOverride =
                request ->
                        prefix.equals(request.prefix()) && unseen.equals(request.cursor())
                                ? CompletableFuture.completedFuture(updatedPage)
                                : null;
        fixture.repo
                .listMeshNodes(
                        MESH,
                        new systems.zlink.framework.locations.ZLinkPageRequest(
                                100, tokenWithoutOrder))
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);

        fixture.provider.failReads.set(true);
        assertEquals(
                Optional.of(
                        new PeerAuthorityFence(
                                peer, 1, token1.ownerId(), token1.leaseGeneration())),
                fixture.resolve(peer, 1),
                "page token without ReadIdentity must not be observed as newer");
    }

    @Test
    void twoListsWithSameCursorKeepIndependentOrder() throws Exception {
        RoutingId peer1 = RoutingId.from("peer-sc-1");
        RoutingId peer2 = RoutingId.from("peer-sc-2");
        var fixture = new Fixture();
        fixture.claimAndPublish(peer1, 1, "owner-sc-1", 1);
        var tokenA = fixture.claimAndPublish(peer2, 1, "owner-sc-a", 1);
        assertEquals(
                Optional.of(
                        new PeerAuthorityFence(
                                peer2, 1, tokenA.ownerId(), tokenA.leaseGeneration())),
                fixture.resolve(peer2, 1));

        String prefix = "mesh-node\0" + MESH + "\0";
        var allA =
                ((ZLinkStoreScanPageResult)
                                fixture.backing
                                        .scan(
                                                new ZLinkStoreScanRequest(prefix, null, 100),
                                                () -> false)
                                        .toCompletableFuture()
                                        .get(5, TimeUnit.SECONDS))
                        .value()
                        .items();
        var sharedCursor = new ZLinkStoreScanCursor("shared-cursor");
        var page1 =
                new ZLinkStoreScanPageResult(
                        new ZLinkStoreScanPage(List.of(allA.get(0)), sharedCursor, T0));
        var page2A =
                new ZLinkStoreScanPageResult(
                        new ZLinkStoreScanPage(List.of(allA.get(1)), null, T0));

        // List 1 reads page 1 (earliest sequence).
        fixture.provider.scanOverride =
                request ->
                        prefix.equals(request.prefix()) && request.cursor() == null
                                ? CompletableFuture.completedFuture(page1)
                                : null;
        String tokenList1 =
                fixture.repo
                        .listMeshNodes(
                                MESH,
                                new systems.zlink.framework.locations.ZLinkPageRequest(100, null))
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS)
                        .continuationToken();

        // Rotate peer2 to owner-sc-b and verify it (middle sequence).
        fixture.releaseOwnerLease("owner-sc-a");
        fixture.claimAndPublish(peer2, 1, "owner-sc-b", 2);
        fixture.provider.scanOverride = request -> null;
        fixture.resolvers.listLiveMeshNodes(MESH).toCompletableFuture().get(5, TimeUnit.SECONDS);

        // Rotate peer2 to owner-sc-c and let List 2 read page 1 with the SAME cursor string
        // (newest sequence).
        fixture.releaseOwnerLease("owner-sc-b");
        var tokenC = fixture.claimAndPublish(peer2, 1, "owner-sc-c", 3);
        var allC =
                ((ZLinkStoreScanPageResult)
                                fixture.backing
                                        .scan(
                                                new ZLinkStoreScanRequest(prefix, null, 100),
                                                () -> false)
                                        .toCompletableFuture()
                                        .get(5, TimeUnit.SECONDS))
                        .value()
                        .items();
        var page2C =
                new ZLinkStoreScanPageResult(
                        new ZLinkStoreScanPage(List.of(allC.get(1)), null, T0));
        fixture.provider.scanOverride =
                request ->
                        prefix.equals(request.prefix()) && request.cursor() == null
                                ? CompletableFuture.completedFuture(page1)
                                : null;
        String tokenList2 =
                fixture.repo
                        .listMeshNodes(
                                MESH,
                                new systems.zlink.framework.locations.ZLinkPageRequest(100, null))
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS)
                        .continuationToken();

        // List 2's page 2 applies owner-sc-c (newest sequence).
        fixture.provider.scanOverride =
                request ->
                        prefix.equals(request.prefix()) && sharedCursor.equals(request.cursor())
                                ? CompletableFuture.completedFuture(page2C)
                                : null;
        fixture.repo
                .listMeshNodes(
                        MESH,
                        new systems.zlink.framework.locations.ZLinkPageRequest(100, tokenList2))
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);

        // List 1's page 2 arrives afterwards with owner-sc-a (oldest sequence); must NOT overwrite
        // owner-sc-c.
        fixture.provider.scanOverride =
                request ->
                        prefix.equals(request.prefix()) && sharedCursor.equals(request.cursor())
                                ? CompletableFuture.completedFuture(page2A)
                                : null;
        fixture.repo
                .listMeshNodes(
                        MESH,
                        new systems.zlink.framework.locations.ZLinkPageRequest(100, tokenList1))
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);

        // Resolve sees owner-sc-c without needing another descriptor scan.
        fixture.provider.scanOverride =
                request -> {
                    throw new AssertionError("descriptor scan must not be needed for owner-sc-c");
                };
        assertEquals(
                Optional.of(
                        new PeerAuthorityFence(
                                peer2, 1, tokenC.ownerId(), tokenC.leaseGeneration())),
                fixture.resolve(peer2, 1));
    }

    @Test
    void retriedPageReusesSameOrderAndIsObserved() throws Exception {
        RoutingId peer1 = RoutingId.from("peer-rt-1");
        RoutingId peer2 = RoutingId.from("peer-rt-2");
        var fixture = new Fixture();
        fixture.claimAndPublish(peer1, 1, "owner-rt-1", 1);
        var tokenA = fixture.claimAndPublish(peer2, 1, "owner-rt-a", 1);
        assertEquals(
                Optional.of(
                        new PeerAuthorityFence(
                                peer2, 1, tokenA.ownerId(), tokenA.leaseGeneration())),
                fixture.resolve(peer2, 1));

        fixture.releaseOwnerLease("owner-rt-a");
        fixture.claimAndPublish(peer2, 1, "owner-rt-b", 2);
        String prefix = "mesh-node\0" + MESH + "\0";
        var allItems =
                ((ZLinkStoreScanPageResult)
                                fixture.backing
                                        .scan(
                                                new ZLinkStoreScanRequest(prefix, null, 100),
                                                () -> false)
                                        .toCompletableFuture()
                                        .get(5, TimeUnit.SECONDS))
                        .value()
                        .items();
        var cursor = new ZLinkStoreScanCursor("retry-page-2");
        var page1 =
                new ZLinkStoreScanPageResult(
                        new ZLinkStoreScanPage(List.of(allItems.get(0)), cursor, T0));
        var page2 =
                new ZLinkStoreScanPageResult(
                        new ZLinkStoreScanPage(List.of(allItems.get(1)), null, T0));
        fixture.provider.scanOverride =
                request ->
                        prefix.equals(request.prefix()) && request.cursor() == null
                                ? CompletableFuture.completedFuture(page1)
                                : null;
        String token =
                fixture.repo
                        .listMeshNodes(
                                MESH,
                                new systems.zlink.framework.locations.ZLinkPageRequest(100, null))
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS)
                        .continuationToken();

        // First attempt at page 2 fails; retry with the same token succeeds and must be observed.
        fixture.provider.scanOverride =
                request ->
                        prefix.equals(request.prefix()) && cursor.equals(request.cursor())
                                ? CompletableFuture.failedFuture(new StoreOutage())
                                : null;
        assertThrows(
                ExecutionException.class,
                () ->
                        fixture.repo
                                .listMeshNodes(
                                        MESH,
                                        new systems.zlink.framework.locations.ZLinkPageRequest(
                                                100, token))
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS));

        fixture.provider.scanOverride =
                request ->
                        prefix.equals(request.prefix()) && cursor.equals(request.cursor())
                                ? CompletableFuture.completedFuture(page2)
                                : null;
        fixture.repo
                .listMeshNodes(
                        MESH, new systems.zlink.framework.locations.ZLinkPageRequest(100, token))
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);

        // Old owner-rt-a must have been dropped by the retried page 2.
        fixture.provider.failReads.set(true);
        assertThrows(
                ExecutionException.class,
                () -> fixture.resolve(peer2, 1),
                "retried page must observe the new owner descriptor");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void readableRecordsOfAPageAreObservedWhenAnotherRecordIsUnreadable(boolean unreadableFirst)
            throws Exception {
        RoutingId peer = RoutingId.from("peer-page");
        var fixture = new Fixture();
        var before = fixture.claimAndPublish(peer, 1, "owner-page-a", 1);
        assertEquals(
                Optional.of(
                        new PeerAuthorityFence(
                                peer, 1, before.ownerId(), before.leaseGeneration())),
                fixture.resolve(peer, 1));
        fixture.releaseOwnerLease("owner-page-a");
        var after = fixture.claimAndPublish(peer, 1, "owner-page-b", 2);

        String prefix = "mesh-node\0" + MESH + "\0";
        var readable =
                ((ZLinkStoreScanPageResult)
                                fixture.backing
                                        .scan(
                                                new ZLinkStoreScanRequest(prefix, null, 100),
                                                () -> false)
                                        .toCompletableFuture()
                                        .get(5, TimeUnit.SECONDS))
                        .value()
                        .items()
                        .getFirst();
        var unreadable =
                new ZLinkStoreScanItem(
                        readable.key(),
                        new ZLinkStoreValue(
                                "not-json".getBytes(StandardCharsets.UTF_8),
                                new ZLinkStoreVersion("99"),
                                T0.plusSeconds(30),
                                T0));
        var records =
                unreadableFirst ? List.of(unreadable, readable) : List.of(readable, unreadable);
        fixture.provider.scanOverride =
                request ->
                        prefix.equals(request.prefix())
                                ? CompletableFuture.completedFuture(
                                        new ZLinkStoreScanPageResult(
                                                new ZLinkStoreScanPage(records, null, T0)))
                                : null;
        var failure =
                assertThrows(
                        ExecutionException.class,
                        () ->
                                fixture.repo
                                        .listMeshNodes(
                                                MESH,
                                                new systems.zlink.framework.locations
                                                        .ZLinkPageRequest(100, null))
                                        .toCompletableFuture()
                                        .get(5, TimeUnit.SECONDS));

        assertInstanceOf(IllegalStateException.class, failure.getCause());

        // The page is still unreadable, so the new owner can only come from the record just read.
        assertEquals(
                Optional.of(
                        new PeerAuthorityFence(peer, 1, after.ownerId(), after.leaseGeneration())),
                fixture.resolve(peer, 1));
    }

    @Test
    void originalVerificationReturnsEmptyWhenStoreReplacedBeforeFinish() throws Exception {
        RoutingId peer = RoutingId.from("peer-replace-mid");
        var backing = new ZLinkInMemoryLocationRepository(Clock.fixed(T0, ZoneOffset.UTC));
        var writer = new ZLinkProviderLocationRepository(backing);
        var claimed =
                (ZLinkOwnerLeaseClaimed)
                        writer.claimOwnerLease("owner-rm", Duration.ofDays(1))
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS);
        writer.updateMeshNode(
                        descriptor(peer, 1, 1, "owner-rm", claimed.token().leaseGeneration()),
                        ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);

        // Trigger storeReplaced() while verifyLease's applyLease holds synchronized(entry), so
        // state advances to epoch 1 while entry.removed is still false when finishValidation runs.
        var resolverRef = new AtomicReference<ZLinkMeshPeerAuthorityResolver>();
        var replaced = new AtomicBoolean();
        var repo = new ZLinkProviderLocationRepository(backing);
        var resolver =
                new ZLinkMeshPeerAuthorityResolver(
                        repo,
                        expiresAt -> {
                            var r = resolverRef.get();
                            if (r != null && replaced.compareAndSet(false, true)) {
                                Thread.ofVirtual().start(r::storeReplaced);
                                while (r.storeEpoch() == 0L) {
                                    Thread.onSpinWait();
                                }
                            }
                            return false;
                        });
        resolverRef.set(resolver);

        Optional<PeerAuthorityFence> result =
                resolver.resolve(MESH, peer, 1).toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertEquals(
                Optional.empty(),
                result,
                "in-flight verification from before storeReplaced must return empty");
    }

    @Test
    void waiterRevalidatesBeforeCompletingWhenOwnerChangesAfterLeaseRead() throws Exception {
        RoutingId peer = RoutingId.from("peer-waiter-revalidate");
        Queue<Runnable> queued = new ArrayDeque<>();
        Executor manualExecutor = queued::add;
        var fixture = new Fixture(manualExecutor);
        fixture.claimAndPublish(peer, 1, "owner-w-a", 1);

        // First read installs descriptor(owner-w-a) while its lease read is held.
        var leaseCall = new AtomicInteger();
        var firstLeaseEntered = new CompletableFuture<Void>();
        var holdFirstLease = new CompletableFuture<Void>();
        fixture.provider.readGate =
                key -> {
                    if (key.equals(ZLinkOwnerLeaseRecordCodec.key("owner-w-a"))
                            && leaseCall.incrementAndGet() == 1) {
                        firstLeaseEntered.complete(null);
                        return holdFirstLease;
                    }
                    return CompletableFuture.completedFuture(null);
                };

        var waiter = fixture.peerResolver.resolve(MESH, peer, 1).toCompletableFuture();
        firstLeaseEntered.get(5, TimeUnit.SECONDS);

        // A concurrent lease read for owner-w-a returns first and queues waiter completion
        // on manualExecutor without clearing inFlight.
        fixture.repo
                .readOwnerLease("owner-w-a", () -> false)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
        assertFalse(waiter.isDone());
        assertFalse(queued.isEmpty(), "lease observation must queue waiter completion");

        // Before the queued completion executes, a descriptor for owner-w-b is observed.
        fixture.releaseOwnerLease("owner-w-a");
        var tokenB = fixture.claimAndPublish(peer, 1, "owner-w-b", 2);
        fixture.resolvers.listMeshNodes(MESH).toCompletableFuture().get(5, TimeUnit.SECONDS);

        // Now run the queued completion for owner-w-a; it must NOT complete waiter with A.
        while (!queued.isEmpty()) {
            queued.remove().run();
        }
        assertFalse(
                waiter.isDone(),
                "queued completion must not return a superseded owner after descriptor changed");

        // Release the original held lease read; the original verification path sees the new
        // descriptor (owner-w-b) and finishes waiter with owner-w-b (never hangs).
        holdFirstLease.complete(null);
        assertEquals(
                Optional.of(
                        new PeerAuthorityFence(
                                peer, 1, tokenB.ownerId(), tokenB.leaseGeneration())),
                waiter.get(5, TimeUnit.SECONDS));
    }

    private static final class Fixture {
        final AtomicReference<Instant> confirmedStoreTime = new AtomicReference<>(T0);
        final ZLinkInMemoryLocationRepository backing =
                new ZLinkInMemoryLocationRepository(Clock.fixed(T0, ZoneOffset.UTC));
        final ZLinkProviderLocationRepository remoteWriter =
                new ZLinkProviderLocationRepository(backing);
        final ControllableProvider provider = new ControllableProvider(backing);
        final ZLinkProviderLocationRepository repo = new ZLinkProviderLocationRepository(provider);
        final ZLinkStoreLocationResolvers resolvers;
        final ZLinkMeshPeerAuthorityResolver peerResolver;

        Fixture() {
            this(null);
        }

        Fixture(Executor completionExecutor) {
            var options = new ZLinkLocationOptions();
            options.setPollingInterval(Duration.ofSeconds(30));
            this.resolvers =
                    new ZLinkStoreLocationResolvers(
                            ZLinkRegisteredLocationStores.fromUnified(repo), options);
            this.peerResolver =
                    completionExecutor == null
                            ? new ZLinkMeshPeerAuthorityResolver(
                                    repo,
                                    expiresAt -> !confirmedStoreTime.get().isBefore(expiresAt))
                            : new ZLinkMeshPeerAuthorityResolver(
                                    repo,
                                    expiresAt -> !confirmedStoreTime.get().isBefore(expiresAt),
                                    completionExecutor);
            repo.observePeerOwnerReads(peerResolver);
        }

        Optional<PeerAuthorityFence> resolve(RoutingId peer, long lifecycle) throws Exception {
            return peerResolver
                    .resolve(MESH, peer, lifecycle)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
        }

        ZLinkLocationOwnerToken claimAndPublish(
                RoutingId rid, long lifecycle, String ownerId, long revision) throws Exception {
            var claimed =
                    (ZLinkOwnerLeaseClaimed)
                            remoteWriter
                                    .claimOwnerLease(ownerId, Duration.ofSeconds(10))
                                    .toCompletableFuture()
                                    .get(5, TimeUnit.SECONDS);
            var desc =
                    descriptor(
                            rid, lifecycle, revision, ownerId, claimed.token().leaseGeneration());
            remoteWriter
                    .updateMeshNode(desc, ZLinkLocationWriteIntent.NEW_CLAIM)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            return claimed.token();
        }

        void releaseOwnerLease(String ownerId) throws Exception {
            var old =
                    remoteWriter
                            .readOwnerLease(ownerId, () -> false)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
            if (old
                    instanceof
                    systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseFound found) {
                remoteWriter
                        .releaseOwnerLease(found.token())
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
            }
        }

        ZLinkLocationOwnerToken replaceOwnerLeaseAndPublish(
                RoutingId rid, long lifecycle, String ownerId, long revision) throws Exception {
            releaseOwnerLease(ownerId);
            return claimAndPublish(rid, lifecycle, ownerId, revision);
        }
    }

    private static ZLinkMeshNodeDescriptor descriptor(
            RoutingId rid, long lifecycle, long revision, String ownerId, long leaseGeneration) {
        return new ZLinkMeshNodeDescriptor(
                MESH,
                rid,
                lifecycle,
                revision,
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

    private static final class ControllableProvider implements ZLinkLocationStore {
        private final ZLinkLocationStore delegate;
        final AtomicBoolean failReads = new AtomicBoolean();
        volatile Function<ZLinkStoreKey, CompletionStage<Void>> readGate =
                key -> CompletableFuture.completedFuture(null);
        volatile Function<ZLinkStoreKey, CompletionStage<ZLinkStoreReadResult>> readOverride =
                key -> null;
        volatile java.util.function.BiFunction<
                        ZLinkStoreKey, ZLinkStoreReadResult, ZLinkStoreReadResult>
                readTransform = (key, result) -> result;
        volatile Function<ZLinkStoreScanRequest, CompletionStage<ZLinkStoreScanResult>>
                scanOverride = request -> null;

        ControllableProvider(ZLinkLocationStore delegate) {
            this.delegate = delegate;
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            if (failReads.get()) {
                return CompletableFuture.failedFuture(new StoreOutage());
            }
            var override = readOverride.apply(key);
            if (override != null) {
                return override;
            }
            var gate = readGate.apply(key);
            return delegate.read(key, cancellation)
                    .thenCompose(
                            result -> gate.thenApply(ignored -> readTransform.apply(key, result)));
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            return delegate.write(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            if (failReads.get()) {
                return CompletableFuture.failedFuture(new StoreOutage());
            }
            var override = scanOverride.apply(request);
            if (override != null) {
                return override;
            }
            return delegate.scan(request, cancellation);
        }
    }
}
