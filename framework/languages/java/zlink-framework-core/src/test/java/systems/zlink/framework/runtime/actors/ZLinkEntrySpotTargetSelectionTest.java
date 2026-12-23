package systems.zlink.framework.runtime.actors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import static systems.zlink.framework.runtime.actors.ActorPlacementFixture.descriptor;
import static systems.zlink.framework.runtime.actors.ActorPlacementFixture.peer;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.RepeatedTest;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.ZLinkCapacityUsage;
import systems.zlink.framework.locations.ZLinkLocationPage;
import systems.zlink.framework.runtime.binding.ZLinkJavaDurableRequest;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerEntry;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerState;
import systems.zlink.framework.runtime.internal.locations.ZLinkAutoConnectType;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistryTestAccess;
import systems.zlink.framework.runtime.locations.ZLinkCandidateLeaseFixture.Lease;
import systems.zlink.framework.testsupport.ZLinkTestRepeat.RepeatTest;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

final class ZLinkEntrySpotTargetSelectionTest {
    private static final RoutingId REMOTE = RoutingId.from("remote-node");
    private static final RoutingId FULL = RoutingId.from("local-node");
    private static final RoutingId NO_ENTRY = RoutingId.from("no-entry");
    private static final Duration DEADLINE = Duration.ofMillis(100);

    private final AtomicLong clock = new AtomicLong();
    private final AtomicInteger scans = new AtomicInteger();
    private List<MeshPeerEntry> peers = List.of(peer(REMOTE, MeshPeerState.CONNECTING, 1));
    private List<ZLinkMeshNodeDescriptor> storeRows = List.of();
    private final ZLinkMeshNodeDescriptor candidate = descriptor(REMOTE, 1);
    private final ZLinkServiceOperationRegistry operations =
            new ZLinkServiceOperationRegistry(
                    new IllegalStateException("closed"),
                    () ->
                            ZLinkJavaDurableRequest.requestFailure(
                                    new TimeoutException("Join deadline")),
                    clock::get);
    private final ActorPlacementFixture fixture =
            ActorPlacementFixture.create(
                    request -> {
                        scans.incrementAndGet();
                        return CompletableFuture.completedFuture(
                                new ZLinkLocationPage<>(storeRows, null));
                    },
                    Lease.LIVE,
                    new AtomicInteger(),
                    () -> peers,
                    operations);

    @AfterEach
    void close() {
        operations.close();
        fixture.discovery().close();
    }

    @RepeatedTest(40)
    void waitsForAdmissionOfObservedCandidateWithoutReadingStore() throws Exception {
        publishCandidate();
        var selected = select();
        assertFalse(selected.isDone());

        admitCandidateAndPublish();
        assertEquals(REMOTE, selected.get(5, TimeUnit.SECONDS).nodeRid());
        assertEquals(0, scans.get(), "known eligible candidate waits on shared discovery");
    }

    @RepeatTest(40)
    void waitingForAdmissionEndsAtJoinDeadline() throws Exception {
        storeRows = List.of(candidate);
        publishCandidate();
        var selected = select();
        assertFalse(selected.isDone());

        clock.set(DEADLINE.toNanos());
        assertFailure(selected, ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED);

        admitCandidateAndPublish();
        assertFailure(selected, ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED);
        assertEquals(0, scans.get(), "waiting through expiry must not read the Store");
    }

    @RepeatedTest(40)
    void emptyDiscoveryRefreshesStoreOnceBeforeUnavailable() throws Exception {
        publishEmptyScan();
        var selected = select();

        assertFailure(selected, ZLinkFrameworkErrorKind.UNAVAILABLE);
        assertEquals(2, scans.get(), "initial observation plus exactly one Join refresh");
    }

    @RepeatedTest(40)
    void refreshExcludesCandidateWithFullActorCapacity() throws Exception {
        refreshSelectsEligibleCandidate(
                descriptor(FULL, 1, 1, true, new ZLinkCapacityUsage(1, 0, 1)));
    }

    @RepeatedTest(40)
    void refreshExcludesCandidateWithoutEntryAcceptance() throws Exception {
        refreshSelectsEligibleCandidate(
                descriptor(NO_ENTRY, 1, 1, false, new ZLinkCapacityUsage(0, 0, 8)));
    }

    private void refreshSelectsEligibleCandidate(ZLinkMeshNodeDescriptor ineligible)
            throws Exception {
        publishEmptyScan();
        var admitted = peer(ineligible.rid(), MeshPeerState.ADMITTED, 1);
        peers = List.of(peer(REMOTE, MeshPeerState.CONNECTING, 1), admitted);
        storeRows = List.of(candidate, ineligible);
        var selected = select();

        peers = List.of(peer(REMOTE, MeshPeerState.ADMITTED, 1), admitted);
        publishCandidate();
        assertEquals(REMOTE, selected.get(5, TimeUnit.SECONDS).nodeRid());
        assertEquals(2, scans.get(), "the refreshed observation is reused after admission");
    }

    private CompletableFuture<ZLinkActorRuntime.EntrySpotTarget> select() throws Exception {
        var selected =
                fixture.coordinator()
                        .selectEntrySpotTarget("player", DEADLINE)
                        .toCompletableFuture();
        ZLinkServiceOperationRegistryTestAccess.ownerLane(operations)
                .runAsync(() -> {})
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
        return selected;
    }

    private void publishEmptyScan() {
        fixture.discovery()
                .listPeers(ZLinkAutoConnectType.ROUTE_MESH, "mesh", null)
                .toCompletableFuture()
                .join();
    }

    private void admitCandidateAndPublish() {
        peers = List.of(peer(REMOTE, MeshPeerState.ADMITTED, 1));
        publishCandidate();
    }

    private void publishCandidate() {
        fixture.discovery().observePublishedMeshNode(candidate).toCompletableFuture().join();
    }

    private static void assertFailure(CompletableFuture<?> selected, ZLinkFrameworkErrorKind kind) {
        var failure =
                assertThrows(ExecutionException.class, () -> selected.get(5, TimeUnit.SECONDS));
        assertEquals(
                kind, assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
    }
}
