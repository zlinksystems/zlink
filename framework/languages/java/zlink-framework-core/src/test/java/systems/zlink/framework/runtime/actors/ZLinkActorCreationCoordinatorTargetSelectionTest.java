package systems.zlink.framework.runtime.actors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.runtime.actors.ActorPlacementFixture.descriptor;
import static systems.zlink.framework.runtime.actors.ActorPlacementFixture.peer;
import static systems.zlink.framework.runtime.actors.ActorPlacementFixture.status;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.framework.actors.ActorRef;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.ZLinkLocationPage;
import systems.zlink.framework.locations.ZLinkPageRequest;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.binding.spot.MeshNodeState;
import systems.zlink.framework.runtime.internal.binding.spot.MeshNodeStatus;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerEntry;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerState;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.locations.ZLinkCandidateLeaseFixture;
import systems.zlink.framework.runtime.locations.ZLinkCandidateLeaseFixture.Lease;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

final class ZLinkActorCreationCoordinatorTargetSelectionTest {
    private final ZLinkServiceOperationRegistry operations = new ZLinkServiceOperationRegistry();

    @AfterEach
    void closeOperations() {
        operations.close();
    }

    @Test
    void anUnknownSecondSubmissionDoesNotReplayTheFirstExclusion() {
        assertPlacementAfterExclusion(false, false);
    }

    @Test
    void aStoredExclusionAfterReplyLossAllowsCreationAtTheNextTarget() {
        assertPlacementAfterExclusion(true, false);
    }

    @Test
    void aStoredCreationAfterSecondReplyLossIsReturned() {
        assertPlacementAfterExclusion(false, true);
    }

    private void assertPlacementAfterExclusion(boolean lostFirstReply, boolean lostSecondReply) {
        var attempts = new java.util.ArrayList<RoutingId>();
        var targets =
                List.of(RoutingId.from("one"), RoutingId.from("two"), RoutingId.from("three"));
        var disconnected =
                new ZLinkServiceM6BWireCodec()
                        .encodeCreationOperationTerminal(
                                new ZLinkServiceM6BWireCodec.ActorCreationTerminal(
                                        RequestResult.INTERNAL_ERROR.value(),
                                        FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE,
                                        null,
                                        null));
        var unknown = new IllegalStateException("The second submission has no reply");
        var fixture =
                ActorPlacementFixture.create(
                        request ->
                                CompletableFuture.completedFuture(
                                        new ZLinkLocationPage<>(
                                                targets.stream()
                                                        .map(rid -> descriptor(rid, 1))
                                                        .toList(),
                                                null)),
                        Lease.LIVE,
                        new AtomicInteger(),
                        () ->
                                targets.stream()
                                        .map(rid -> peer(rid, MeshPeerState.ADMITTED, 1))
                                        .toList(),
                        operations,
                        (target, save) -> {
                            attempts.add(target);
                            if (attempts.size() == 1) {
                                save.accept(disconnected);
                                if (lostFirstReply)
                                    return CompletableFuture.failedFuture(
                                            new IllegalStateException("The first reply was lost"));
                                return CompletableFuture.completedFuture(
                                        new ZLinkInternalMeshNode.ActorCreateResponse(
                                                disconnected));
                            }
                            if (!lostFirstReply && !lostSecondReply)
                                return CompletableFuture.failedFuture(unknown);
                            var created =
                                    new ZLinkServiceM6BWireCodec()
                                            .encodeCreationOperationTerminal(
                                                    new ZLinkServiceM6BWireCodec
                                                            .ActorCreationTerminal(
                                                            RequestResult.OK.value(),
                                                            0,
                                                            new ZLinkServiceM6BWireCodec
                                                                    .ActorCreateTerminal(
                                                                    ZLinkServiceM6BWireCodec
                                                                            .ActorCreateResult
                                                                            .CREATED,
                                                                    new ActorRef(
                                                                            "new-actor",
                                                                            1,
                                                                            "mesh",
                                                                            target)),
                                                            null));
                            save.accept(created);
                            if (lostSecondReply) return CompletableFuture.failedFuture(unknown);
                            return CompletableFuture.completedFuture(
                                    new ZLinkInternalMeshNode.ActorCreateResponse(created));
                        });
        fixture.discovery()
                .listPeers(
                        systems.zlink.framework.runtime.internal.locations.ZLinkAutoConnectType
                                .ROUTE_MESH,
                        "mesh",
                        null)
                .toCompletableFuture()
                .join();
        var result =
                fixture.coordinator()
                        .submit(
                                "new-actor",
                                "player",
                                systems.zlink.framework.messaging.ZLinkMessage.of("create"),
                                false,
                                Duration.ofSeconds(5),
                                null)
                        .toCompletableFuture();
        if (lostFirstReply || lostSecondReply) {
            var created =
                    org.junit.jupiter.api.Assertions.assertInstanceOf(
                            ZLinkActorCreateResult.Created.class, result.join());
            assertEquals(attempts.getLast(), created.actor().nodeRid());
        } else {
            var failure = assertThrows(CompletionException.class, result::join);
            org.junit.jupiter.api.Assertions.assertSame(unknown, failure.getCause());
        }
        assertEquals(2, attempts.size());
        org.junit.jupiter.api.Assertions.assertNotEquals(attempts.getFirst(), attempts.getLast());
    }

    @RepeatedTest(40)
    void emptyStoreRefreshIsImmediatelyUnavailable() throws Exception {
        var reads = new AtomicInteger();
        var fixture =
                fixture(
                        request -> {
                            reads.incrementAndGet();
                            return CompletableFuture.completedFuture(
                                    new ZLinkLocationPage<>(List.of(), null));
                        });
        fixture.discovery()
                .listPeers(
                        systems.zlink.framework.runtime.internal.locations.ZLinkAutoConnectType
                                .ROUTE_MESH,
                        "mesh",
                        null)
                .toCompletableFuture()
                .join();
        var selected = creationTarget(fixture).toCompletableFuture();
        assertTrue(selected.isDone(), "empty discovery must not wait for the deadline");
        var failure = assertThrows(CompletionException.class, selected::join);
        assertEquals(
                ZLinkFrameworkErrorKind.UNAVAILABLE,
                ((ZLinkFrameworkException) failure.getCause()).kind());
        assertEquals(2, reads.get(), "empty discovery permits one Store list before Unavailable");
    }

    @RepeatedTest(40)
    void preparingWaitsForSharedDiscoveryPublication() throws Exception {
        var rows =
                new java.util.concurrent.atomic.AtomicReference<List<ZLinkMeshNodeDescriptor>>(
                        List.of(
                                withState(
                                        descriptor(RoutingId.from("local-node"), 100),
                                        ZLinkFrameworkRuntimeState.PREPARING)));
        var reads = new AtomicInteger();
        var fixture =
                fixture(
                        request -> {
                            reads.incrementAndGet();
                            return CompletableFuture.completedFuture(
                                    new ZLinkLocationPage<>(rows.get(), null));
                        });
        var resolver = fixture.discovery();
        resolver.listPeers(
                        systems.zlink.framework.runtime.internal.locations.ZLinkAutoConnectType
                                .ROUTE_MESH,
                        "mesh",
                        null)
                .toCompletableFuture()
                .join();
        var selected = creationTarget(fixture).toCompletableFuture();
        assertFalse(selected.isDone());
        assertEquals(1, reads.get(), "waiting requests must not re-list the Store");
        rows.set(List.of(descriptor(RoutingId.from("local-node"), 100)));
        resolver.listPeers(
                        systems.zlink.framework.runtime.internal.locations.ZLinkAutoConnectType
                                .ROUTE_MESH,
                        "mesh",
                        null)
                .toCompletableFuture()
                .join();
        assertEquals(RoutingId.from("local-node"), selected.join().rid());
        assertEquals(2, reads.get());
    }

    private static java.util.concurrent.CompletionStage<ZLinkMeshNodeDescriptor> creationTarget(
            ActorPlacementFixture fixture) {
        return fixture.coordinator().selectTarget("player", java.util.Set.of(), null);
    }

    private static ZLinkMeshNodeDescriptor withState(
            ZLinkMeshNodeDescriptor d, ZLinkFrameworkRuntimeState state) {
        return new ZLinkMeshNodeDescriptor(
                d.meshName(),
                d.rid(),
                d.lifecycleGeneration(),
                d.descriptorRevision(),
                d.endpoint(),
                d.channelWeights(),
                d.applicationVersion(),
                d.objectCapabilities(),
                d.objectRole(),
                d.entrySpotId(),
                d.placementWeight(),
                d.capacity(),
                d.activationConcurrency(),
                d.maintenanceWave(),
                state,
                d.securityIdentity(),
                d.ownerId(),
                d.leaseGeneration(),
                d.updatedAt());
    }

    @Test
    void targetSelectionConsumesEmptyAndTrailingDescriptorPages() throws Exception {
        AtomicInteger pages = new AtomicInteger(-1);
        var fixture =
                fixture(
                        request -> {
                            int page = pages.getAndIncrement();
                            if (page < 0)
                                return CompletableFuture.completedFuture(
                                        new ZLinkLocationPage<>(List.of(), null));
                            assertEquals(
                                    page == 0 ? null : "page-" + page, request.continuationToken());
                            return CompletableFuture.completedFuture(
                                    new ZLinkLocationPage<>(
                                            page == 1
                                                    ? List.of(
                                                            descriptor(
                                                                    RoutingId.from("local-node"),
                                                                    1))
                                                    : List.of(),
                                            page < 2 ? "page-" + (page + 1) : null));
                        });

        fixture.discovery()
                .listPeers(
                        systems.zlink.framework.runtime.internal.locations.ZLinkAutoConnectType
                                .ROUTE_MESH,
                        "mesh",
                        null)
                .toCompletableFuture()
                .join();

        var selected =
                fixture.coordinator()
                        .selectEntrySpotTarget("player", Duration.ofSeconds(1))
                        .toCompletableFuture()
                        .join();

        assertEquals(RoutingId.from("local-node"), selected.nodeRid());
        assertEquals(3, pages.get());
    }

    @Test
    void discoveryPreservesFailureAfterAnEligibleDescriptorPage() throws Exception {
        var failure = new IllegalStateException("descriptor continuation failed");
        var fixture =
                fixture(
                        request ->
                                request.continuationToken() == null
                                        ? CompletableFuture.completedFuture(
                                                new ZLinkLocationPage<>(
                                                        List.of(
                                                                descriptor(
                                                                        RoutingId.from(
                                                                                "local-node"),
                                                                        1)),
                                                        "next"))
                                        : CompletableFuture.failedFuture(failure));

        var thrown =
                assertThrows(
                        CompletionException.class,
                        () ->
                                fixture.discovery()
                                        .listPeers(
                                                systems.zlink.framework.runtime.internal.locations
                                                        .ZLinkAutoConnectType.ROUTE_MESH,
                                                "mesh",
                                                null)
                                        .toCompletableFuture()
                                        .join());

        assertEquals(failure, thrown.getCause());
    }

    @ParameterizedTest
    @EnumSource(
            value = Lease.class,
            names = {"MISSING", "EXPIRED", "REPLACED", "WRONG_OWNER", "LIVE", "CORRUPT", "FAILED"})
    void newActorCandidatesRequireLiveOwner(Lease lease) throws Exception {
        var sideEffects = new AtomicInteger();
        var fixture =
                fixture(
                        request ->
                                CompletableFuture.completedFuture(
                                        new ZLinkLocationPage<>(
                                                List.of(
                                                        descriptor(
                                                                RoutingId.from("local-node"), 1)),
                                                null)),
                        lease,
                        sideEffects);
        var refreshed =
                fixture.discovery()
                        .listPeers(
                                systems.zlink.framework.runtime.internal.locations
                                        .ZLinkAutoConnectType.ROUTE_MESH,
                                "mesh",
                                null)
                        .toCompletableFuture();
        if (lease == Lease.FAILED || lease == Lease.CORRUPT) {
            var failure = assertThrows(CompletionException.class, refreshed::join);
            if (lease == Lease.FAILED)
                org.junit.jupiter.api.Assertions.assertSame(
                        ZLinkCandidateLeaseFixture.READ_FAILURE, failure.getCause());
            else
                assertEquals(
                        ZLinkFrameworkErrorKind.INTERNAL_FAILURE,
                        ((ZLinkFrameworkException) failure.getCause()).kind());
            assertEquals(0, sideEffects.get());
            return;
        }
        refreshed.join();
        var selection = creationTarget(fixture).toCompletableFuture();
        if (lease == Lease.LIVE) {
            assertEquals(RoutingId.from("local-node"), selection.join().rid());
        } else {
            var failure = assertThrows(CompletionException.class, selection::join);
            if (lease == Lease.FAILED)
                org.junit.jupiter.api.Assertions.assertSame(
                        ZLinkCandidateLeaseFixture.READ_FAILURE, failure.getCause());
            else
                assertEquals(
                        lease == Lease.CORRUPT
                                ? ZLinkFrameworkErrorKind.INTERNAL_FAILURE
                                : ZLinkFrameworkErrorKind.UNAVAILABLE,
                        ((ZLinkFrameworkException) failure.getCause()).kind());
            var create =
                    fixture.coordinator()
                            .submit(
                                    "new-actor",
                                    "player",
                                    systems.zlink.framework.messaging.ZLinkMessage.of("create"),
                                    false,
                                    Duration.ofSeconds(1),
                                    null)
                            .toCompletableFuture();
            var createFailure = assertThrows(CompletionException.class, create::join);
            if (lease == Lease.FAILED)
                org.junit.jupiter.api.Assertions.assertSame(
                        ZLinkCandidateLeaseFixture.READ_FAILURE, createFailure.getCause());
            else
                assertEquals(
                        lease == Lease.CORRUPT
                                ? ZLinkFrameworkErrorKind.INTERNAL_FAILURE
                                : ZLinkFrameworkErrorKind.UNAVAILABLE,
                        ((ZLinkFrameworkException) createFailure.getCause()).kind());
            assertEquals(
                    0,
                    sideEffects.get(),
                    "excluded candidate must not reserve or activate an Actor");
        }
    }

    private ActorPlacementFixture fixture(
            Function<
                            ZLinkPageRequest,
                            CompletableFuture<ZLinkLocationPage<ZLinkMeshNodeDescriptor>>>
                    pages) {
        return fixture(pages, Lease.LIVE);
    }

    private ActorPlacementFixture fixture(
            Function<
                            ZLinkPageRequest,
                            CompletableFuture<ZLinkLocationPage<ZLinkMeshNodeDescriptor>>>
                    pages,
            Lease lease) {
        return fixture(pages, lease, new AtomicInteger());
    }

    private ActorPlacementFixture fixture(
            Function<
                            ZLinkPageRequest,
                            CompletableFuture<ZLinkLocationPage<ZLinkMeshNodeDescriptor>>>
                    pages,
            Lease lease,
            AtomicInteger sideEffects) {
        return ActorPlacementFixture.create(pages, lease, sideEffects, List::of, operations);
    }

    @Test
    void zeroWeightLocalNodeDoesNotOverrideRemotePlacement() {
        var local = RoutingId.from("local-node");
        var remote = RoutingId.from("remote-node");
        var candidates =
                systems.zlink.framework.runtime.locations.ZLinkStoreLocationResolvers
                        .classifyPlacement(
                                List.of(descriptor(local, 0), descriptor(remote, 100)),
                                ZLinkPlacementObjectKind.ACTOR,
                                "player",
                                source(
                                        status(local, MeshNodeState.READY, 1),
                                        List.of(peer(remote, MeshPeerState.ADMITTED, 1))),
                                java.util.Set.of())
                        .candidates();
        assertEquals(List.of(descriptor(remote, 100)), candidates);
    }

    @Test
    void localTargetRequiresReadyStatusAndExactGeneration() {
        RoutingId local = RoutingId.from("local-node");
        ZLinkMeshNodeDescriptor candidate = descriptor(local, 1, 7);
        MeshNodeStatus ready = status(local, MeshNodeState.READY, 7);

        assertTrue(isExactReadyTarget(candidate, ready, List.of()));
        assertFalse(isExactReadyTarget(descriptor(local, 1, 8), ready, List.of()));
        assertFalse(
                isExactReadyTarget(candidate, status(local, MeshNodeState.STARTED, 7), List.of()));
    }

    @Test
    void remoteTargetRequiresAdmittedPeerWithExactGeneration() {
        RoutingId local = RoutingId.from("local-node");
        RoutingId remote = RoutingId.from("remote-node");
        ZLinkMeshNodeDescriptor candidate = descriptor(remote, 1, 7);
        MeshNodeStatus localStatus = status(local, MeshNodeState.READY, 3);

        assertTrue(
                isExactReadyTarget(
                        candidate, localStatus, List.of(peer(remote, MeshPeerState.ADMITTED, 7))));
        assertFalse(
                isExactReadyTarget(
                        candidate,
                        localStatus,
                        List.of(peer(remote, MeshPeerState.CONNECTING, 7))));
        assertFalse(
                isExactReadyTarget(
                        candidate, localStatus, List.of(peer(remote, MeshPeerState.ADMITTED, 6))));
    }

    private static boolean isExactReadyTarget(
            ZLinkMeshNodeDescriptor descriptor, MeshNodeStatus status, List<MeshPeerEntry> peers) {
        return !systems.zlink.framework.runtime.locations.ZLinkStoreLocationResolvers
                .classifyPlacement(
                        List.of(descriptor),
                        ZLinkPlacementObjectKind.ACTOR,
                        "player",
                        source(status, peers),
                        java.util.Set.of())
                .candidates()
                .isEmpty();
    }

    private static ZLinkInternalMeshNode source(MeshNodeStatus status, List<MeshPeerEntry> peers) {
        return (ZLinkInternalMeshNode)
                Proxy.newProxyInstance(
                        ZLinkInternalMeshNode.class.getClassLoader(),
                        new Class<?>[] {ZLinkInternalMeshNode.class},
                        (proxy, method, args) ->
                                switch (method.getName()) {
                                    case "status" -> status;
                                    case "peers" -> peers;
                                    default -> throw new AssertionError(method.getName());
                                });
    }
}
