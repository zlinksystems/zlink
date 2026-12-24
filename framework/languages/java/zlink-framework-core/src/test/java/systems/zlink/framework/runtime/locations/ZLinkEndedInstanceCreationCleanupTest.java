package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import static systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshotFixture.authoritySnapshot;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.binding.spot.MeshNodeState;
import systems.zlink.framework.runtime.internal.binding.spot.MeshNodeStatus;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityEntry;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityPage;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkPendingObjectCreation;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementAllocation;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementAllocationState;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementCapacityBundle;

import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

final class ZLinkEndedInstanceCreationCleanupTest {
    private static final String MESH_NAME = "game";
    private static final String STABLE_TYPE = "game.room";
    private static final String OWNER_ID = "owner-a";
    private static final long OWNER_LEASE_GENERATION = 31;
    private static final long NODE_GENERATION = 17;
    private static final long OBJECT_GENERATION = 5;
    private static final long AUTHORITY_GENERATION = 7;
    private static final RoutingId SPOT_RID = RoutingId.from("instance-room");
    private static final RoutingId NODE_RID = RoutingId.from("node-a");
    private static final String AUTHORITY_KEY = ZLinkAuthorityKeyCodec.spot(SPOT_RID.toString());

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(ZLinkPlacementAllocationState.class)
    void startupDoesNotPublishSteadyAuthorities(ZLinkPlacementAllocationState state)
            throws Exception {
        var page = new CompletableFuture<ZLinkAuthorityPage>();
        var store =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                getClass().getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, arguments) -> {
                                    if (method.getName().equals("list")) return page;
                                    throw new UnsupportedOperationException(method.getName());
                                });
        var node = new RecordedNode();
        var runtime = new ZLinkEndedInstanceCreationCleanup(store, Map.of(MESH_NAME, node.proxy()));
        var startup = runtime.start().toCompletableFuture();
        assertFalse(startup.isDone());
        var codec = new ZLinkServiceAuthorityPayloadCodec();
        var entry =
                entry(
                        "steady",
                        state,
                        codec.encodeInstance(
                                state == ZLinkPlacementAllocationState.PENDING
                                        ? ZLinkServiceAuthorityPayloadCodec.State.CREATING
                                        : ZLinkServiceAuthorityPayloadCodec.State.READY,
                                STABLE_TYPE,
                                SPOT_RID.toString(),
                                OWNER_ID,
                                OWNER_LEASE_GENERATION,
                                MESH_NAME,
                                NODE_RID,
                                NODE_GENERATION));
        CompletableFuture.runAsync(
                        () ->
                                page.complete(
                                        new ZLinkAuthorityPage(List.of(entry), Optional.empty())))
                .get(5, TimeUnit.SECONDS);
        startup.get(5, TimeUnit.SECONDS);
    }

    @Test
    void startupAsksTheStoreOnlyAboutUnfinishedCreationsOfOtherNodes() throws Exception {
        var otherRid = RoutingId.from("node-b");
        var codec = new ZLinkServiceAuthorityPayloadCodec();
        var pendingSpot = "other-pending";
        var readySpot = "other-ready";
        var pending =
                entry(
                        ZLinkAuthorityKeyCodec.spot(pendingSpot),
                        "pending-v1",
                        ZLinkPlacementAllocationState.PENDING,
                        otherRid,
                        Optional.of(
                                new ZLinkPendingObjectCreation(
                                        "reservation-b", null, new byte[0], 0)),
                        codec.encodeInstance(
                                ZLinkServiceAuthorityPayloadCodec.State.CREATING,
                                STABLE_TYPE,
                                pendingSpot,
                                OWNER_ID,
                                OWNER_LEASE_GENERATION,
                                MESH_NAME,
                                otherRid,
                                NODE_GENERATION));
        var ready =
                entry(
                        ZLinkAuthorityKeyCodec.spot(readySpot),
                        "ready-v1",
                        ZLinkPlacementAllocationState.ACTIVE,
                        otherRid,
                        Optional.empty(),
                        codec.encodeInstance(
                                ZLinkServiceAuthorityPayloadCodec.State.READY,
                                STABLE_TYPE,
                                readySpot,
                                OWNER_ID,
                                OWNER_LEASE_GENERATION,
                                MESH_NAME,
                                otherRid,
                                NODE_GENERATION));
        var releases = new AtomicInteger();
        var store =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                getClass().getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, arguments) -> {
                                    if (method.getName().equals("list")) {
                                        return CompletableFuture.completedFuture(
                                                new ZLinkAuthorityPage(
                                                        List.of(pending, ready), Optional.empty()));
                                    }
                                    if (method.getName().equals("releaseEndedReservation")) {
                                        releases.incrementAndGet();
                                        return CompletableFuture.completedFuture(true);
                                    }
                                    throw new UnsupportedOperationException(method.getName());
                                });
        var node = new RecordedNode();
        var runtime = new ZLinkEndedInstanceCreationCleanup(store, Map.of(MESH_NAME, node.proxy()));
        runtime.start().toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertEquals(1, releases.get());
    }

    @Test
    void startupScanExpiryFailsAdmission() {
        var store =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                getClass().getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, arguments) ->
                                        CompletableFuture.completedFuture(
                                                new systems.zlink.framework.runtime.internal
                                                        .locations.ZLinkAuthorityScanExpired()));
        var runtime = new ZLinkEndedInstanceCreationCleanup(store, Map.of());
        var failure =
                org.junit.jupiter.api.Assertions.assertThrows(
                        java.util.concurrent.CompletionException.class,
                        () -> runtime.start().toCompletableFuture().join());
        assertEquals("authority scan expired", failure.getCause().getMessage());
    }

    @Test
    void startupStoreFailureIsPreserved() {
        var storeFailure = new IllegalStateException("startup store unavailable");
        var store =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                getClass().getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, arguments) ->
                                        CompletableFuture.failedFuture(storeFailure));
        var cleanup = new ZLinkEndedInstanceCreationCleanup(store, Map.of());
        var failure =
                org.junit.jupiter.api.Assertions.assertThrows(
                        java.util.concurrent.CompletionException.class,
                        () -> cleanup.start().toCompletableFuture().join());
        org.junit.jupiter.api.Assertions.assertSame(storeFailure, failure.getCause());
    }

    private static ZLinkAuthorityEntry entry(
            String storeVersion, ZLinkPlacementAllocationState state, byte[] payload) {
        return entry(AUTHORITY_KEY, storeVersion, state, NODE_RID, Optional.empty(), payload);
    }

    private static ZLinkAuthorityEntry entry(
            String key,
            String storeVersion,
            ZLinkPlacementAllocationState state,
            RoutingId targetRid,
            Optional<ZLinkPendingObjectCreation> pendingCreation,
            byte[] payload) {
        return new ZLinkAuthorityEntry(
                key,
                authoritySnapshot(
                        storeVersion,
                        payload,
                        OBJECT_GENERATION,
                        AUTHORITY_GENERATION,
                        OWNER_ID,
                        OWNER_LEASE_GENERATION,
                        new ZLinkPlacementAllocation(
                                state,
                                ZLinkPlacementObjectKind.INSTANCE_SPOT,
                                STABLE_TYPE,
                                new ZLinkMeshNodeDescriptorKey(MESH_NAME, targetRid),
                                NODE_GENERATION,
                                ZLinkPlacementCapacityBundle.spot(
                                        ZLinkPlacementObjectKind.INSTANCE_SPOT, STABLE_TYPE, 1)),
                        pendingCreation,
                        Instant.EPOCH));
    }

    private static final class RecordedNode {
        ZLinkInternalMeshNode proxy() {
            return (ZLinkInternalMeshNode)
                    Proxy.newProxyInstance(
                            ZLinkInternalMeshNode.class.getClassLoader(),
                            new Class<?>[] {ZLinkInternalMeshNode.class},
                            (proxy, method, arguments) -> {
                                switch (method.getName()) {
                                    case "routingId" -> {
                                        return NODE_RID;
                                    }
                                    case "lifecycleGeneration" -> {
                                        return NODE_GENERATION;
                                    }
                                    case "status" -> {
                                        return new MeshNodeStatus(
                                                MeshNodeState.READY,
                                                NODE_RID,
                                                MESH_NAME,
                                                "",
                                                NODE_GENERATION,
                                                41,
                                                0,
                                                0,
                                                0,
                                                0,
                                                0,
                                                0,
                                                0,
                                                0,
                                                0);
                                    }
                                    case "name" -> {
                                        return "recorded-node";
                                    }
                                    case "toString" -> {
                                        return "RecordedNode";
                                    }
                                    case "hashCode" -> {
                                        return System.identityHashCode(proxy);
                                    }
                                    case "equals" -> {
                                        return proxy == arguments[0];
                                    }
                                    default -> {}
                                }
                                return null;
                            });
        }
    }
}
