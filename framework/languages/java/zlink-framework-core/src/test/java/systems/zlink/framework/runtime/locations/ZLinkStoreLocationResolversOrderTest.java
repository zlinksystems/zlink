package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locations.*;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.locations.*;

import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

final class ZLinkStoreLocationResolversOrderTest {
    private static final String MESH = "mesh-order";
    private static final RoutingId NODE_A = RoutingId.from("node-a");
    private static final RoutingId NODE_B = RoutingId.from("node-b");

    @Test
    void placementKeepsResultsOfLaterStartedScanWhenEarlierScanFinishesFirst() throws Exception {
        Instant now = Instant.now();
        var nodeA = descriptor(NODE_A, 1L, now);
        var nodeB = descriptor(NODE_B, 1L, now);
        var firstScan = new CompletableFuture<ZLinkLocationPage<ZLinkMeshNodeDescriptor>>();
        var secondScan = new CompletableFuture<ZLinkLocationPage<ZLinkMeshNodeDescriptor>>();
        var scans = new AtomicInteger();
        var store =
                repository(
                        (method, arguments) ->
                                switch (method) {
                                    case "listMeshNodes" ->
                                            scans.incrementAndGet() == 1 ? firstScan : secondScan;
                                    case "readOwnerLease" ->
                                            CompletableFuture.completedFuture(
                                                    new ZLinkOwnerLeaseFound(
                                                            new ZLinkLocationOwnerToken(
                                                                    (String) arguments[0], 1L),
                                                            now.plusSeconds(30),
                                                            now));
                                    default -> throw new UnsupportedOperationException(method);
                                });
        try (var resolver =
                new ZLinkStoreLocationResolvers(
                        ZLinkRegisteredLocationStores.fromUnified(store),
                        new ZLinkLocationOptions())) {
            var source = readySource(NODE_A, 1L, NODE_B, 1L);
            var earlier =
                    resolver.listPeers(ZLinkAutoConnectType.SPOT_MESH, MESH, null)
                            .toCompletableFuture();
            var later =
                    resolver.listPeers(ZLinkAutoConnectType.SPOT_MESH, MESH, null)
                            .toCompletableFuture();

            firstScan.complete(new ZLinkLocationPage<>(List.of(nodeA), null));
            assertEquals(
                    List.of(NODE_A),
                    earlier.get(5, TimeUnit.SECONDS).stream()
                            .map(ZLinkAutoConnectPeer::nodeRid)
                            .toList());
            assertEquals(
                    NODE_A,
                    resolver.selectPlacement(
                                    MESH,
                                    ZLinkPlacementObjectKind.ACTOR,
                                    "player",
                                    source,
                                    Set.of(),
                                    null)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS)
                            .rid());

            secondScan.complete(new ZLinkLocationPage<>(List.of(nodeA, nodeB), null));
            assertEquals(
                    Set.of(NODE_A, NODE_B),
                    later.get(5, TimeUnit.SECONDS).stream()
                            .map(ZLinkAutoConnectPeer::nodeRid)
                            .collect(java.util.stream.Collectors.toSet()));
            assertEquals(
                    NODE_B,
                    resolver.selectPlacement(
                                    MESH,
                                    ZLinkPlacementObjectKind.ACTOR,
                                    "player",
                                    source,
                                    Set.of(new ZLinkMeshNodeDescriptorKey(MESH, NODE_A)),
                                    null)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS)
                            .rid());
        }
    }

    @Test
    void placementKeepsResultsOfLaterStartedScanWhenEarlierScanFinishesLast() throws Exception {
        Instant now = Instant.now();
        var nodeA = descriptor(NODE_A, 1L, now);
        var nodeB = descriptor(NODE_B, 1L, now);
        var firstScan = new CompletableFuture<ZLinkLocationPage<ZLinkMeshNodeDescriptor>>();
        var secondScan = new CompletableFuture<ZLinkLocationPage<ZLinkMeshNodeDescriptor>>();
        var scans = new AtomicInteger();
        var store =
                repository(
                        (method, arguments) ->
                                switch (method) {
                                    case "listMeshNodes" ->
                                            scans.incrementAndGet() == 1 ? firstScan : secondScan;
                                    case "readOwnerLease" ->
                                            CompletableFuture.completedFuture(
                                                    new ZLinkOwnerLeaseFound(
                                                            new ZLinkLocationOwnerToken(
                                                                    (String) arguments[0], 1L),
                                                            now.plusSeconds(30),
                                                            now));
                                    default -> throw new UnsupportedOperationException(method);
                                });
        try (var resolver =
                new ZLinkStoreLocationResolvers(
                        ZLinkRegisteredLocationStores.fromUnified(store),
                        new ZLinkLocationOptions())) {
            var source = readySource(NODE_A, 1L, NODE_B, 1L);
            var earlier =
                    resolver.listPeers(ZLinkAutoConnectType.SPOT_MESH, MESH, null)
                            .toCompletableFuture();
            var later =
                    resolver.listPeers(ZLinkAutoConnectType.SPOT_MESH, MESH, null)
                            .toCompletableFuture();

            secondScan.complete(new ZLinkLocationPage<>(List.of(nodeB), null));
            assertEquals(
                    List.of(NODE_B),
                    later.get(5, TimeUnit.SECONDS).stream()
                            .map(ZLinkAutoConnectPeer::nodeRid)
                            .toList());
            assertEquals(
                    NODE_B,
                    resolver.selectPlacement(
                                    MESH,
                                    ZLinkPlacementObjectKind.ACTOR,
                                    "player",
                                    source,
                                    Set.of(),
                                    null)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS)
                            .rid());

            firstScan.complete(new ZLinkLocationPage<>(List.of(nodeA), null));
            assertEquals(
                    List.of(NODE_B),
                    earlier.get(5, TimeUnit.SECONDS).stream()
                            .map(ZLinkAutoConnectPeer::nodeRid)
                            .toList());
            assertEquals(
                    NODE_B,
                    resolver.selectPlacement(
                                    MESH,
                                    ZLinkPlacementObjectKind.ACTOR,
                                    "player",
                                    source,
                                    Set.of(),
                                    null)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS)
                            .rid());
        }
    }

    @Test
    void placementKeepsOwnMeshNodeWhenEarlierScanCompletesWithoutIt() throws Exception {
        Instant now = Instant.now();
        var own = descriptor(NODE_A, 1L, now);
        var other = descriptor(NODE_B, 1L, now);
        var earlierScan = new CompletableFuture<ZLinkLocationPage<ZLinkMeshNodeDescriptor>>();
        var store =
                repository(
                        (method, arguments) ->
                                switch (method) {
                                    case "listMeshNodes" -> earlierScan;
                                    case "readOwnerLease" ->
                                            CompletableFuture.completedFuture(
                                                    new ZLinkOwnerLeaseFound(
                                                            new ZLinkLocationOwnerToken(
                                                                    (String) arguments[0], 1L),
                                                            now.plusSeconds(30),
                                                            now));
                                    default -> throw new UnsupportedOperationException(method);
                                });
        try (var resolver =
                new ZLinkStoreLocationResolvers(
                        ZLinkRegisteredLocationStores.fromUnified(store),
                        new ZLinkLocationOptions())) {
            var source = readySource(NODE_A, 1L, NODE_B, 1L);
            var scan =
                    resolver.listPeers(ZLinkAutoConnectType.SPOT_MESH, MESH, null)
                            .toCompletableFuture();

            resolver.observePublishedMeshNode(
                            own,
                            update -> {
                                update.run();
                                return CompletableFuture.completedFuture(true);
                            })
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);

            earlierScan.complete(new ZLinkLocationPage<>(List.of(other), null));
            assertEquals(
                    List.of(NODE_A),
                    scan.get(5, TimeUnit.SECONDS).stream()
                            .map(ZLinkAutoConnectPeer::nodeRid)
                            .toList());
            assertEquals(
                    NODE_A,
                    resolver.selectPlacement(
                                    MESH,
                                    ZLinkPlacementObjectKind.ACTOR,
                                    "player",
                                    source,
                                    Set.of(),
                                    null)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS)
                            .rid());
        }
    }

    private static ZLinkMeshNodeDescriptor descriptor(RoutingId rid, long generation, Instant now) {
        return new ZLinkMeshNodeDescriptor(
                MESH,
                rid,
                generation,
                1L,
                "tcp://127.0.0.1:5000",
                Map.of(),
                1L,
                List.of(
                        new ZLinkObjectCapability(
                                ZLinkPlacementObjectKind.ACTOR,
                                "player",
                                ZLinkObjectMaintenancePolicyKind.DISABLED,
                                false,
                                0,
                                true)),
                ZLinkMeshNodeObjectRole.SERVER,
                Optional.of(rid + "-entry"),
                100,
                new ZLinkPlacementCapacity(
                        new ZLinkCapacityUsage(0, 0, 100),
                        new ZLinkCapacityUsage(0, 0, 100),
                        List.of()),
                new ZLinkActivationConcurrency(0, 64),
                Optional.empty(),
                ZLinkFrameworkRuntimeState.SERVING,
                "sec",
                "owner-" + rid,
                1L,
                now);
    }

    @FunctionalInterface
    private interface Call {
        Object invoke(String method, Object[] args);
    }

    private static systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode
            readySource(RoutingId localRid, long localGen, RoutingId peerRid, long peerGen) {
        var localStatus =
                new systems.zlink.framework.runtime.internal.binding.spot.MeshNodeStatus(
                        systems.zlink.framework.runtime.internal.binding.spot.MeshNodeState.READY,
                        localRid,
                        MESH,
                        "tcp://127.0.0.1:5000",
                        localGen,
                        1L,
                        0,
                        1,
                        1,
                        0,
                        0,
                        0,
                        0,
                        0,
                        0);
        var peer =
                new systems.zlink.framework.runtime.internal.binding.spot.MeshPeerEntry(
                        peerRid,
                        "tcp://127.0.0.1:5000",
                        1L,
                        systems.zlink.framework.runtime.internal.binding.spot.MeshPeerSource
                                .DISCOVERY,
                        systems.zlink.framework.runtime.internal.binding.spot.MeshPeerState
                                .ADMITTED,
                        peerGen,
                        1L,
                        0,
                        0,
                        0);
        return (systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode)
                Proxy.newProxyInstance(
                        systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode.class
                                .getClassLoader(),
                        new Class<?>[] {
                            systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode
                                    .class
                        },
                        (proxy, method, args) ->
                                switch (method.getName()) {
                                    case "status" -> localStatus;
                                    case "peers" -> List.of(peer);
                                    default ->
                                            throw new UnsupportedOperationException(
                                                    method.getName());
                                });
    }

    private static ZLinkLocationRepository repository(Call call) {
        return (ZLinkLocationRepository)
                Proxy.newProxyInstance(
                        ZLinkLocationRepository.class.getClassLoader(),
                        new Class<?>[] {ZLinkLocationRepository.class},
                        (proxy, method, args) -> call.invoke(method.getName(), args));
    }
}
