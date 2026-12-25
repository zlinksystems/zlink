package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.framework.locations.ZLinkLocationRole;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.monitoring.ZLinkPeerState;
import systems.zlink.framework.monitoring.ZLinkTopologyReason;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerSource;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerState;
import systems.zlink.framework.runtime.internal.locations.ZLinkAutoConnectPeer;
import systems.zlink.framework.runtime.internal.locations.ZLinkAutoConnectType;
import systems.zlink.framework.runtime.internal.monitoring.ZLinkTopologyRuntimeProjection;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor;

import zlink.framework.service.v1.ServiceWireV1.ServiceRecord;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

final class ZLinkJavaRawMeshNodeDrainingPeerTest {
    private static final String MESH = "draining-peer-mesh";
    private static final String CHANNEL = "orders";
    private static final long GEN_1 = 11L;
    private static final long GEN_2 = 22L;

    @ParameterizedTest
    @CsvSource({
        "RELOCATING, true, false",
        "RELOCATING, false, false",
        "RELOCATING, true, true",
        "RELOCATING, false, true",
        "RELOCATED, true, false",
        "RELOCATED, false, false",
        "RELOCATED, true, true",
        "RELOCATED, false, true",
        "DRAINING, true, false",
        "DRAINING, false, false",
        "DRAINING, true, true",
        "DRAINING, false, true"
    })
    void drainingHostStatesAlwaysProjectAsDrainingAndNeverDegrade(
            ZLinkFrameworkRuntimeState hostState, boolean connected, boolean manual) {
        var localRid = RoutingId.from("local-draining");
        var remoteRid = RoutingId.from("remote-draining");
        var remoteEndpoint = "inproc://remote-draining-" + UUID.randomUUID();
        try (var context = Zlink.createContext();
                var node = startedNode(context, localRid)) {
            if (connected) {
                admit(node, descriptor(remoteRid, remoteEndpoint, GEN_1));
            }
            if (manual) {
                node.connectPeer(
                        remoteEndpoint,
                        remoteRid,
                        GEN_1,
                        ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY);
            }
            observe(node, remoteRid, remoteEndpoint, GEN_1);
            refresh(node, remoteRid, remoteEndpoint, GEN_1, hostState);

            var peers = node.peers();
            assertEquals(1, peers.size(), peers::toString);
            var peer = peers.getFirst();
            assertEquals(remoteRid, peer.routingId());
            assertEquals(MeshPeerState.DRAINING, peer.state());
            assertEquals(manual ? MeshPeerSource.MANUAL : MeshPeerSource.DISCOVERY, peer.source());
            assertEquals(0, node.readyPeerCount());

            var routeTopology = node.readRouteMeshTopology(List.of(), List.of(CHANNEL));
            assertEquals(1, routeTopology.peers().size());
            var snapshot = routeTopology.peers().getFirst();
            assertEquals(ZLinkPeerState.DRAINING, snapshot.state());
            assertEquals(Optional.of(ZLinkTopologyReason.DRAINING), snapshot.unavailableReason());
            assertEquals(0, routeTopology.readyPeerCount());
            assertFalse(routeTopology.requiredPeerUnavailable());
            assertEquals(List.of(0), routeTopology.readyTargets());

            if (connected) {
                // Send and canonical relocation target checks stay unchanged while draining.
                assertEquals(Optional.empty(), node.classifyNodeSendTarget(remoteRid));
                assertDoesNotThrow(() -> node.requireNodeRequestTarget(remoteRid));
                assertTrue(node.observePeerRoute(remoteRid).ready());
                assertTrue(node.isCanonicalRelocationTargetAdmitted(remoteRid, GEN_1));
            }
        }
    }

    @ParameterizedTest
    @CsvSource({
        "SERVING, true, false",
        "SERVING, false, false",
        "SERVING, true, true",
        "SERVING, false, true",
        "PREPARING, true, false",
        "PREPARING, false, true",
        "STOPPED, true, false",
        "STOPPED, false, true",
        "ERROR, true, false",
        "ERROR, false, true"
    })
    void nonDrainingHostStatesKeepConnectionBasedState(
            ZLinkFrameworkRuntimeState hostState, boolean connected, boolean manual) {
        var localRid = RoutingId.from("local-nondraining");
        var remoteRid = RoutingId.from("remote-nondraining");
        var remoteEndpoint = "inproc://remote-nondraining-" + UUID.randomUUID();
        try (var context = Zlink.createContext();
                var node = startedNode(context, localRid)) {
            if (connected) {
                admit(node, descriptor(remoteRid, remoteEndpoint, GEN_1));
            }
            if (manual) {
                node.connectPeer(
                        remoteEndpoint,
                        remoteRid,
                        GEN_1,
                        ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY);
            }
            observe(node, remoteRid, remoteEndpoint, GEN_1);
            refresh(node, remoteRid, remoteEndpoint, GEN_1, hostState);

            var routeTopology = node.readRouteMeshTopology(List.of(), List.of(CHANNEL));
            if (connected) {
                assertEquals(MeshPeerState.ADMITTED, node.peers().getFirst().state());
                assertEquals(1, node.readyPeerCount());
                assertEquals(ZLinkPeerState.READY, routeTopology.peers().getFirst().state());
                assertEquals(1, routeTopology.readyPeerCount());
                assertFalse(routeTopology.requiredPeerUnavailable());
                assertEquals(List.of(1), routeTopology.readyTargets());
            } else if (manual) {
                assertEquals(MeshPeerState.CONNECTING, node.peers().getFirst().state());
                assertEquals(0, node.readyPeerCount());
                assertEquals(ZLinkPeerState.CONNECTING, routeTopology.peers().getFirst().state());
                assertEquals(0, routeTopology.readyPeerCount());
                assertTrue(routeTopology.requiredPeerUnavailable());
            } else {
                // Location says that the peer needs a connection. The connection rows stay empty.
                assertTrue(node.peers().isEmpty());
                assertEquals(0, node.readyPeerCount());
                assertEquals(
                        ZLinkPeerState.NOT_CONNECTED, routeTopology.peers().getFirst().state());
                assertEquals(0, routeTopology.readyPeerCount());
                assertTrue(routeTopology.requiredPeerUnavailable());
            }
        }
    }

    @Test
    void untrackedRowDoesNotAppearAsDrainingPeer() {
        var localRid = RoutingId.from("local-untracked");
        var untrackedRid = RoutingId.from("remote-untracked");
        var untrackedEndpoint = "inproc://remote-untracked-" + UUID.randomUUID();
        try (var context = Zlink.createContext();
                var node = startedNode(context, localRid)) {
            // refreshSessionFences receives every row, including rows not tracked in
            // peerAdmissionExpectations. Those rows must never create phantom draining peers.
            refresh(
                    node,
                    untrackedRid,
                    untrackedEndpoint,
                    GEN_1,
                    ZLinkFrameworkRuntimeState.RELOCATED);
            assertTrue(node.peers().isEmpty(), () -> "untracked peer leaked: " + node.peers());
            var routeTopology = node.readRouteMeshTopology(List.of(), List.of(CHANNEL));
            assertTrue(routeTopology.peers().isEmpty());
            assertEquals(0, routeTopology.readyPeerCount());
            assertFalse(routeTopology.requiredPeerUnavailable());
        }
    }

    @Test
    void descriptorRemovalRestoresAutomaticAbsenceAndManualConnectionState() {
        var localRid = RoutingId.from("local-remove");
        var autoRid = RoutingId.from("auto-remove");
        var manualRid = RoutingId.from("manual-remove");
        try (var context = Zlink.createContext();
                var node = startedNode(context, localRid)) {
            String autoEndpoint = "inproc://auto-remove-" + UUID.randomUUID();
            String manualEndpoint = "inproc://manual-remove-" + UUID.randomUUID();
            node.connectPeer(
                    manualEndpoint,
                    manualRid,
                    GEN_1,
                    ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY);
            observe(node, autoRid, autoEndpoint, GEN_1);
            observe(node, manualRid, manualEndpoint, GEN_1);
            refresh(node, autoRid, autoEndpoint, GEN_1, ZLinkFrameworkRuntimeState.RELOCATED);
            refresh(node, manualRid, manualEndpoint, GEN_1, ZLinkFrameworkRuntimeState.RELOCATED);

            var before = node.readRouteMeshTopology(List.of(), List.of(CHANNEL));
            assertEquals(2, before.peers().size());
            assertTrue(before.peers().stream().allMatch(p -> p.state() == ZLinkPeerState.DRAINING));
            assertFalse(before.requiredPeerUnavailable());

            node.forgetPeerAdmissionExpectation(autoRid).toCompletableFuture().join();
            node.forgetPeerAdmissionExpectation(manualRid).toCompletableFuture().join();

            var after = node.readRouteMeshTopology(List.of(), List.of(CHANNEL));
            assertEquals(1, after.peers().size());
            assertEquals(manualRid, after.peers().getFirst().nodeRid());
            assertEquals(ZLinkPeerState.CONNECTING, after.peers().getFirst().state());
            assertTrue(after.requiredPeerUnavailable());
            assertEquals(MeshPeerState.CONNECTING, node.peers().getFirst().state());
        }
    }

    @Test
    void lifecycleGenerationGuardsAgainstStaleDrainingNotifications() {
        var localRid = RoutingId.from("local-gen");
        var remoteRid = RoutingId.from("remote-gen");
        var remoteEndpoint = "inproc://remote-gen-" + UUID.randomUUID();
        var gen1 = descriptor(remoteRid, remoteEndpoint, GEN_1);
        var gen2 = descriptor(remoteRid, remoteEndpoint, GEN_2);
        try (var context = Zlink.createContext();
                var node = startedNode(context, localRid)) {
            admit(node, gen1);
            observe(node, remoteRid, remoteEndpoint, GEN_1);
            refresh(node, remoteRid, remoteEndpoint, GEN_1, ZLinkFrameworkRuntimeState.RELOCATED);
            assertEquals(MeshPeerState.DRAINING, node.peers().getFirst().state());

            // Peer restarts with a new lifecycle generation while old draining state is cached.
            node.port.inStateLane(
                    () -> {
                        node.topology.disconnect(remoteRid, "1");
                        node.topology.admit(gen2, "2", ServiceRecord.ADMIT_FIELD_NUMBER);
                        return null;
                    });
            assertEquals(MeshPeerState.ADMITTED, node.peers().getFirst().state());
            assertEquals(1, node.readyPeerCount());

            // Observe new generation, then receive a stale row from the old generation.
            // Because row.generation != expectation.lifecycleGeneration, hostState stays unknown.
            observe(node, remoteRid, remoteEndpoint, GEN_2);
            refresh(node, remoteRid, remoteEndpoint, GEN_1, ZLinkFrameworkRuntimeState.RELOCATED);
            assertEquals(MeshPeerState.ADMITTED, node.peers().getFirst().state());
            assertEquals(1, node.readyPeerCount());

            // Even after disconnecting the new generation, the stale notification must not leak.
            node.port.inStateLane(
                    () -> {
                        node.topology.disconnect(remoteRid, "2");
                        return null;
                    });
            assertTrue(node.peers().isEmpty(), () -> "stale gen leaked: " + node.peers());

            // Reconnecting with the new generation and advertising SERVING updates cleanly.
            node.port.inStateLane(
                    () -> {
                        node.topology.admit(gen2, "3", ServiceRecord.ADMIT_FIELD_NUMBER);
                        return null;
                    });
            observe(node, remoteRid, remoteEndpoint, GEN_2);
            refresh(node, remoteRid, remoteEndpoint, GEN_2, ZLinkFrameworkRuntimeState.SERVING);
            assertEquals(MeshPeerState.ADMITTED, node.peers().getFirst().state());
            assertEquals(1, node.readyPeerCount());
        }
    }

    @Test
    void disconnectedManualPeerIgnoresStaleDrainingGeneration() {
        var localRid = RoutingId.from("local-stale-manual");
        var remoteRid = RoutingId.from("remote-stale-manual");
        var remoteEndpoint = "inproc://remote-stale-manual-" + UUID.randomUUID();
        try (var context = Zlink.createContext();
                var node = startedNode(context, localRid)) {
            node.connectPeer(
                    remoteEndpoint,
                    remoteRid,
                    GEN_2,
                    ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY);
            observe(node, remoteRid, remoteEndpoint, GEN_1);
            refresh(node, remoteRid, remoteEndpoint, GEN_1, ZLinkFrameworkRuntimeState.RELOCATED);
            assertEquals(MeshPeerState.CONNECTING, node.peers().getFirst().state());

            observe(node, remoteRid, remoteEndpoint, GEN_2);
            refresh(node, remoteRid, remoteEndpoint, GEN_2, ZLinkFrameworkRuntimeState.RELOCATED);
            assertEquals(MeshPeerState.DRAINING, node.peers().getFirst().state());

            // Observing a new lifecycle generation clears the previous generation's draining
            // state even before the next refresh arrives.
            observe(node, remoteRid, remoteEndpoint, GEN_1);
            assertEquals(MeshPeerState.CONNECTING, node.peers().getFirst().state());
            refresh(node, remoteRid, remoteEndpoint, GEN_1, ZLinkFrameworkRuntimeState.SERVING);
            assertEquals(MeshPeerState.CONNECTING, node.peers().getFirst().state());

            // Also verify for an expectation-only disconnected peer (no intent).
            var autoRid = RoutingId.from("auto-stale-observe");
            String autoEndpoint = "inproc://auto-stale-observe-" + UUID.randomUUID();
            observe(node, autoRid, autoEndpoint, GEN_1);
            refresh(node, autoRid, autoEndpoint, GEN_1, ZLinkFrameworkRuntimeState.RELOCATED);
            assertEquals(
                    MeshPeerState.DRAINING,
                    node.peers().stream()
                            .filter(p -> p.routingId().equals(autoRid))
                            .findFirst()
                            .orElseThrow()
                            .state());
            observe(node, autoRid, autoEndpoint, GEN_2);
            assertTrue(
                    node.peers().stream().noneMatch(p -> p.routingId().equals(autoRid)),
                    () -> "stale draining survived observe(GEN_2): " + node.peers());
        }
    }

    @Test
    void notRequiredPeersStayNotRequiredWhenDraining() {
        var localRid = RoutingId.from("local-nr");
        var remoteRid = RoutingId.from("remote-nr");
        var remoteEndpoint = "inproc://remote-nr-" + UUID.randomUUID();
        try (var context = Zlink.createContext();
                var node = startedNode(context, localRid)) {
            node.markPeerConnectionNotRequired(remoteRid, remoteEndpoint, GEN_1);
            observe(node, remoteRid, remoteEndpoint, GEN_1);
            refresh(node, remoteRid, remoteEndpoint, GEN_1, ZLinkFrameworkRuntimeState.RELOCATED);
            assertEquals(MeshPeerState.NOT_REQUIRED, node.peers().getFirst().state());

            var routeTopology = node.readRouteMeshTopology(List.of(), List.of(CHANNEL));
            assertEquals(ZLinkPeerState.NOT_REQUIRED, routeTopology.peers().getFirst().state());
            assertFalse(routeTopology.requiredPeerUnavailable());
        }
    }

    @Test
    void disconnectedDrainingExpectationsAreOrderedByRoutingId() {
        var localRid = RoutingId.from("local-order");
        var ridA = RoutingId.from("peer-a");
        var ridB = RoutingId.from("peer-b");
        var ridC = RoutingId.from("peer-c");
        try (var context = Zlink.createContext();
                var node = startedNode(context, localRid)) {
            observe(node, ridC, "inproc://peer-c", GEN_1);
            observe(node, ridA, "inproc://peer-a", GEN_1);
            observe(node, ridB, "inproc://peer-b", GEN_1);
            refresh(node, ridC, "inproc://peer-c", GEN_1, ZLinkFrameworkRuntimeState.RELOCATED);
            refresh(node, ridA, "inproc://peer-a", GEN_1, ZLinkFrameworkRuntimeState.DRAINING);
            refresh(node, ridB, "inproc://peer-b", GEN_1, ZLinkFrameworkRuntimeState.RELOCATING);

            assertEquals(
                    List.of(ridA, ridB, ridC),
                    node.peers().stream().map(peer -> peer.routingId()).toList());
        }
    }

    @Test
    void sharedProjectionDrainingPredicateMatchesRule() {
        assertTrue(
                ZLinkTopologyRuntimeProjection.isDraining(ZLinkFrameworkRuntimeState.RELOCATING));
        assertTrue(ZLinkTopologyRuntimeProjection.isDraining(ZLinkFrameworkRuntimeState.RELOCATED));
        assertTrue(ZLinkTopologyRuntimeProjection.isDraining(ZLinkFrameworkRuntimeState.DRAINING));
        assertFalse(
                ZLinkTopologyRuntimeProjection.isDraining(ZLinkFrameworkRuntimeState.PREPARING));
        assertFalse(ZLinkTopologyRuntimeProjection.isDraining(ZLinkFrameworkRuntimeState.SERVING));
        assertFalse(ZLinkTopologyRuntimeProjection.isDraining(ZLinkFrameworkRuntimeState.STOPPED));
        assertFalse(ZLinkTopologyRuntimeProjection.isDraining(ZLinkFrameworkRuntimeState.ERROR));
        assertFalse(ZLinkTopologyRuntimeProjection.isDraining(null));

        assertFalse(autoConnectPeer(ZLinkFrameworkRuntimeState.SERVING).draining());
        assertTrue(autoConnectPeer(ZLinkFrameworkRuntimeState.PREPARING).draining());
        assertTrue(autoConnectPeer(ZLinkFrameworkRuntimeState.RELOCATING).draining());
        assertTrue(autoConnectPeer(ZLinkFrameworkRuntimeState.RELOCATED).draining());
        assertTrue(autoConnectPeer(ZLinkFrameworkRuntimeState.DRAINING).draining());
        assertTrue(autoConnectPeer(ZLinkFrameworkRuntimeState.STOPPED).draining());
        assertTrue(autoConnectPeer(ZLinkFrameworkRuntimeState.ERROR).draining());
    }

    private static ZLinkAutoConnectPeer autoConnectPeer(ZLinkFrameworkRuntimeState state) {
        return new ZLinkAutoConnectPeer(
                ZLinkAutoConnectType.ROUTE_MESH,
                MESH,
                RoutingId.from("draining-flag-peer"),
                ZLinkLocationRole.ROUTER,
                "inproc://draining-flag-peer",
                100L,
                state,
                GEN_1,
                Map.of(),
                List.of(),
                "owner",
                1L,
                Instant.now());
    }

    private static ZLinkJavaRawMeshNode startedNode(Context context, RoutingId localRid) {
        var node = new ZLinkJavaRawMeshNode(context, MESH);
        node.setRoutingId(localRid);
        node.setBind("inproc://local-" + UUID.randomUUID());
        node.addChannel(CHANNEL);
        node.start();
        return node;
    }

    private static void admit(ZLinkJavaRawMeshNode node, ZLinkServiceNodeDescriptor remote) {
        node.port.inStateLane(
                () -> {
                    node.selectedRoutes = Map.of(remote.nodeRoutingId(), 1L);
                    node.topology.admit(remote, "1", ServiceRecord.ADMIT_FIELD_NUMBER);
                    node.publishPeerObservation();
                    return null;
                });
    }

    private static void observe(
            ZLinkJavaRawMeshNode node, RoutingId rid, String endpoint, long generation) {
        node.observePeerAdmissionExpectation(
                        rid,
                        endpoint,
                        generation,
                        ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY,
                        ZLinkMeshNodeObjectRole.SERVER)
                .toCompletableFuture()
                .join();
    }

    private static void refresh(
            ZLinkJavaRawMeshNode node,
            RoutingId rid,
            String endpoint,
            long generation,
            ZLinkFrameworkRuntimeState state) {
        var row =
                new ZLinkAutoConnectPeer(
                        ZLinkAutoConnectType.ROUTE_MESH,
                        MESH,
                        rid,
                        ZLinkLocationRole.ROUTER,
                        endpoint,
                        100L,
                        state,
                        generation,
                        Map.of(),
                        List.of(),
                        "owner-" + generation,
                        1L,
                        Instant.now(),
                        ZLinkMeshNodeObjectRole.SERVER,
                        true);
        node.refreshSessionFences(List.of(row), null).toCompletableFuture().join();
    }

    private static ZLinkServiceNodeDescriptor descriptor(
            RoutingId rid, String endpoint, long generation) {
        return new ZLinkServiceNodeDescriptor(
                MESH,
                rid,
                generation,
                1L,
                endpoint,
                List.of(new ZLinkServiceNodeDescriptor.Channel(CHANNEL, 10)),
                ZLinkServiceNodeDescriptor.State.SERVING,
                ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY,
                1L,
                List.of(ZLinkServiceNodeDescriptor.REQUIRED_CAPABILITY),
                ZLinkServiceNodeDescriptor.ObjectRole.SERVER,
                1,
                100,
                10,
                0,
                0);
    }
}
