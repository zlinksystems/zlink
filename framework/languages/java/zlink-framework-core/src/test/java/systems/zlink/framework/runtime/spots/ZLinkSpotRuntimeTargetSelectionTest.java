package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locations.ZLinkActivationConcurrency;
import systems.zlink.framework.locations.ZLinkCapacityUsage;
import systems.zlink.framework.locations.ZLinkLocationOptions;
import systems.zlink.framework.locations.ZLinkLocationPage;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.locations.ZLinkObjectCapability;
import systems.zlink.framework.locations.ZLinkObjectMaintenancePolicyKind;
import systems.zlink.framework.locations.ZLinkPlacementCapacity;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.locations.ZLinkSpotTypeCapacity;
import systems.zlink.framework.monitoring.ZLinkMeshPeerSnapshot;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkMeshDispatchRecord;
import systems.zlink.framework.runtime.internal.binding.spot.MeshNodeState;
import systems.zlink.framework.runtime.internal.binding.spot.MeshNodeStatus;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerEntry;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseMissing;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.locations.ZLinkRegisteredLocationStores;
import systems.zlink.framework.runtime.locations.ZLinkStoreLocationResolvers;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

final class ZLinkSpotRuntimeTargetSelectionTest {
    private static final RoutingId CONNECTED = RoutingId.from("connected-node");
    private static final RoutingId DISCONNECTED = RoutingId.from("disconnected-node");
    // RecordingMeshNode is the local node and admits no peers, so only this
    // RID resolves to a route-ready target.
    private static final RoutingId LOCAL = RoutingId.from("source-node");
    private static final RoutingId REPLACEMENT = RoutingId.from("replacement-node");
    private static final String ZONE_TYPE = "zone";
    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");

    @Test
    void q1647ReadinessTransitionMustNotBecomeCapacityExhaustion() {
        var node = new RecordingMeshNode();
        node.localReadinessTransitions = true;
        var descriptor = zoneNode(LOCAL, ZLinkFrameworkRuntimeState.SERVING, 1);
        var verdict = placementVerdict(List.of(descriptor), ZONE_TYPE, node, Set.of());
        assertEquals(
                Verdict.RETRY,
                verdict,
                "descriptor has room, route becomes Ready during verdict; statusReads="
                        + node.statusReads);
        assertEquals(1, node.statusReads);
    }

    @Test
    void q1647RemoteAdmissionTransitionMustNotBecomeCapacityExhaustion() {
        var node = new RecordingMeshNode();
        node.remoteAdmissionTransitions = true;
        var descriptor = zoneNode(REPLACEMENT, ZLinkFrameworkRuntimeState.SERVING, 1);
        var verdict = placementVerdict(List.of(descriptor), ZONE_TYPE, node, Set.of());
        assertEquals(
                Verdict.RETRY,
                verdict,
                "descriptor has room, CONNECTING becomes ADMITTED; peerReads=" + node.peerReads);
        assertEquals(1, node.peerReads);
    }

    @Test
    void connectedCandidatesArePreferredWhenTheLocationStoreListsBoth() {
        ZLinkMeshNodeDescriptor disconnected = descriptor(DISCONNECTED, 100);
        ZLinkMeshNodeDescriptor connected = descriptor(CONNECTED, 1);

        List<ZLinkMeshNodeDescriptor> selected =
                ZLinkStoreLocationResolvers.preferConnectedInstanceTargets(
                        List.of(disconnected, connected), Set.of(CONNECTED));

        assertEquals(List.of(connected), selected);
    }

    @Test
    void allCandidatesRemainAvailableUntilAConnectedCandidateIsKnown() {
        ZLinkMeshNodeDescriptor first = descriptor(DISCONNECTED, 100);
        ZLinkMeshNodeDescriptor second = descriptor(RoutingId.from("other-node"), 1);
        List<ZLinkMeshNodeDescriptor> candidates = List.of(first, second);

        List<ZLinkMeshNodeDescriptor> selected =
                ZLinkStoreLocationResolvers.preferConnectedInstanceTargets(candidates, Set.of());

        assertEquals(candidates, selected);
    }

    @Test
    void aServingNodeWithRoomIsSelectedDirectly() {
        assertEquals(
                Verdict.SELECT,
                placementVerdict(
                        List.of(zoneNode(LOCAL, ZLinkFrameworkRuntimeState.SERVING, 1)),
                        ZONE_TYPE,
                        new RecordingMeshNode(),
                        Set.of()));
    }

    @Test
    void everyServingNodeBeingFullIsATerminalCapacityVerdict() {
        assertEquals(
                Verdict.TERMINAL,
                placementVerdict(
                        List.of(zoneNode(LOCAL, ZLinkFrameworkRuntimeState.SERVING, 2)),
                        ZONE_TYPE,
                        new RecordingMeshNode(),
                        Set.of()));
    }

    @RepeatedTest(40)
    void zeroWeightPreparingCannotKeepCreateWaiting() {
        assertEquals(
                Verdict.TERMINAL,
                placementVerdict(
                        List.of(
                                zoneNode(LOCAL, ZLinkFrameworkRuntimeState.SERVING, 2),
                                zoneNode(REPLACEMENT, ZLinkFrameworkRuntimeState.PREPARING, 0, 0)),
                        ZONE_TYPE,
                        new RecordingMeshNode(),
                        Set.of()));
    }

    @Test
    void replacementPlacementExcludesServingDescriptorWhoseOwnerExpired() {
        ZLinkMeshNodeDescriptor stale =
                zoneNode(
                        RoutingId.from("stale-rid"),
                        ZLinkFrameworkRuntimeState.SERVING,
                        0,
                        100,
                        "stale-owner");
        ZLinkMeshNodeDescriptor replacement =
                zoneNode(
                        REPLACEMENT,
                        ZLinkFrameworkRuntimeState.SERVING,
                        0,
                        100,
                        "replacement-owner");
        ZLinkLocationRepository store =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                getClass().getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, arguments) ->
                                        switch (method.getName()) {
                                            case "listMeshNodes" ->
                                                    CompletableFuture.completedFuture(
                                                            new ZLinkLocationPage<>(
                                                                    List.of(stale, replacement),
                                                                    null));
                                            case "readOwnerLease" ->
                                                    "replacement-owner".equals(arguments[0])
                                                            ? CompletableFuture.completedFuture(
                                                                    new ZLinkOwnerLeaseFound(
                                                                            new ZLinkLocationOwnerToken(
                                                                                    "replacement-owner",
                                                                                    1),
                                                                            NOW.plusSeconds(30),
                                                                            NOW))
                                                            : CompletableFuture.completedFuture(
                                                                    new ZLinkOwnerLeaseMissing());
                                            default ->
                                                    throw new UnsupportedOperationException(
                                                            method.getName());
                                        });
        var resolvers =
                new ZLinkStoreLocationResolvers(
                        ZLinkRegisteredLocationStores.fromUnified(store),
                        new ZLinkLocationOptions());

        var placementRows = resolvers.listLiveMeshNodes("mesh").toCompletableFuture().join();

        assertEquals(List.of(replacement), placementRows);
    }

    @Test
    void aServingNodeWithRoomWhoseRouteIsNotAdmittedYetKeepsRetrying() {
        assertEquals(
                Verdict.RETRY,
                placementVerdict(
                        List.of(
                                zoneNode(LOCAL, ZLinkFrameworkRuntimeState.SERVING, 2),
                                zoneNode(REPLACEMENT, ZLinkFrameworkRuntimeState.SERVING, 1)),
                        ZONE_TYPE,
                        new RecordingMeshNode(),
                        Set.of()));
    }

    @Test
    void anExcludedPreparingNodeIsNotATargetTheCreateWaitsFor() {
        assertEquals(
                Verdict.TERMINAL,
                placementVerdict(
                        List.of(
                                zoneNode(LOCAL, ZLinkFrameworkRuntimeState.SERVING, 2),
                                zoneNode(REPLACEMENT, ZLinkFrameworkRuntimeState.PREPARING, 0)),
                        ZONE_TYPE,
                        new RecordingMeshNode(),
                        Set.of(new ZLinkMeshNodeDescriptorKey("mesh", REPLACEMENT))));
    }

    @RepeatedTest(40)
    void anEmptyMeshIsImmediatelyUnavailable() {
        assertEquals(
                Verdict.TERMINAL,
                placementVerdict(List.of(), ZONE_TYPE, new RecordingMeshNode(), Set.of()));
    }

    private enum Verdict {
        SELECT,
        RETRY,
        TERMINAL
    }

    private static Verdict placementVerdict(
            List<ZLinkMeshNodeDescriptor> nodes,
            String stableType,
            ZLinkInternalMeshNode source,
            Set<ZLinkMeshNodeDescriptorKey> excluded) {
        var decision =
                ZLinkStoreLocationResolvers.classifyPlacement(
                        nodes, ZLinkPlacementObjectKind.USER_SPOT, stableType, source, excluded);
        return !decision.candidates().isEmpty()
                ? Verdict.SELECT
                : decision.waitForDiscovery() ? Verdict.RETRY : Verdict.TERMINAL;
    }

    private static ZLinkMeshNodeDescriptor zoneNode(
            RoutingId rid, ZLinkFrameworkRuntimeState state, int activeSpotsOfType) {
        return zoneNode(rid, state, activeSpotsOfType, 100);
    }

    private static ZLinkMeshNodeDescriptor zoneNode(
            RoutingId rid,
            ZLinkFrameworkRuntimeState state,
            int activeSpotsOfType,
            int placementWeight) {
        return zoneNode(rid, state, activeSpotsOfType, placementWeight, "owner");
    }

    private static ZLinkMeshNodeDescriptor zoneNode(
            RoutingId rid,
            ZLinkFrameworkRuntimeState state,
            int activeSpotsOfType,
            int placementWeight,
            String ownerId) {
        return new ZLinkMeshNodeDescriptor(
                "mesh",
                rid,
                1,
                1,
                "tcp://127.0.0.1:1",
                Map.of(),
                1,
                List.of(
                        new ZLinkObjectCapability(
                                ZLinkPlacementObjectKind.USER_SPOT,
                                ZONE_TYPE,
                                ZLinkObjectMaintenancePolicyKind.SNAPSHOT,
                                true,
                                2)),
                ZLinkMeshNodeObjectRole.SERVER,
                Optional.of("entry-00000000-0000-4000-8000-000000000001"),
                placementWeight,
                new ZLinkPlacementCapacity(
                        new ZLinkCapacityUsage(0, 0, 0),
                        new ZLinkCapacityUsage(activeSpotsOfType, 0, 0),
                        List.of(
                                new ZLinkSpotTypeCapacity(
                                        ZLinkPlacementObjectKind.USER_SPOT,
                                        ZONE_TYPE,
                                        new ZLinkCapacityUsage(activeSpotsOfType, 0, 2)))),
                new ZLinkActivationConcurrency(0, 8),
                Optional.empty(),
                state,
                "security",
                ownerId,
                1,
                NOW);
    }

    private static ZLinkMeshNodeDescriptor descriptor(RoutingId rid, int placementWeight) {
        return new ZLinkMeshNodeDescriptor(
                "mesh",
                rid,
                1,
                1,
                "tcp://127.0.0.1:1",
                Map.of(),
                1,
                List.of(
                        new ZLinkObjectCapability(
                                ZLinkPlacementObjectKind.INSTANCE_SPOT,
                                "player-quest",
                                ZLinkObjectMaintenancePolicyKind.SNAPSHOT,
                                true,
                                0)),
                ZLinkMeshNodeObjectRole.SERVER,
                Optional.of("entry-00000000-0000-4000-8000-000000000001"),
                placementWeight,
                new ZLinkPlacementCapacity(
                        new ZLinkCapacityUsage(0, 0, 0),
                        new ZLinkCapacityUsage(0, 0, 8),
                        List.of()),
                new ZLinkActivationConcurrency(0, 8),
                Optional.empty(),
                ZLinkFrameworkRuntimeState.SERVING,
                "security",
                "owner",
                1,
                NOW);
    }

    private static final class RecordingMeshNode implements ZLinkInternalMeshNode {
        @Override
        public java.util.concurrent.CompletionStage<
                        java.util.List<systems.zlink.contracts.messaging.Message>>
                requestInstanceSpot(
                        systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                                        .InstanceRoute
                                route,
                        String stableType,
                        String sourceSpotId,
                        MetadataFrame metadata,
                        java.util.List<systems.zlink.contracts.messaging.Message> parts,
                        ZLinkServiceOperationRegistry operationOwner,
                        ZLinkServiceOperationRegistry.Operation<?> operation,
                        java.util.function.Function<
                                        java.util.List<systems.zlink.contracts.messaging.Message>,
                                        ?>
                                replyDecoder,
                        java.util.concurrent.CompletableFuture<Void> requestAdmission) {
            return systems.zlink.framework.runtime.host.ZLinkTestAdmissionFactory.acceptedRequest(
                    java.util.concurrent.CompletableFuture.failedFuture(
                            new UnsupportedOperationException(
                                    "Remote Instance Spot request is unavailable")),
                    requestAdmission);
        }

        boolean localReadinessTransitions;
        int statusReads;
        boolean remoteAdmissionTransitions;
        int peerReads;

        @Override
        public String advertisedEndpoint() {
            return status().localEndpoint();
        }

        private final RoutingId localRid = RoutingId.from("source-node");

        @Override
        public String name() {
            return "source";
        }

        @Override
        public void setBind(String value) {}

        @Override
        public void addChannel(String value) {}

        @Override
        public void setChannelWeight(String value, int weight) {}

        @Override
        public void setRoutingId(RoutingId value) {}

        @Override
        public void start() {}

        @Override
        public long connectPeer(String value) {
            return 1L;
        }

        @Override
        public long connectPeer(String value, RoutingId expected) {
            return 1L;
        }

        @Override
        public long replacePeerConnection(
                String value, RoutingId expected, long generation, String security) {
            throw new UnsupportedOperationException("placement selection does not replace peers");
        }

        @Override
        public MeshNodeStatus status() {
            return new MeshNodeStatus(
                    localReadinessTransitions && statusReads++ == 0
                            ? MeshNodeState.STARTED
                            : MeshNodeState.READY,
                    localRid,
                    "mesh",
                    "inproc://source",
                    1L,
                    1L,
                    1,
                    1,
                    1,
                    0,
                    0L,
                    0L,
                    0L,
                    0,
                    0L);
        }

        @Override
        public RouteMeshTopology readRouteMeshTopology(
                List<ZLinkMeshPeerSnapshot> previousPeers, List<String> channelNames) {
            var topology = new RouteMeshTopology.Builder(previousPeers, channelNames.size());
            for (var peer : peers()) topology.addPeer(peer.routingId(), peer.state());
            return topology.finish(status().state());
        }

        @Override
        public List<MeshPeerEntry> peers() {
            if (remoteAdmissionTransitions) {
                var state =
                        peerReads++ == 0
                                ? systems.zlink.framework.runtime.internal.binding.spot
                                        .MeshPeerState.CONNECTING
                                : systems.zlink.framework.runtime.internal.binding.spot
                                        .MeshPeerState.ADMITTED;
                return List.of(
                        new MeshPeerEntry(
                                REPLACEMENT,
                                "tcp://127.0.0.1:1",
                                1L,
                                systems.zlink.framework.runtime.internal.binding.spot.MeshPeerSource
                                        .MANUAL,
                                state,
                                1L,
                                1L,
                                0,
                                0,
                                0L));
            }
            return List.of();
        }

        @Override
        public List<Long> connectionIntentIds() {
            return List.of();
        }

        @Override
        public void startDispatch(Consumer<ZLinkMeshDispatchRecord> receiver) {}

        @Override
        public void close() {}
    }
}
