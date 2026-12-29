package systems.zlink.framework.runtime.actors;

import static org.junit.jupiter.api.Assertions.assertEquals;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locations.ZLinkActivationConcurrency;
import systems.zlink.framework.locations.ZLinkCapacityUsage;
import systems.zlink.framework.locations.ZLinkLocationPage;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.locations.ZLinkObjectCapability;
import systems.zlink.framework.locations.ZLinkObjectMaintenancePolicyKind;
import systems.zlink.framework.locations.ZLinkPageRequest;
import systems.zlink.framework.locations.ZLinkPlacementCapacity;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.binding.spot.MeshNodeState;
import systems.zlink.framework.runtime.internal.binding.spot.MeshNodeStatus;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerEntry;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerSource;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerState;
import systems.zlink.framework.runtime.internal.locations.ZLinkCreationOperationIdentity;
import systems.zlink.framework.runtime.internal.locations.ZLinkCreationTerminalFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReservation;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReservationRequest;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReserved;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.locations.ZLinkCandidateLeaseFixture;
import systems.zlink.framework.runtime.locations.ZLinkCandidateLeaseFixture.Lease;
import systems.zlink.framework.runtime.locations.ZLinkStoreLocationResolvers;
import systems.zlink.framework.runtime.mesh.ZLinkActivationAdmission;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

record ActorPlacementFixture(
        ZLinkActorCreationCoordinator coordinator, ZLinkStoreLocationResolvers discovery) {
    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");

    static ActorPlacementFixture create(
            Function<
                            ZLinkPageRequest,
                            CompletableFuture<ZLinkLocationPage<ZLinkMeshNodeDescriptor>>>
                    pages,
            Lease lease,
            AtomicInteger sideEffects,
            Supplier<List<MeshPeerEntry>> peers,
            ZLinkServiceOperationRegistry operations) {
        return create(pages, lease, sideEffects, peers, operations, null);
    }

    static ActorPlacementFixture create(
            Function<
                            ZLinkPageRequest,
                            CompletableFuture<ZLinkLocationPage<ZLinkMeshNodeDescriptor>>>
                    pages,
            Lease lease,
            AtomicInteger sideEffects,
            Supplier<List<MeshPeerEntry>> peers,
            ZLinkServiceOperationRegistry operations,
            BiFunction<
                            RoutingId,
                            Consumer<byte[]>,
                            CompletionStage<ZLinkInternalMeshNode.ActorCreateResponse>>
                    submit) {
        var terminals =
                new ConcurrentHashMap<ZLinkCreationOperationIdentity, ZLinkCreationTerminalFound>();
        var local = RoutingId.from("local-node");
        var node =
                (ZLinkInternalMeshNode)
                        Proxy.newProxyInstance(
                                ZLinkInternalMeshNode.class.getClassLoader(),
                                new Class<?>[] {ZLinkInternalMeshNode.class},
                                (proxy, method, arguments) ->
                                        switch (method.getName()) {
                                            case "status" -> status(local, MeshNodeState.READY, 1);
                                            case "peers" -> peers.get();
                                            case "requestAcceptedActorCreate" -> {
                                                var intent =
                                                        (ZLinkInternalMeshNode.ActorCreateIntent)
                                                                arguments[1];
                                                var identity =
                                                        new ZLinkCreationOperationIdentity(
                                                                local,
                                                                1,
                                                                intent.operationHigh(),
                                                                intent.operationLow());
                                                yield submit.apply(
                                                        (RoutingId) arguments[0],
                                                        envelope ->
                                                                terminals.put(
                                                                        identity,
                                                                        new ZLinkCreationTerminalFound(
                                                                                envelope)));
                                            }
                                            default -> {
                                                sideEffects.incrementAndGet();
                                                throw new AssertionError(
                                                        "Unexpected mesh call: " + method);
                                            }
                                        });
        var repository =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, arguments) -> {
                                    if (method.getName().equals("reserve") && submit != null) {
                                        var request = (ZLinkObjectReservationRequest) arguments[0];
                                        return CompletableFuture.completedFuture(
                                                new ZLinkObjectReserved(
                                                        new ZLinkObjectReservation(
                                                                request.authorityKey(),
                                                                "v",
                                                                1,
                                                                1,
                                                                "r",
                                                                request.targetDescriptor(),
                                                                request
                                                                        .targetDescriptorLifecycleGeneration(),
                                                                request.targetOwner())));
                                    }
                                    if (method.getName().equals("readCreationTerminal")
                                            && terminals.containsKey(arguments[0]))
                                        return CompletableFuture.completedFuture(
                                                terminals.get(arguments[0]));
                                    if (method.getName().equals("readCreationTerminal"))
                                        return CompletableFuture.completedFuture(
                                                new systems.zlink.framework.runtime.internal
                                                        .locations.ZLinkAuthorityMissing(
                                                        java.time.Instant.EPOCH));
                                    if (method.getName().equals("read"))
                                        return CompletableFuture.completedFuture(
                                                new systems.zlink.framework.runtime.internal
                                                        .locations.ZLinkAuthorityMissing(
                                                        java.time.Instant.EPOCH));
                                    if (method.getName().equals("readOwnerLease"))
                                        return ZLinkCandidateLeaseFixture.read(
                                                lease, (String) arguments[0], 1);
                                    if (!method.getName().equals("listMeshNodes"))
                                        sideEffects.incrementAndGet();
                                    assertEquals("listMeshNodes", method.getName());
                                    assertEquals("mesh", arguments[0]);
                                    return pages.apply((ZLinkPageRequest) arguments[1]);
                                });
        var spot =
                (ZLinkInternalSpotNode)
                        Proxy.newProxyInstance(
                                ZLinkInternalSpotNode.class.getClassLoader(),
                                new Class<?>[] {ZLinkInternalSpotNode.class},
                                (proxy, method, arguments) -> {
                                    if (!method.getName().equals("routingId"))
                                        sideEffects.incrementAndGet();
                                    assertEquals("routingId", method.getName());
                                    return local;
                                });
        var serializer = new ZLinkJsonMessageSerializer();
        var actors = new ZLinkActorRuntime(spot, Map.of(), Duration.ofSeconds(1), serializer);
        var discovery =
                new ZLinkStoreLocationResolvers(
                        systems.zlink.framework.runtime.locations.ZLinkRegisteredLocationStores
                                .fromUnified(repository),
                        new systems.zlink.framework.locations.ZLinkLocationOptions());
        var coordinator =
                new ZLinkActorCreationCoordinator(
                        "mesh",
                        node,
                        operations,
                        repository,
                        discovery,
                        actors,
                        serializer,
                        new ZLinkActivationAdmission(1),
                        stableType -> true);
        return new ActorPlacementFixture(coordinator, discovery);
    }

    static MeshNodeStatus status(
            RoutingId routingId, MeshNodeState state, long lifecycleGeneration) {
        return new MeshNodeStatus(
                state,
                routingId,
                "mesh",
                "tcp://127.0.0.1:1",
                lifecycleGeneration,
                1,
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

    static MeshPeerEntry peer(RoutingId routingId, MeshPeerState state, long lifecycleGeneration) {
        return new MeshPeerEntry(
                routingId,
                "tcp://127.0.0.1:2",
                1,
                MeshPeerSource.MANUAL,
                state,
                lifecycleGeneration,
                1,
                0,
                0,
                0);
    }

    static ZLinkMeshNodeDescriptor descriptor(RoutingId rid, int placementWeight) {
        return descriptor(rid, placementWeight, 1);
    }

    static ZLinkMeshNodeDescriptor descriptor(
            RoutingId rid, int placementWeight, long lifecycleGeneration) {
        return descriptor(
                rid, placementWeight, lifecycleGeneration, true, new ZLinkCapacityUsage(0, 0, 8));
    }

    static ZLinkMeshNodeDescriptor descriptor(
            RoutingId rid,
            int placementWeight,
            long lifecycleGeneration,
            boolean entryAccepted,
            ZLinkCapacityUsage actorCapacity) {
        return new ZLinkMeshNodeDescriptor(
                "mesh",
                rid,
                lifecycleGeneration,
                1,
                "tcp://127.0.0.1:1",
                Map.of(),
                1,
                List.of(
                        new ZLinkObjectCapability(
                                ZLinkPlacementObjectKind.ACTOR,
                                "player",
                                ZLinkObjectMaintenancePolicyKind.SNAPSHOT,
                                true,
                                0,
                                entryAccepted)),
                ZLinkMeshNodeObjectRole.SERVER,
                Optional.of("entry-00000000-0000-4000-8000-000000000001"),
                placementWeight,
                new ZLinkPlacementCapacity(
                        actorCapacity, new ZLinkCapacityUsage(0, 0, 0), List.of()),
                new ZLinkActivationConcurrency(0, 8),
                Optional.empty(),
                ZLinkFrameworkRuntimeState.SERVING,
                "security",
                "owner",
                1,
                NOW);
    }
}
