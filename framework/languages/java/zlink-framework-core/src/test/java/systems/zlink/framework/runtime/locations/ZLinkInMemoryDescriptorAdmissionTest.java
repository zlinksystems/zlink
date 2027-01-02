package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locations.*;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.locations.*;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;

final class ZLinkInMemoryDescriptorAdmissionTest {
    private static final Instant NOW = Instant.parse("2026-07-23T00:00:00Z");
    private static final RoutingId SOURCE_RID = RoutingId.from("source-node");
    private static final RoutingId TARGET_RID = RoutingId.from("target-node");

    @Test
    void oversizedAuthorityWritesLeaveTheReservationAndCapacityUnchanged() throws Exception {
        var store = store();
        var owner = claim(store, "size-owner");
        var descriptor =
                descriptor(
                        SOURCE_RID,
                        11,
                        1,
                        owner,
                        ZLinkFrameworkRuntimeState.SERVING,
                        2,
                        4,
                        4,
                        true);
        publish(store, descriptor, ZLinkLocationWriteIntent.NEW_CLAIM);
        String key = ZLinkAuthorityKeyCodec.actor("sized-player");
        var codec = new ZLinkActorAuthorityPayloadCodec();
        byte[] creating =
                codec.encode(
                        ZLinkActorAuthorityPayloadCodec.State.CREATING,
                        "player",
                        "sized-player",
                        descriptor.entrySpotId().orElseThrow(),
                        1,
                        systems.zlink.framework.spots.ZLinkSpotKind.ENTRY.value(),
                        owner.ownerId(),
                        owner.leaseGeneration(),
                        descriptor.meshName(),
                        descriptor.rid(),
                        descriptor.lifecycleGeneration());
        byte[] readyPayload =
                codec.encode(
                        ZLinkActorAuthorityPayloadCodec.State.READY,
                        "player",
                        "sized-player",
                        descriptor.entrySpotId().orElseThrow(),
                        1,
                        systems.zlink.framework.spots.ZLinkSpotKind.ENTRY.value(),
                        owner.ownerId(),
                        owner.leaseGeneration(),
                        descriptor.meshName(),
                        descriptor.rid(),
                        descriptor.lifecycleGeneration());
        var valid =
                new ZLinkObjectReservationRequest(
                        ZLinkPlacementObjectKind.ACTOR,
                        key,
                        "player",
                        systems.zlink.framework.testing.ZLinkTestCreationOperations.next(),
                        descriptorKey(descriptor),
                        descriptor.lifecycleGeneration(),
                        owner,
                        creating,
                        ZLinkPlacementCapacityBundle.actor(1));
        byte[] oversized = new byte[800_000];
        var invalid =
                new ZLinkObjectReservationRequest(
                        valid.objectKind(),
                        valid.authorityKey(),
                        valid.stableType(),
                        systems.zlink.framework.testing.ZLinkTestCreationOperations.forKind(
                                valid.objectKind()),
                        valid.targetDescriptor(),
                        valid.targetDescriptorLifecycleGeneration(),
                        owner,
                        oversized,
                        valid.capacityBundle());

        assertThrows(IllegalArgumentException.class, () -> store.reserve(invalid, () -> false));
        assertInstanceOf(
                ZLinkAuthorityMissing.class,
                store.read(valid.authorityKey(), () -> false).toCompletableFuture().get());
        assertEquals(actorCapacity(0, 0, 2), capacity(store, SOURCE_RID));

        var reservation = reserve(store, valid);
        assertThrows(
                IllegalArgumentException.class,
                () -> store.commit(reservation, oversized, () -> false));
        assertEquals(actorCapacity(0, 1, 2), capacity(store, SOURCE_RID));
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                store.commit(reservation, readyPayload, () -> false).toCompletableFuture().get());

        var ready =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        store.read(valid.authorityKey(), () -> false).toCompletableFuture().get());
        assertInstanceOf(
                IllegalArgumentException.class,
                assertThrows(
                                java.util.concurrent.ExecutionException.class,
                                () ->
                                        store.compareExchange(
                                                        valid.authorityKey(),
                                                        new ZLinkAuthorityExpectFound(
                                                                ready.storeVersion()),
                                                        new ZLinkAuthorityPut(oversized),
                                                        () -> false)
                                                .toCompletableFuture()
                                                .get())
                        .getCause());
        assertEquals(
                ready.storeVersion(),
                assertInstanceOf(
                                ZLinkAuthoritySnapshot.class,
                                store.read(valid.authorityKey(), () -> false)
                                        .toCompletableFuture()
                                        .get())
                        .storeVersion());
    }

    @Test
    void creationAdmissionUsesExactCapabilityProfileAndNodeTypeLimits() throws Exception {
        ZLinkInMemoryLocationRepository store = store();
        ZLinkLocationOwnerToken owner = claim(store, "source-owner");
        ZLinkMeshNodeDescriptor initial =
                descriptor(
                        SOURCE_RID,
                        11,
                        1,
                        owner,
                        ZLinkFrameworkRuntimeState.SERVING,
                        2,
                        4,
                        4,
                        true);
        publish(store, initial, ZLinkLocationWriteIntent.NEW_CLAIM);

        assertInstanceOf(
                ZLinkObjectConflict.class,
                store.reserve(creation("unsupported-type", initial, owner, "missing"), () -> false)
                        .toCompletableFuture()
                        .get());
        assertEquals(actorCapacity(0, 0, 2), capacity(store, SOURCE_RID));

        ZLinkObjectReservation first =
                reserve(store, creation("player-1", initial, owner, "player"));
        assertEquals(actorCapacity(0, 1, 2), capacity(store, SOURCE_RID));
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                store.commit(first, new byte[] {2}, () -> false).toCompletableFuture().get());

        ZLinkMeshNodeDescriptor changedImmutableLimits =
                descriptor(
                        SOURCE_RID,
                        11,
                        2,
                        owner,
                        ZLinkFrameworkRuntimeState.SERVING,
                        1,
                        4,
                        1,
                        true);
        assertEquals(
                ZLinkLocationWriteStatus.IGNORED_STALE,
                store.updateMeshNode(changedImmutableLimits, ZLinkLocationWriteIntent.RENEW)
                        .toCompletableFuture()
                        .get()
                        .status());

        ZLinkObjectReservation second =
                reserve(store, creation("player-2", initial, owner, "player"));
        ZLinkMeshNodeDescriptor reducedTypeLimit =
                descriptor(
                        SOURCE_RID,
                        11,
                        4,
                        owner,
                        ZLinkFrameworkRuntimeState.SERVING,
                        1,
                        2,
                        4,
                        true);
        assertEquals(
                ZLinkLocationWriteStatus.IGNORED_STALE,
                store.updateMeshNode(reducedTypeLimit, ZLinkLocationWriteIntent.RENEW)
                        .toCompletableFuture()
                        .get()
                        .status());
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                store.commit(second, new byte[] {3}, () -> false).toCompletableFuture().get());
        assertEquals(actorCapacity(2, 0, 2), capacity(store, SOURCE_RID));
        assertInstanceOf(
                ZLinkPlacementCapacityExhausted.class,
                store.reserve(
                                creation("player-active-limit", initial, owner, "player"),
                                () -> false)
                        .toCompletableFuture()
                        .get());
        assertEquals(actorCapacity(2, 0, 2), capacity(store, SOURCE_RID));
    }

    @Test
    void userSpotCapacityProjectsPopulationAndStableTypeUsage() throws Exception {
        ZLinkInMemoryLocationRepository store = store();
        ZLinkLocationOwnerToken owner = claim(store, "spot-owner");
        ZLinkMeshNodeDescriptor descriptor =
                new ZLinkMeshNodeDescriptor(
                        "mesh",
                        SOURCE_RID,
                        51,
                        1,
                        "tcp://127.0.0.1:7000",
                        Map.of(),
                        1,
                        List.of(
                                new ZLinkObjectCapability(
                                        ZLinkPlacementObjectKind.USER_SPOT,
                                        "lobby",
                                        ZLinkObjectMaintenancePolicyKind.SNAPSHOT,
                                        true,
                                        2)),
                        ZLinkMeshNodeObjectRole.SERVER,
                        Optional.of("mesh-entry-00000000-0000-4000-8000-000000000051"),
                        100,
                        new ZLinkPlacementCapacity(
                                new ZLinkCapacityUsage(0, 0, 0),
                                new ZLinkCapacityUsage(0, 0, 3),
                                List.of(
                                        new ZLinkSpotTypeCapacity(
                                                ZLinkPlacementObjectKind.USER_SPOT,
                                                "lobby",
                                                new ZLinkCapacityUsage(0, 0, 2)))),
                        new ZLinkActivationConcurrency(0, 128),
                        Optional.empty(),
                        ZLinkFrameworkRuntimeState.SERVING,
                        "security",
                        owner.ownerId(),
                        owner.leaseGeneration(),
                        NOW);
        publish(store, descriptor, ZLinkLocationWriteIntent.NEW_CLAIM);

        ZLinkObjectReservation reservation =
                reserve(
                        store,
                        new ZLinkObjectReservationRequest(
                                ZLinkPlacementObjectKind.USER_SPOT,
                                "zla1:s:lobby-1",
                                "lobby",
                                systems.zlink.framework.testing.ZLinkTestCreationOperations.next(),
                                descriptorKey(descriptor),
                                descriptor.lifecycleGeneration(),
                                owner,
                                new byte[] {1},
                                ZLinkPlacementCapacityBundle.spot(
                                        ZLinkPlacementObjectKind.USER_SPOT, "lobby", 1)));
        assertEquals(
                new ZLinkPlacementCapacity(
                        new ZLinkCapacityUsage(0, 0, 0),
                        new ZLinkCapacityUsage(0, 1, 3),
                        List.of(
                                new ZLinkSpotTypeCapacity(
                                        ZLinkPlacementObjectKind.USER_SPOT,
                                        "lobby",
                                        new ZLinkCapacityUsage(0, 1, 2)))),
                capacity(store, SOURCE_RID));

        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                store.commit(reservation, new byte[] {2}, () -> false).toCompletableFuture().get());
        assertEquals(
                new ZLinkPlacementCapacity(
                        new ZLinkCapacityUsage(0, 0, 0),
                        new ZLinkCapacityUsage(1, 0, 3),
                        List.of(
                                new ZLinkSpotTypeCapacity(
                                        ZLinkPlacementObjectKind.USER_SPOT,
                                        "lobby",
                                        new ZLinkCapacityUsage(1, 0, 2)))),
                capacity(store, SOURCE_RID));
    }

    private static ZLinkInMemoryLocationRepository store() {
        return new ZLinkInMemoryLocationRepository(Clock.fixed(NOW, ZoneOffset.UTC));
    }

    private static ZLinkLocationOwnerToken claim(
            ZLinkInMemoryLocationRepository store, String ownerId) throws Exception {
        return assertInstanceOf(
                        ZLinkOwnerLeaseClaimed.class,
                        store.claimOwnerLease(ownerId, Duration.ofMinutes(1))
                                .toCompletableFuture()
                                .get())
                .token();
    }

    private static void publish(
            ZLinkInMemoryLocationRepository store,
            ZLinkMeshNodeDescriptor descriptor,
            ZLinkLocationWriteIntent intent)
            throws Exception {
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                store.updateMeshNode(descriptor, intent).toCompletableFuture().get().status());
    }

    private static ZLinkObjectReservation reserve(
            ZLinkInMemoryLocationRepository store, ZLinkObjectReservationRequest request)
            throws Exception {
        return assertInstanceOf(
                        ZLinkObjectReserved.class,
                        store.reserve(request, () -> false).toCompletableFuture().get())
                .reservation();
    }

    private static ZLinkAuthoritySnapshot createActive(
            ZLinkInMemoryLocationRepository store,
            String authorityKey,
            ZLinkMeshNodeDescriptor descriptor,
            ZLinkLocationOwnerToken owner)
            throws Exception {
        ZLinkObjectReservation reservation =
                reserve(store, creation(authorityKey, descriptor, owner, "player"));
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                store.commit(reservation, new byte[] {1}, () -> false).toCompletableFuture().get());
        return snapshot(store, authorityKey);
    }

    private static ZLinkAuthoritySnapshot snapshot(
            ZLinkInMemoryLocationRepository store, String authorityKey) throws Exception {
        return assertInstanceOf(
                ZLinkAuthoritySnapshot.class,
                store.read(authorityKey, () -> false).toCompletableFuture().get());
    }

    private static ZLinkObjectReservationRequest creation(
            String authorityKey,
            ZLinkMeshNodeDescriptor descriptor,
            ZLinkLocationOwnerToken owner,
            String stableType) {
        return new ZLinkObjectReservationRequest(
                ZLinkPlacementObjectKind.ACTOR,
                authorityKey,
                stableType,
                systems.zlink.framework.testing.ZLinkTestCreationOperations.next(),
                descriptorKey(descriptor),
                descriptor.lifecycleGeneration(),
                owner,
                new byte[] {1},
                ZLinkPlacementCapacityBundle.actor(1));
    }

    private static ZLinkMeshNodeDescriptor descriptor(
            RoutingId rid,
            long lifecycle,
            long revision,
            ZLinkLocationOwnerToken owner,
            ZLinkFrameworkRuntimeState state,
            int playerActiveLimit,
            int nodeActiveLimit,
            int nodePendingLimit,
            boolean supportsPlayer) {
        List<ZLinkObjectCapability> capabilities =
                supportsPlayer
                        ? List.of(
                                capability("player", playerActiveLimit, 1), capability("npc", 4, 4))
                        : List.of(capability("npc", 4, 4));
        return new ZLinkMeshNodeDescriptor(
                "mesh",
                rid,
                lifecycle,
                revision,
                "tcp://127.0.0.1:7000",
                Map.of(),
                1,
                capabilities,
                ZLinkMeshNodeObjectRole.SERVER,
                Optional.of("entry-" + rid),
                100,
                actorCapacity(0, 0, Math.min(playerActiveLimit, nodeActiveLimit)),
                new ZLinkActivationConcurrency(0, 128),
                Optional.empty(),
                state,
                "security",
                owner.ownerId(),
                owner.leaseGeneration(),
                NOW);
    }

    private static ZLinkObjectCapability capability(
            String stableType, int activeLimit, int pendingLimit) {
        return new ZLinkObjectCapability(
                ZLinkPlacementObjectKind.ACTOR,
                stableType,
                ZLinkObjectMaintenancePolicyKind.SNAPSHOT,
                true,
                0);
    }

    private static ZLinkPlacementCapacity actorCapacity(int active, int reserved, int limit) {
        return new ZLinkPlacementCapacity(
                new ZLinkCapacityUsage(active, reserved, limit),
                new ZLinkCapacityUsage(0, 0, 0),
                List.of());
    }

    private static ZLinkMeshNodeDescriptorKey descriptorKey(ZLinkMeshNodeDescriptor descriptor) {
        return new ZLinkMeshNodeDescriptorKey(descriptor.meshName(), descriptor.rid());
    }

    private static ZLinkPlacementCapacity capacity(
            ZLinkInMemoryLocationRepository store, RoutingId rid) throws Exception {
        return store
                .listMeshNodes("mesh", ZLinkPageRequest.firstPage())
                .toCompletableFuture()
                .get()
                .items()
                .stream()
                .filter(descriptor -> descriptor.rid().equals(rid))
                .findFirst()
                .orElseThrow()
                .capacity();
    }
}
