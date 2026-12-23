package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshotFixture.authoritySnapshot;

import com.google.protobuf.ByteString;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.binding.spot.MeshNodeState;
import systems.zlink.framework.runtime.internal.binding.spot.MeshNodeStatus;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityEntry;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityExpectFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityPage;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityPut;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityStored;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkPendingObjectCreation;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementAllocation;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementAllocationState;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementCapacityBundle;
import systems.zlink.framework.runtime.internal.locations.ZLinkRelocationDeleteResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkRelocationFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkRelocationStore;
import systems.zlink.framework.runtime.internal.service.ZLinkInstanceActivationRecoveryCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;

import zlink.framework.service.v1.ServiceWireV1;

import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

final class ZLinkInstanceActivationStartupRecoveryTest {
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
        var runtime =
                new ZLinkInstanceActivationStartupRecovery(
                        store, unusedRelocationStore(), Map.of(MESH_NAME, node.proxy()));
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
        assertTrue(node.remembered.isEmpty());
        assertTrue(node.registered.isEmpty());
        assertTrue(node.recovered.isEmpty());
    }

    @Test
    void startupWithoutRelocationStoreIgnoresOtherNodeActivations() throws Exception {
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
                                        "reservation-b", "other-root", new byte[32], 1)),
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
                                NODE_GENERATION,
                                Optional.of(
                                        new ZLinkServiceAuthorityPayloadCodec
                                                .ActivationRecoveryState(
                                                "other-ready-root", new byte[32], 1, 1, 0))));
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
        var runtime =
                new ZLinkInstanceActivationStartupRecovery(
                        store, null, Map.of(MESH_NAME, node.proxy()));
        runtime.start().toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertEquals(0, releases.get());
        assertTrue(node.remembered.isEmpty());
        assertTrue(node.registered.isEmpty());
        assertTrue(node.recovered.isEmpty());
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
        var runtime =
                new ZLinkInstanceActivationStartupRecovery(
                        store, unusedRelocationStore(), Map.of());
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
        var recovery =
                new ZLinkInstanceActivationStartupRecovery(
                        store, unusedRelocationStore(), Map.of());
        var failure =
                org.junit.jupiter.api.Assertions.assertThrows(
                        java.util.concurrent.CompletionException.class,
                        () -> recovery.start().toCompletableFuture().join());
        org.junit.jupiter.api.Assertions.assertSame(storeFailure, failure.getCause());
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
        "0,none",
        "1,none",
        "0,cursor",
        "0,release",
        "1,release"
    })
    void readyRecoveryReplaysBeforeCursorAndPointerCas(int replayCursor, String failedTransition)
            throws Exception {
        byte[] envelope = recoveryEnvelope();
        byte[] digest = MessageDigest.getInstance("SHA-256").digest(envelope);
        var codec = new ZLinkServiceAuthorityPayloadCodec();
        var entries =
                new AtomicReference<>(
                        List.of(
                                entry(
                                        "v1",
                                        ZLinkPlacementAllocationState.ACTIVE,
                                        codec.encodeInstance(
                                                ZLinkServiceAuthorityPayloadCodec.State.READY,
                                                STABLE_TYPE,
                                                SPOT_RID.toString(),
                                                OWNER_ID,
                                                OWNER_LEASE_GENERATION,
                                                MESH_NAME,
                                                NODE_RID,
                                                NODE_GENERATION,
                                                Optional.of(
                                                        new ZLinkServiceAuthorityPayloadCodec
                                                                .ActivationRecoveryState(
                                                                "activation-root",
                                                                digest,
                                                                envelope.length,
                                                                1,
                                                                replayCursor))))));
        var versions = new AtomicInteger(1);
        var events = new CopyOnWriteArrayList<String>();
        var recoveryFailure = new IllegalStateException("recovery " + failedTransition + " failed");
        ZLinkLocationRepository store =
                authorityStore(entries, versions, events, failedTransition, recoveryFailure);
        ZLinkRelocationStore relocation = relocationStore(envelope, events);
        var recorded = new RecordedNode(events);

        {
            var runtime =
                    new ZLinkInstanceActivationStartupRecovery(
                            store, relocation, Map.of(MESH_NAME, recorded.proxy()));
            if (failedTransition.equals("none")) runtime.start().toCompletableFuture().join();
            else
                org.junit.jupiter.api.Assertions.assertSame(
                        recoveryFailure,
                        org.junit.jupiter.api.Assertions.assertThrows(
                                        java.util.concurrent.CompletionException.class,
                                        () -> runtime.start().toCompletableFuture().join())
                                .getCause());
        }

        var expected = new java.util.ArrayList<String>();
        if (replayCursor == 0) expected.add("replay");
        if (replayCursor == 0)
            expected.add(failedTransition.equals("cursor") ? "cursor:failed" : "cursor");
        if (!failedTransition.equals("cursor"))
            expected.add(failedTransition.equals("release") ? "release:failed" : "release");
        if (failedTransition.equals("none")) expected.add("delete");
        expected.add("recovered");
        assertEquals(expected, events);
        assertEquals(1, recorded.recovered.size());
        assertFence(recorded.recovered.getFirst());
        assertEquals(
                failedTransition.equals("none") ? null : recoveryFailure,
                recorded.recoveryFailures.getFirst());
        var recovered = codec.decode(entries.get().getFirst().snapshot().payload()).orElseThrow();
        assertEquals(
                failedTransition.equals("none"), recovered.activationRecoveryState().isEmpty());
        if (failedTransition.equals("none")) {
            assertEquals(replayCursor == 0 ? 1 : 0, recorded.registered.size());
            assertTrue(
                    recorded.remembered.isEmpty(),
                    "startup must not republish scanned route fences");
        }
    }

    /** Location runtime §7.1: nobody waits for the deletion of a stored message. */
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
        "finished,true",
        "finished,false",
        "ended,true",
        "ended,false"
    })
    void startupDoesNotWaitForTheDeletionOfAStoredMessage(String record, boolean fails)
            throws Exception {
        boolean finished = record.equals("finished");
        var codec = new ZLinkServiceAuthorityPayloadCodec();
        var nodeRid = finished ? NODE_RID : RoutingId.from("node-b");
        var entries =
                new AtomicReference<>(
                        List.of(
                                entry(
                                        AUTHORITY_KEY,
                                        "v1",
                                        finished
                                                ? ZLinkPlacementAllocationState.ACTIVE
                                                : ZLinkPlacementAllocationState.PENDING,
                                        nodeRid,
                                        finished
                                                ? Optional.empty()
                                                : Optional.of(
                                                        new ZLinkPendingObjectCreation(
                                                                "reservation",
                                                                "activation-root",
                                                                new byte[32],
                                                                1)),
                                        codec.encodeInstance(
                                                finished
                                                        ? ZLinkServiceAuthorityPayloadCodec.State
                                                                .READY
                                                        : ZLinkServiceAuthorityPayloadCodec.State
                                                                .CREATING,
                                                STABLE_TYPE,
                                                SPOT_RID.toString(),
                                                OWNER_ID,
                                                OWNER_LEASE_GENERATION,
                                                MESH_NAME,
                                                nodeRid,
                                                NODE_GENERATION,
                                                finished
                                                        ? Optional.of(
                                                                new ZLinkServiceAuthorityPayloadCodec
                                                                        .ActivationRecoveryState(
                                                                        "activation-root",
                                                                        new byte[32],
                                                                        1,
                                                                        1,
                                                                        1))
                                                        : Optional.empty()))));
        var events = new CopyOnWriteArrayList<String>();
        CompletableFuture<Object> deletion =
                fails
                        ? CompletableFuture.failedFuture(new IllegalStateException("delete failed"))
                        : new CompletableFuture<>();
        var recovery =
                new ZLinkInstanceActivationStartupRecovery(
                        authorityStore(entries, new AtomicInteger(1), events, "none", null),
                        relocationStore(new byte[0], events, deletion),
                        Map.of(MESH_NAME, new RecordedNode(events).proxy()));

        recovery.start().toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertEquals(
                finished
                        ? List.of("release", "delete", "recovered")
                        : List.of("reservation", "delete"),
                events);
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
                AUTHORITY_KEY,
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

    private static ZLinkLocationRepository authorityStore(
            AtomicReference<List<ZLinkAuthorityEntry>> entries) {
        return (ZLinkLocationRepository)
                Proxy.newProxyInstance(
                        ZLinkLocationRepository.class.getClassLoader(),
                        new Class<?>[] {ZLinkLocationRepository.class},
                        (proxy, method, arguments) -> {
                            if (method.getName().equals("read")) {
                                return CompletableFuture.completedFuture(
                                        entries.get().getFirst().snapshot());
                            }
                            if (method.getName().equals("list")) {
                                return CompletableFuture.completedFuture(
                                        new ZLinkAuthorityPage(entries.get(), Optional.empty()));
                            }
                            if (method.getDeclaringClass() == Object.class) {
                                return method.invoke(entries, arguments);
                            }
                            throw new UnsupportedOperationException(method.getName());
                        });
    }

    private static ZLinkLocationRepository authorityStore(
            AtomicReference<List<ZLinkAuthorityEntry>> entries,
            AtomicInteger versions,
            List<String> events,
            String failedTransition,
            Throwable recoveryFailure) {
        return (ZLinkLocationRepository)
                Proxy.newProxyInstance(
                        ZLinkLocationRepository.class.getClassLoader(),
                        new Class<?>[] {ZLinkLocationRepository.class},
                        (proxy, method, arguments) -> {
                            if (method.getName().equals("read")) {
                                return CompletableFuture.completedFuture(
                                        entries.get().getFirst().snapshot());
                            }
                            if (method.getName().equals("list")) {
                                return CompletableFuture.completedFuture(
                                        new ZLinkAuthorityPage(entries.get(), Optional.empty()));
                            }
                            if (method.getName().equals("releaseEndedReservation")) {
                                events.add("reservation");
                                return CompletableFuture.completedFuture(true);
                            }
                            if (method.getName().equals("compareExchange")) {
                                ZLinkAuthorityEntry current = entries.get().getFirst();
                                ZLinkAuthorityExpectFound expected =
                                        (ZLinkAuthorityExpectFound) arguments[1];
                                assertEquals(
                                        current.snapshot().storeVersion(), expected.storeVersion());
                                ZLinkAuthorityPut put = (ZLinkAuthorityPut) arguments[2];
                                var requested =
                                        new ZLinkServiceAuthorityPayloadCodec()
                                                .decode(put.payload())
                                                .orElseThrow();
                                String transition =
                                        requested.activationRecoveryState().isPresent()
                                                ? "cursor"
                                                : "release";
                                if (transition.equals(failedTransition)) {
                                    events.add(transition + ":failed");
                                    return CompletableFuture.failedFuture(recoveryFailure);
                                }
                                String version = "v" + versions.incrementAndGet();
                                var snapshot = current.snapshot();
                                var stored =
                                        new ZLinkAuthorityStored(
                                                version,
                                                put.payload(),
                                                snapshot.objectGeneration(),
                                                snapshot.authorityOwnerGeneration(),
                                                snapshot.ownerId(),
                                                snapshot.ownerLeaseGeneration(),
                                                snapshot.allocation(),
                                                Instant.EPOCH);
                                entries.set(
                                        List.of(
                                                new ZLinkAuthorityEntry(
                                                        current.key(),
                                                        authoritySnapshot(
                                                                stored.storeVersion(),
                                                                stored.payload(),
                                                                stored.objectGeneration(),
                                                                stored.authorityOwnerGeneration(),
                                                                stored.ownerId(),
                                                                stored.ownerLeaseGeneration(),
                                                                stored.allocation(),
                                                                stored.storeNow()))));
                                var decoded =
                                        new ZLinkServiceAuthorityPayloadCodec()
                                                .decode(stored.payload())
                                                .orElseThrow();
                                events.add(
                                        decoded.activationRecoveryState().isPresent()
                                                ? "cursor"
                                                : "release");
                                return CompletableFuture.completedFuture(stored);
                            }
                            if (method.getDeclaringClass() == Object.class) {
                                return method.invoke(entries, arguments);
                            }
                            throw new UnsupportedOperationException(method.getName());
                        });
    }

    private static ZLinkRelocationStore unusedRelocationStore() {
        return (ZLinkRelocationStore)
                Proxy.newProxyInstance(
                        ZLinkRelocationStore.class.getClassLoader(),
                        new Class<?>[] {ZLinkRelocationStore.class},
                        (proxy, method, arguments) -> {
                            throw new UnsupportedOperationException(method.getName());
                        });
    }

    private static ZLinkRelocationStore relocationStore(byte[] envelope, List<String> events) {
        return relocationStore(
                envelope,
                events,
                CompletableFuture.completedFuture(ZLinkRelocationDeleteResult.DELETED));
    }

    private static ZLinkRelocationStore relocationStore(
            byte[] envelope, List<String> events, CompletableFuture<?> deletion) {
        return (ZLinkRelocationStore)
                Proxy.newProxyInstance(
                        ZLinkRelocationStore.class.getClassLoader(),
                        new Class<?>[] {ZLinkRelocationStore.class},
                        (proxy, method, arguments) ->
                                switch (method.getName()) {
                                    case "get" -> {
                                        Instant now = Instant.now();
                                        yield CompletableFuture.completedFuture(
                                                new ZLinkRelocationFound(
                                                        envelope, now.plusSeconds(60), now));
                                    }
                                    case "delete" -> {
                                        events.add("delete");
                                        yield deletion;
                                    }
                                    case "toString" -> "RecoveryStore";
                                    case "hashCode" -> System.identityHashCode(proxy);
                                    case "equals" -> proxy == arguments[0];
                                    default ->
                                            throw new UnsupportedOperationException(
                                                    method.getName());
                                });
    }

    private static byte[] recoveryEnvelope() {
        var application =
                new ZLinkServiceM6AWireCodec.ApplicationPayload(
                        "packet", "application/json", "{}".getBytes(StandardCharsets.UTF_8));
        return new ZLinkInstanceActivationRecoveryCodec()
                .encode(
                        new ZLinkInstanceActivationRecoveryCodec.RecoveryEnvelope(
                                SPOT_RID.toString(),
                                STABLE_TYPE,
                                MESH_NAME,
                                NODE_RID,
                                NODE_GENERATION,
                                "41",
                                RoutingId.from("source-node"),
                                19,
                                Optional.empty(),
                                false,
                                1,
                                2,
                                null,
                                1000,
                                ServiceWireV1.MetadataFrame.getDefaultInstance(),
                                application.descriptor(),
                                ByteString.copyFrom(application.payloadForCodec())));
    }

    private static void assertFence(ZLinkServiceM6BWireCodec.InstanceRouteFence fence) {
        assertEquals(NODE_RID, fence.targetNodeRid());
        assertEquals(NODE_GENERATION, fence.targetNodeGeneration());
        assertEquals(SPOT_RID.toString(), fence.targetSpotId());
        assertEquals(OBJECT_GENERATION, fence.objectGeneration());
        assertEquals(AUTHORITY_GENERATION, fence.authorityOwnerGeneration());
        assertEquals(OWNER_LEASE_GENERATION, fence.leaseGeneration());
    }

    private static final class RecordedNode {
        private final List<String> events;
        private final List<ZLinkInternalMeshNode.SpotAuthorityRoute> remembered =
                new CopyOnWriteArrayList<>();
        private final List<ZLinkInternalMeshNode.SpotAuthorityRoute> forgottenRoutes =
                new CopyOnWriteArrayList<>();
        private final List<ZLinkServiceM6BWireCodec.InstanceRouteFence> registered =
                new CopyOnWriteArrayList<>();
        private final List<ZLinkServiceM6BWireCodec.InstanceRouteFence> forgottenIntents =
                new CopyOnWriteArrayList<>();

        private final List<ZLinkServiceM6BWireCodec.InstanceRouteFence> recovered =
                new CopyOnWriteArrayList<>();
        private final List<Throwable> recoveryFailures = new CopyOnWriteArrayList<>();

        RecordedNode() {
            this(new CopyOnWriteArrayList<>());
        }

        RecordedNode(List<String> events) {
            this.events = events;
        }

        ZLinkInternalMeshNode proxy() {
            return (ZLinkInternalMeshNode)
                    Proxy.newProxyInstance(
                            ZLinkInternalMeshNode.class.getClassLoader(),
                            new Class<?>[] {ZLinkInternalMeshNode.class},
                            (proxy, method, arguments) -> {
                                switch (method.getName()) {
                                    case "rememberSpotAuthority" ->
                                            remembered.add(
                                                    (ZLinkInternalMeshNode.SpotAuthorityRoute)
                                                            arguments[0]);
                                    case "forgetSpotAuthority" ->
                                            forgottenRoutes.add(
                                                    (ZLinkInternalMeshNode.SpotAuthorityRoute)
                                                            arguments[0]);
                                    case "registerInstanceIntent" ->
                                            registered.add(
                                                    (ZLinkServiceM6BWireCodec.InstanceRouteFence)
                                                            arguments[1]);
                                    case "forgetInstanceIntent" ->
                                            forgottenIntents.add(
                                                    (ZLinkServiceM6BWireCodec.InstanceRouteFence)
                                                            arguments[0]);
                                    case "recoverInstanceActivation" -> {
                                        events.add("replay");
                                        // The backend recovery owner installs its intent before
                                        // replay.
                                        registered.add(
                                                (ZLinkServiceM6BWireCodec.InstanceRouteFence)
                                                        arguments[1]);
                                        return CompletableFuture.completedFuture(null);
                                    }
                                    case "instanceActivationRecoveryCompleted" -> {
                                        events.add("recovered");
                                        recovered.add(
                                                (ZLinkServiceM6BWireCodec.InstanceRouteFence)
                                                        arguments[0]);
                                        recoveryFailures.add((Throwable) arguments[1]);
                                        return CompletableFuture.completedFuture(null);
                                    }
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
