package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.locations.*;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.locations.*;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimed;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetricProbe;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotContext;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

final class ZLinkCapacityMetricPollingTest {
    private static final String MESH = "capacity-poll";
    private static final Map<String, String> TAGS =
            Map.of("mesh_name", MESH, "capacity_scope", "spot");
    private static final String RESERVED = "zlink.object.capacity.reserved";
    private static final String ACTIVE = "zlink.object.capacity.active";
    private static final String CAPACITY_PREFIX = "zlink:v12:capacity\0";

    @Test
    void descriptorProjectionReadsCapacityButCollectionDoesNot() throws Exception {
        try (var fixture = new Fixture(false, false)) {
            int reads = fixture.store.capacityReads.get();
            for (int i = 0; i < 3; i++) fixture.descriptor();
            assertEquals(reads + 3, fixture.store.capacityReads.get());
            int afterProjection = fixture.store.capacityReads.get();
            for (int i = 0; i < 3; i++) fixture.metrics.observable(RESERVED, TAGS);
            assertEquals(afterProjection, fixture.store.capacityReads.get());
        }
    }

    @Test
    void discoveryTickProjectsCapacityAndRunsLocalPollingWithoutCollectionReads() throws Exception {
        try (var fixture = new Fixture(false, false)) {
            int reads = fixture.store.capacityReads.get();
            fixture.discoveryTick();
            assertEquals(reads + 2, fixture.store.capacityReads.get());
            int afterTick = fixture.store.capacityReads.get();
            assertEquals(0, fixture.metrics.observable(RESERVED, TAGS));
            assertEquals(afterTick, fixture.store.capacityReads.get());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void firstFailedReadDoesNotPublishAnUnconfirmedZero(boolean synchronous) throws Exception {
        var store = new CountingStore(true, synchronous);
        var repository = new ZLinkProviderLocationRepository(store.provider());
        var owner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                repository
                                        .claimOwnerLease("first-poll-owner", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var descriptor =
                new ZLinkMeshNodeDescriptor(
                        MESH,
                        RoutingId.from("first-poll-node"),
                        1,
                        1,
                        "inproc://first-poll",
                        Map.of(),
                        1,
                        List.of(
                                new ZLinkObjectCapability(
                                        ZLinkPlacementObjectKind.USER_SPOT,
                                        "room",
                                        ZLinkObjectMaintenancePolicyKind.RECREATE,
                                        false,
                                        8)),
                        ZLinkMeshNodeObjectRole.SERVER,
                        java.util.Optional.of("first-poll-entry"),
                        100,
                        new ZLinkPlacementCapacity(
                                new ZLinkCapacityUsage(0, 0, 0),
                                new ZLinkCapacityUsage(0, 0, 8),
                                List.of(
                                        new ZLinkSpotTypeCapacity(
                                                ZLinkPlacementObjectKind.USER_SPOT,
                                                "room",
                                                new ZLinkCapacityUsage(0, 0, 8)))),
                        new ZLinkActivationConcurrency(0, 64),
                        java.util.Optional.empty(),
                        systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState.SERVING,
                        "first-poll-security",
                        owner.ownerId(),
                        owner.leaseGeneration(),
                        java.time.Instant.now());
        var key = new ZLinkMeshNodeDescriptorKey(MESH, descriptor.rid());
        try (var observation = repository.registerCapacityObservation();
                var metrics = ZLinkRuntimeMetricProbe.install()) {
            repository
                    .updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                    .toCompletableFuture()
                    .get();
            repository.refreshCapacityMetrics(key).toCompletableFuture().get();
            assertEquals(1, store.capacityReads.get());
            assertFalse(metrics.hasObservable(RESERVED, TAGS));
            assertFalse(metrics.hasObservable(ACTIVE, TAGS));
            assertFalse(metrics.hasObservable("zlink.object.capacity.limit", TAGS));
            assertReadError(metrics, 1);
            store.fail = false;
            repository.refreshCapacityMetrics(key).toCompletableFuture().get();
            assertEquals(2, store.capacityReads.get());
            assertTrue(metrics.hasObservable(RESERVED, TAGS));
            assertEquals(0, metrics.observable(RESERVED, TAGS));
        }
    }

    @Test
    void eachMeshNodeLoopReadsOnlyItsOwnLocalRecord() throws Exception {
        try (var fixture = new Fixture(false, false, true)) {
            assertEquals(2, fixture.loops.size());
            for (var loop : fixture.loops) {
                int reads = fixture.store.capacityReads.get();
                fixture.poll(loop);
                assertEquals(reads + 1, fixture.store.capacityReads.get());
            }
        }
    }

    @Test
    void pollingConfirmsRemoteReservationAndLocalCommitWithoutApplicationReads() throws Exception {
        try (var fixture = new Fixture(false, false)) {
            var descriptor = fixture.descriptor();
            var otherHost = new ZLinkProviderLocationRepository(fixture.store.delegate);
            assertInstanceOf(
                    ZLinkOwnerLeaseClaimed.class,
                    otherHost
                            .claimOwnerLease("other-host", java.time.Duration.ofMinutes(1))
                            .toCompletableFuture()
                            .get(10, TimeUnit.SECONDS));
            var reservation = reserve(otherHost, descriptor, "remote");
            assertEquals(0, fixture.metrics.observable(RESERVED, TAGS));
            int reads = fixture.store.capacityReads.get();
            fixture.poll();
            assertEquals(reads + 1, fixture.store.capacityReads.get());
            assertEquals(1, fixture.metrics.observable(RESERVED, TAGS));
            assertEquals(0, fixture.metrics.observable(ACTIVE, TAGS));
            int beforeCommit = fixture.store.capacityReads.get();
            assertEquals(
                    ZLinkObjectCommitResult.COMMITTED,
                    fixture.repository
                            .commit(
                                    reservation,
                                    spotPayload(
                                            descriptor,
                                            "remote",
                                            ZLinkServiceAuthorityPayloadCodec.State.READY),
                                    null,
                                    () -> false)
                            .toCompletableFuture()
                            .get(10, TimeUnit.SECONDS));
            assertEquals(beforeCommit, fixture.store.capacityReads.get());
            fixture.poll();
            assertEquals(0, fixture.metrics.observable(RESERVED, TAGS));
            assertEquals(1, fixture.metrics.observable(ACTIVE, TAGS));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void failedPollingReadKeepsLastValueAndCountsOneStoreError(boolean synchronous)
            throws Exception {
        try (var fixture = new Fixture(false, synchronous)) {
            reserve(fixture.repository, fixture.descriptor(), "local");
            fixture.poll();
            assertEquals(1, fixture.metrics.observable(RESERVED, TAGS));
            fixture.store.fail = true;
            try {
                int reads = fixture.store.capacityReads.get();
                fixture.poll();
                assertEquals(reads + 1, fixture.store.capacityReads.get());
                assertEquals(1, fixture.metrics.observable(RESERVED, TAGS));
                assertReadError(fixture.metrics, 1);
            } finally {
                // Owner cleanup returns reserved capacity after the polling fault has ended.
                fixture.store.fail = false;
            }
        }
    }

    private static void assertReadError(ZLinkRuntimeMetricProbe metrics, long expected) {
        assertEquals(expected, metrics.count("zlink.location.store.errors"));
        assertEquals("read", metrics.only("zlink.location.store.errors").tags().get("operation"));
    }

    private static byte[] spotPayload(
            ZLinkMeshNodeDescriptor descriptor,
            String id,
            ZLinkServiceAuthorityPayloadCodec.State state) {
        return new ZLinkServiceAuthorityPayloadCodec()
                .encodeUser(
                        state,
                        "room",
                        id,
                        descriptor.ownerId(),
                        descriptor.leaseGeneration(),
                        descriptor.meshName(),
                        descriptor.rid(),
                        descriptor.lifecycleGeneration());
    }

    private static ZLinkObjectReservation reserve(
            ZLinkLocationRepository repository, ZLinkMeshNodeDescriptor descriptor, String name)
            throws Exception {
        return assertInstanceOf(
                        ZLinkObjectReserved.class,
                        repository
                                .reserve(
                                        new ZLinkObjectReservationRequest(
                                                ZLinkPlacementObjectKind.USER_SPOT,
                                                ZLinkAuthorityKeyCodec.spot(name),
                                                "room",
                                                systems.zlink.framework.testing
                                                        .ZLinkTestCreationOperations.next(),
                                                new ZLinkMeshNodeDescriptorKey(
                                                        descriptor.meshName(), descriptor.rid()),
                                                descriptor.lifecycleGeneration(),
                                                new ZLinkLocationOwnerToken(
                                                        descriptor.ownerId(),
                                                        descriptor.leaseGeneration()),
                                                spotPayload(
                                                        descriptor,
                                                        name,
                                                        ZLinkServiceAuthorityPayloadCodec.State
                                                                .CREATING),
                                                ZLinkPlacementCapacityBundle.spot(
                                                        ZLinkPlacementObjectKind.USER_SPOT,
                                                        "room",
                                                        1)),
                                        () -> false)
                                .toCompletableFuture()
                                .get(10, TimeUnit.SECONDS))
                .reservation();
    }

    private static final class Fixture implements AutoCloseable {
        final CountingStore store;
        final ZLinkRuntimeMetricProbe metrics = ZLinkRuntimeMetricProbe.install();
        final ZLinkFrameworkRuntime runtime;
        final ZLinkLocationRepository repository;
        final ZLinkAutoConnectLoop loop;
        final List<ZLinkAutoConnectLoop> loops;

        Fixture(boolean fail, boolean synchronous) throws Exception {
            this(fail, synchronous, false);
        }

        @SuppressWarnings("unchecked")
        Fixture(boolean fail, boolean synchronous, boolean secondNode) throws Exception {
            store = new CountingStore(fail, synchronous);
            var options = new DefaultZLinkFrameworkOptions();
            options.addLocationStore(store.provider());
            options.addRelocationStore(
                    new systems.zlink.framework.runtime.InMemoryRelocationStore());
            options.configureLocations().setPollingInterval(Duration.ofHours(1));
            options.addRouteMesh(MESH)
                    .listen("tcp://127.0.0.1:0")
                    .setRoutingId(RoutingId.from("capacity-poll-node"))
                    .objects()
                    .server()
                    .addSpotFactory("room", Room.class, f -> f.recreateOnRelocation());
            if (secondNode)
                options.addRouteMesh("capacity-other")
                        .listen("tcp://127.0.0.1:0")
                        .setRoutingId(RoutingId.from("capacity-other-node"));
            runtime = ZLinkFrameworkRuntimeTestAccess.start(options);
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                    .toCompletableFuture()
                    .get(10, TimeUnit.SECONDS);
            if (!runtime.isReady())
                ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)
                        .toCompletableFuture()
                        .get(10, TimeUnit.SECONDS);
            assertTrue(runtime.isReady());
            var location = ZLinkFrameworkRuntimeTestAccess.locationRuntime(runtime);
            repository = location.locationStore();
            var host =
                    (ZLinkLocationAutoConnectHost)
                            ZLinkFrameworkRuntimeTestAccess.locationAutoConnectHost(runtime);
            loops = host.loops;
            loop = loops.getFirst();
        }

        ZLinkMeshNodeDescriptor descriptor() throws Exception {
            return repository
                    .listMeshNodes(MESH, ZLinkPageRequest.firstPage())
                    .toCompletableFuture()
                    .get(10, TimeUnit.SECONDS)
                    .items()
                    .getFirst();
        }

        void poll() throws Exception {
            poll(loop);
        }

        @SuppressWarnings("unchecked")
        void poll(ZLinkAutoConnectLoop target) throws Exception {
            target.refreshCapacity.get().toCompletableFuture().get(10, TimeUnit.SECONDS);
        }

        void discoveryTick() throws Exception {
            loop.tick().toCompletableFuture().get(10, TimeUnit.SECONDS);
        }

        public void close() throws Exception {
            try {
                runtime.close();
            } finally {
                metrics.close();
            }
        }
    }

    private static final class CountingStore {
        final ZLinkInMemoryProviderLocationStore delegate =
                new ZLinkInMemoryProviderLocationStore();
        final AtomicInteger capacityReads = new AtomicInteger();
        volatile boolean fail;
        final boolean synchronous;

        CountingStore(boolean fail, boolean synchronous) {
            this.fail = fail;
            this.synchronous = synchronous;
        }

        ZLinkLocationStore provider() {
            return (ZLinkLocationStore)
                    Proxy.newProxyInstance(
                            ZLinkLocationStore.class.getClassLoader(),
                            new Class<?>[] {ZLinkLocationStore.class},
                            (proxy, method, args) -> {
                                String prefix =
                                        switch (method.getName()) {
                                            case "scan" ->
                                                    ((ZLinkStoreScanRequest) args[0]).prefix();
                                            case "read" -> ((ZLinkStoreKey) args[0]).value();
                                            default -> "";
                                        };
                                if (prefix.startsWith(CAPACITY_PREFIX)) {
                                    capacityReads.incrementAndGet();
                                    if (fail) {
                                        var failure =
                                                new IllegalStateException("capacity-read-failure");
                                        if (synchronous) throw failure;
                                        return CompletableFuture.failedFuture(failure);
                                    }
                                }
                                try {
                                    return method.invoke(delegate, args);
                                } catch (InvocationTargetException failure) {
                                    throw failure.getCause();
                                }
                            });
        }
    }

    public record Room(ZLinkSpotContext context) implements ZLinkSpot<ZLinkActor> {
        public CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        public CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        public void configure() {}
    }
}
