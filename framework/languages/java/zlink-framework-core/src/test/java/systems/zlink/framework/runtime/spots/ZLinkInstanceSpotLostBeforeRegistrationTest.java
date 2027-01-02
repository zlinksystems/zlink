/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.execution.ZLinkExecutionLanePolicy;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.execution.ZLinkWorkerPool;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.binding.ZLinkJavaRawSpotNodeTestAccess;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.handlers.ZLinkScannedHandlerCatalog;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpot;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectCommitResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReservationRequest;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReserved;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementCapacityBundle;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkLocationRuntime;
import systems.zlink.framework.runtime.locations.ZLinkRegisteredLocationStores;
import systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec;
import systems.zlink.framework.spots.ZLinkInstanceSpot;
import systems.zlink.framework.spots.ZLinkInstanceSpotContext;
import systems.zlink.framework.spots.ZLinkSpotRequestHandler;
import systems.zlink.framework.testing.ZLinkTestCreationOperations;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

final class ZLinkInstanceSpotLostBeforeRegistrationTest {
    private static final String MESH = "lost-before-reg";
    private static final String INSTANCE_TYPE = "inst";
    private static final Duration IDLE_TIMEOUT = Duration.ofMinutes(17);
    private static final Duration WAIT = Duration.ofSeconds(10);

    @Test
    void creationPathLostBetweenConfirmReadyAndRegistrationLeavesNothing() throws Exception {
        var spotId = "create-lost-spot";
        var monotonicNanos = new AtomicLong();
        var store = new ZLinkInMemoryLocationRepository();
        var repo = new ZLinkProviderLocationRepository(store, monotonicNanos::get, Duration.ZERO);
        var scheduler = new RecordingScheduler();
        try (var runtime = startServer(store, repo, scheduler)) {
            var spots = ZLinkFrameworkRuntimeTestAccess.spots(runtime);
            var locations = ZLinkFrameworkRuntimeTestAccess.locationRuntime(runtime);
            var mesh = spots.routeMeshNodesByName.get(MESH);
            var nodeRid = mesh.status().routingId();
            var entered = new CompletableFuture<Void>();
            var release = new CompletableFuture<Void>();
            ZLinkSpotRuntimeTestAccess.beforeInstanceRegistration(
                    spots,
                    () -> {
                        if (entered.complete(null)) release.join();
                    });

            var created =
                    runtime.route()
                            .requestToSpot(spotId, new Probe("cold"))
                            .instanceSpot(INSTANCE_TYPE)
                            .inMesh(MESH)
                            .timeout(WAIT)
                            .submit(Reply.class)
                            .toCompletableFuture();
            entered.get(WAIT.toSeconds(), TimeUnit.SECONDS);

            var ready = readSnapshot(repo, spotId);
            replaceLease(repo, locations);
            awaitMissingRecord(repo, spotId);
            release.complete(null);

            var failure =
                    unwrap(
                            created.handle((ignored, error) -> error)
                                    .get(WAIT.toSeconds(), TimeUnit.SECONDS));
            var lost = assertInstanceOf(ZLinkFrameworkException.class, failure);
            assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, lost.kind());
            assertEquals(ZLinkLocationRuntime.rightLost().getMessage(), lost.getMessage());

            assertFalse(spots.instanceSpotActivations.containsKey(spotId));
            assertEquals(
                    0L,
                    ZLinkJavaRawSpotNodeTestAccess.spotAuthorityOwnerGeneration(
                            mesh.spotNode(), nodeRid, spotId, ready.objectGeneration()));
            assertEquals(0, scheduler.idleSchedules.get());
        } finally {
            scheduler.shutdown();
        }
    }

    @Test
    void relocationPathLostBetweenConfirmReadyAndRegistrationLeavesNothing() throws Exception {
        var spotId = "reloc-lost-spot";
        var monotonicNanos = new AtomicLong();
        var store = new ZLinkInMemoryLocationRepository();
        var repo = new ZLinkProviderLocationRepository(store, monotonicNanos::get, Duration.ZERO);
        var scheduler = new RecordingScheduler();
        var workerPool = new ZLinkWorkerPool(1, 1, Duration.ofSeconds(30));
        var closeCount = new AtomicInteger();
        try (var runtime = startServer(store, repo, scheduler)) {
            var spots = ZLinkFrameworkRuntimeTestAccess.spots(runtime);
            var locations = ZLinkFrameworkRuntimeTestAccess.locationRuntime(runtime);
            var mesh = spots.routeMeshNodesByName.get(MESH);
            var nodeRid = mesh.status().routingId();
            var nodeGeneration = mesh.status().lifecycleGeneration();
            var committed = seedReadySpot(repo, locations, nodeRid, nodeGeneration, spotId);

            var activation =
                    prepareBoundRelocatedActivation(
                            spots,
                            workerPool,
                            nodeRid,
                            spotId,
                            committed.objectGeneration(),
                            closeCount,
                            null);
            spots.setRelocatedInstanceAuthority(activation, committed);

            var gateEntered = new CompletableFuture<Void>();
            var gateRelease = new CompletableFuture<Void>();
            var gateHold =
                    activation
                            .context
                            .ownerQueue()
                            .underSharedSpotGateAsync(
                                    () -> {
                                        gateEntered.complete(null);
                                        gateRelease.join();
                                        return null;
                                    });
            gateEntered.get(WAIT.toSeconds(), TimeUnit.SECONDS);

            var published =
                    spots.publishRelocatedInstanceSpot(activation, committed).toCompletableFuture();
            awaitConfirmed(activation);
            activation.context.execution.discard();
            gateRelease.complete(null);
            gateHold.toCompletableFuture().get(WAIT.toSeconds(), TimeUnit.SECONDS);

            var failure =
                    unwrap(
                            published
                                    .handle((ignored, error) -> error)
                                    .get(WAIT.toSeconds(), TimeUnit.SECONDS));
            var lost = assertInstanceOf(ZLinkFrameworkException.class, failure);
            assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, lost.kind());
            assertEquals(ZLinkLocationRuntime.rightLost().getMessage(), lost.getMessage());

            assertFalse(spots.instanceSpotActivations.containsKey(spotId));
            assertEquals(
                    0L,
                    ZLinkJavaRawSpotNodeTestAccess.spotAuthorityOwnerGeneration(
                            mesh.spotNode(), nodeRid, spotId, committed.objectGeneration()));
            assertEquals(0, scheduler.idleSchedules.get());
            assertFalse(activation.context.ownerQueue().steady());
            assertEquals(1, closeCount.get());

            // Calling discard a second time is safe and closes resources only once.
            spots.discardInstanceSpotActivation(activation)
                    .toCompletableFuture()
                    .get(WAIT.toSeconds(), TimeUnit.SECONDS);
            assertFalse(spots.instanceSpotActivations.containsKey(spotId));
            assertEquals(1, closeCount.get());
        } finally {
            workerPool.close();
            scheduler.shutdown();
        }
    }

    @Test
    void relocationPathAttachesDiscardFailureToRightLost() throws Exception {
        var spotId = "reloc-lost-cleanup-fail";
        var monotonicNanos = new AtomicLong();
        var store = new ZLinkInMemoryLocationRepository();
        var repo = new ZLinkProviderLocationRepository(store, monotonicNanos::get, Duration.ZERO);
        var cleanupFailure = new RuntimeException("instance close failed");
        var scheduler = new RecordingScheduler();
        var workerPool = new ZLinkWorkerPool(1, 1, Duration.ofSeconds(30));
        var closeCount = new AtomicInteger();
        try (var runtime = startServer(store, repo, scheduler)) {
            var spots = ZLinkFrameworkRuntimeTestAccess.spots(runtime);
            var locations = ZLinkFrameworkRuntimeTestAccess.locationRuntime(runtime);
            var mesh = spots.routeMeshNodesByName.get(MESH);
            var nodeRid = mesh.status().routingId();
            var nodeGeneration = mesh.status().lifecycleGeneration();
            var committed = seedReadySpot(repo, locations, nodeRid, nodeGeneration, spotId);

            var activation =
                    prepareBoundRelocatedActivation(
                            spots,
                            workerPool,
                            nodeRid,
                            spotId,
                            committed.objectGeneration(),
                            closeCount,
                            cleanupFailure);
            spots.setRelocatedInstanceAuthority(activation, committed);

            var gateEntered = new CompletableFuture<Void>();
            var gateRelease = new CompletableFuture<Void>();
            var gateHold =
                    activation
                            .context
                            .ownerQueue()
                            .underSharedSpotGateAsync(
                                    () -> {
                                        gateEntered.complete(null);
                                        gateRelease.join();
                                        return null;
                                    });
            gateEntered.get(WAIT.toSeconds(), TimeUnit.SECONDS);

            var published =
                    spots.publishRelocatedInstanceSpot(activation, committed).toCompletableFuture();
            awaitConfirmed(activation);
            activation.context.execution.discard();
            gateRelease.complete(null);
            gateHold.toCompletableFuture().get(WAIT.toSeconds(), TimeUnit.SECONDS);

            var failure =
                    unwrap(
                            published
                                    .handle((ignored, error) -> error)
                                    .get(WAIT.toSeconds(), TimeUnit.SECONDS));
            var lost = assertInstanceOf(ZLinkFrameworkException.class, failure);
            assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, lost.kind());
            assertEquals(ZLinkLocationRuntime.rightLost().getMessage(), lost.getMessage());
            assertTrue(
                    Arrays.asList(lost.getSuppressed()).contains(cleanupFailure),
                    () ->
                            "Expected suppressed cleanup failure, got: "
                                    + Arrays.toString(lost.getSuppressed()));
            assertSame(cleanupFailure, lost.getSuppressed()[0]);
            assertEquals(1, closeCount.get());
            assertFalse(spots.instanceSpotActivations.containsKey(spotId));
            assertEquals(0, scheduler.idleSchedules.get());
        } finally {
            workerPool.close();
            scheduler.shutdown();
        }
    }

    private static ZLinkInstanceSpotActivation prepareBoundRelocatedActivation(
            ZLinkSpotRuntime spots,
            ZLinkWorkerPool workerPool,
            RoutingId nodeRid,
            String spotId,
            long objectGeneration,
            AtomicInteger closeCount,
            RuntimeException closeFailure)
            throws Exception {
        var realBackend = spots.nodeByRid(MESH, nodeRid).createSpot(spotId, objectGeneration);
        var backendSpot =
                (ZLinkBackendSpot)
                        Proxy.newProxyInstance(
                                ZLinkBackendSpot.class.getClassLoader(),
                                new Class<?>[] {ZLinkBackendSpot.class},
                                (proxy, method, args) -> {
                                    if (method.getName().equals("closeInstanceSpot")) {
                                        closeCount.incrementAndGet();
                                        if (closeFailure != null) {
                                            realBackend.closeInstanceSpot();
                                            throw closeFailure;
                                        }
                                    }
                                    try {
                                        return method.invoke(realBackend, args);
                                    } catch (InvocationTargetException wrapped) {
                                        throw wrapped.getCause();
                                    }
                                });
        var ownerQueue =
                new ZLinkSerialExecutionQueue(
                        spots.serialExecutor(), ZLinkExecutionLanePolicy.spot());
        new ZLinkSerialExecutionQueue.SharedSpotGate(ownerQueue);
        var context =
                new DefaultInstanceSpotContext(
                        spots,
                        workerPool,
                        new ZLinkSpotHandlerLoader(
                                new ZLinkScannedHandlerCatalog(List.of()),
                                new ZLinkSpotActorHandlerCatalog(null),
                                handlerType -> null),
                        MESH,
                        nodeRid,
                        backendSpot,
                        ownerQueue);
        ZLinkInstanceSpot spot = () -> context;
        var activation = new ZLinkInstanceSpotActivation(spots, null, spot, backendSpot, context);
        context.bind(spot, activation);
        context.prepareRelocationTarget(() -> CompletableFuture.completedFuture(null))
                .toCompletableFuture()
                .get(WAIT.toSeconds(), TimeUnit.SECONDS);
        return activation;
    }

    private static ZLinkFrameworkRuntime startServer(
            ZLinkInMemoryLocationRepository store,
            ZLinkLocationRepository repo,
            RecordingScheduler scheduler)
            throws Exception {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        options.addRouteMesh(MESH)
                .listen("tcp://127.0.0.1:0")
                .setRoutingId(RoutingId.from("inst-lost-node"))
                .setInstanceSpotIdleTimeout(IDLE_TIMEOUT)
                .objects()
                .server()
                .addInstanceSpotFactory(
                        INSTANCE_TYPE, Instance.class, factory -> factory.disableRelocation());
        var runtime =
                ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                        options,
                        new ZLinkJavaBackendAdapterFactory(),
                        ZLinkHandlerActivator.reflection(),
                        null,
                        new ZLinkFrameworkRuntimeTestAccess.Construction()
                                .locationStores(ZLinkRegisteredLocationStores.fromUnified(repo))
                                .spotTimerExecutor(scheduler.executor()));
        ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                .toCompletableFuture()
                .get(WAIT.toSeconds(), TimeUnit.SECONDS);
        ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)
                .toCompletableFuture()
                .get(WAIT.toSeconds(), TimeUnit.SECONDS);
        assertTrue(runtime.isReady());
        return runtime;
    }

    private static ZLinkAuthoritySnapshot seedReadySpot(
            ZLinkLocationRepository repo,
            ZLinkLocationRuntime locations,
            RoutingId nodeRid,
            long nodeGeneration,
            String spotId)
            throws Exception {
        var owner = locations.currentOwnerToken();
        var key = ZLinkAuthorityKeyCodec.spot(spotId);
        var codec = new ZLinkServiceAuthorityPayloadCodec();
        byte[] creating =
                codec.encodeInstance(
                        ZLinkServiceAuthorityPayloadCodec.State.CREATING,
                        INSTANCE_TYPE,
                        spotId,
                        owner.ownerId(),
                        owner.leaseGeneration(),
                        MESH,
                        nodeRid,
                        nodeGeneration);
        byte[] ready =
                codec.encodeInstance(
                        ZLinkServiceAuthorityPayloadCodec.State.READY,
                        INSTANCE_TYPE,
                        spotId,
                        owner.ownerId(),
                        owner.leaseGeneration(),
                        MESH,
                        nodeRid,
                        nodeGeneration);
        var reserved =
                assertInstanceOf(
                        ZLinkObjectReserved.class,
                        repo.reserve(
                                        new ZLinkObjectReservationRequest(
                                                ZLinkPlacementObjectKind.INSTANCE_SPOT,
                                                key,
                                                INSTANCE_TYPE,
                                                ZLinkTestCreationOperations.forKind(
                                                        ZLinkPlacementObjectKind.INSTANCE_SPOT),
                                                new ZLinkMeshNodeDescriptorKey(MESH, nodeRid),
                                                nodeGeneration,
                                                owner,
                                                creating,
                                                ZLinkPlacementCapacityBundle.spot(
                                                        ZLinkPlacementObjectKind.INSTANCE_SPOT,
                                                        INSTANCE_TYPE,
                                                        1)),
                                        () -> false)
                                .toCompletableFuture()
                                .get(WAIT.toSeconds(), TimeUnit.SECONDS));
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                repo.commit(reserved.reservation(), ready, () -> false)
                        .toCompletableFuture()
                        .get(WAIT.toSeconds(), TimeUnit.SECONDS));
        return readSnapshot(repo, spotId);
    }

    private static ZLinkAuthoritySnapshot readSnapshot(ZLinkLocationRepository repo, String spotId)
            throws Exception {
        return assertInstanceOf(
                ZLinkAuthoritySnapshot.class,
                repo.read(ZLinkAuthorityKeyCodec.spot(spotId), () -> false)
                        .toCompletableFuture()
                        .get(WAIT.toSeconds(), TimeUnit.SECONDS));
    }

    private static void replaceLease(ZLinkLocationRepository repo, ZLinkLocationRuntime locations)
            throws Exception {
        var ended = locations.descriptorPublicationOwnerToken();
        repo.releaseOwnerLease(ended).toCompletableFuture().get(WAIT.toSeconds(), TimeUnit.SECONDS);
        assertTrue(
                locations
                        .renewOwnerLeaseOnce()
                        .toCompletableFuture()
                        .get(WAIT.toSeconds(), TimeUnit.SECONDS),
                locations::lastError);
        assertNotEquals(ended, locations.currentOwnerToken());
    }

    private static void awaitMissingRecord(ZLinkLocationRepository repo, String spotId)
            throws Exception {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (System.nanoTime() < deadline) {
            if (repo.read(ZLinkAuthorityKeyCodec.spot(spotId), () -> false)
                            .toCompletableFuture()
                            .get(WAIT.toSeconds(), TimeUnit.SECONDS)
                    instanceof ZLinkAuthorityMissing) {
                return;
            }
            Thread.yield();
        }
        throw new AssertionError("authority record remained after discard: " + spotId);
    }

    private static void awaitConfirmed(ZLinkInstanceSpotActivation activation) {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (System.nanoTime() < deadline) {
            if (activation.context.execution.authorityConfirmed()) {
                return;
            }
            Thread.onSpinWait();
        }
        throw new AssertionError("confirmReady did not complete while gate was held");
    }

    private static Throwable unwrap(Throwable failure) {
        Throwable current = failure;
        while ((current instanceof CompletionException || current instanceof ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    private static final class RecordingScheduler {
        private final ScheduledExecutorService delegate =
                Executors.newSingleThreadScheduledExecutor();
        final AtomicInteger idleSchedules = new AtomicInteger();

        ScheduledExecutorService executor() {
            return (ScheduledExecutorService)
                    Proxy.newProxyInstance(
                            ScheduledExecutorService.class.getClassLoader(),
                            new Class<?>[] {ScheduledExecutorService.class},
                            (proxy, method, args) -> {
                                if (method.getName().equals("schedule")
                                        && args != null
                                        && args.length == 3
                                        && args[1] instanceof Long delay
                                        && args[2] instanceof TimeUnit unit
                                        && unit.toNanos(delay) == IDLE_TIMEOUT.toNanos()) {
                                    idleSchedules.incrementAndGet();
                                }
                                return method.invoke(delegate, args);
                            });
        }

        void shutdown() {
            delegate.shutdownNow();
        }
    }

    public record Probe(String value) {}

    public record Reply(long generation) {}

    public static final class Instance implements ZLinkInstanceSpot {
        private final ZLinkInstanceSpotContext context;

        public Instance(ZLinkInstanceSpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkInstanceSpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addPacket(Handler.class);
        }
    }

    public static final class Handler implements ZLinkSpotRequestHandler<Instance, Probe, Reply> {
        @Override
        public CompletionStage<Reply> handle(Instance instance, Probe probe) {
            return CompletableFuture.completedFuture(
                    new Reply(instance.context.objectGeneration()));
        }
    }
}
