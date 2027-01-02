package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.actors.ZLinkActorJoinCompletion;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationMode;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationOutcome;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationReason;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerState;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.spots.ZLinkSpotRuntimeTestAccess;
import systems.zlink.framework.spots.ZLinkActorCreateResponse;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

final class ZLinkRelocationDiscardedObjectTest {
    private static final String ACTOR_TYPE = "zl252-worker";
    private static final Duration LIMIT = Duration.ofSeconds(15);

    private static String actorProviderAuthorityKey(String actorId) {
        return "authority\0actor\0" + actorId;
    }

    @Test
    void case3ControlAppDestroyClosingCasBeforeSealReturnsRelocatedNone() throws Exception {
        String actorId = "zl252-close-" + UUID.randomUUID().toString().substring(0, 8);
        try (var cluster = Cluster.start(actorId)) {
            var ref = get(cluster.source.host.actorManager().find(actorId)).orElseThrow();

            var readEntered = new CompletableFuture<Void>();
            var readRelease = new CompletableFuture<Void>();
            cluster.sourceControl.holdRead(
                    actorProviderAuthorityKey(actorId), readEntered, readRelease);

            var relocation =
                    cluster.source
                            .host
                            .relocate(
                                    new ZLinkFrameworkRelocationOptions(
                                            ZLinkFrameworkRelocationMode.PLANNED_MAINTENANCE,
                                            null,
                                            LIMIT))
                            .toCompletableFuture();
            readEntered.get(LIMIT.toSeconds(), TimeUnit.SECONDS);

            boolean destroyed = get(cluster.source.host.actorManager().destroy(ref));
            assertTrue(destroyed);

            readRelease.complete(null);
            var result = relocation.get(LIMIT.toSeconds(), TimeUnit.SECONDS);
            var hostState = cluster.source.host.status().state();
            System.out.println(
                    "[ZL-252 Java Case 3 observed] outcome="
                            + result.outcome()
                            + " reason="
                            + result.reason()
                            + " hostState="
                            + hostState);

            assertEquals(ZLinkFrameworkRelocationOutcome.RELOCATED, result.outcome());
            assertEquals(ZLinkFrameworkRelocationReason.NONE, result.reason());
            assertEquals(ZLinkFrameworkRuntimeState.RELOCATED, hostState);
        }
    }

    @Test
    void case1OwnerLeaseLossDiscardDuringRelocationMustReturnBlockedRelocationFailedAndError()
            throws Exception {
        String actorId = "zl252-lease-" + UUID.randomUUID().toString().substring(0, 8);
        try (var cluster = Cluster.start(actorId)) {
            var readEntered = new CompletableFuture<Void>();
            var readRelease = new CompletableFuture<Void>();
            cluster.sourceControl.holdRead(
                    actorProviderAuthorityKey(actorId), readEntered, readRelease);

            var relocation =
                    cluster.source
                            .host
                            .relocate(
                                    new ZLinkFrameworkRelocationOptions(
                                            ZLinkFrameworkRelocationMode.PLANNED_MAINTENANCE,
                                            null,
                                            LIMIT))
                            .toCompletableFuture();
            readEntered.get(LIMIT.toSeconds(), TimeUnit.SECONDS);

            var locations = cluster.source.locations;
            var owner = locations.currentOwnerToken();
            assertNotNull(owner);
            var repo = new ZLinkProviderLocationRepository(cluster.rawStore);
            get(repo.releaseOwnerLease(owner, () -> false));
            get(locations.renewOwnerLeaseOnce());
            awaitCondition(
                    "actor was not discarded after owner lease loss",
                    () -> !cluster.source.hasLocalActor(actorId));

            readRelease.complete(null);
            var result = relocation.get(LIMIT.toSeconds(), TimeUnit.SECONDS);
            var hostState = cluster.source.host.status().state();
            System.out.println(
                    "[ZL-252 Java Case 1 observed] outcome="
                            + result.outcome()
                            + " reason="
                            + result.reason()
                            + " hostState="
                            + hostState);

            assertEquals(ZLinkFrameworkRelocationOutcome.BLOCKED, result.outcome());
            assertEquals(ZLinkFrameworkRelocationReason.RELOCATION_FAILED, result.reason());
            assertEquals(ZLinkFrameworkRuntimeState.ERROR, hostState);
        }
    }

    @Test
    void
            case2SoloIsolationRule3DiscardWithValidLeaseDuringRelocationMustReturnBlockedRelocationFailed()
                    throws Exception {
        String actorId = "zl252-solo-" + UUID.randomUUID().toString().substring(0, 8);
        try (var cluster = Cluster.start(actorId)) {
            var locations = cluster.source.locations;
            var ownerBefore = locations.currentOwnerToken();
            assertNotNull(ownerBefore);
            get(locations.renewOwnerLeaseOnce());

            var readEntered = new CompletableFuture<Void>();
            var readRelease = new CompletableFuture<Void>();
            cluster.sourceControl.holdRead(
                    actorProviderAuthorityKey(actorId), readEntered, readRelease);

            var relocation =
                    cluster.source
                            .host
                            .relocate(
                                    new ZLinkFrameworkRelocationOptions(
                                            ZLinkFrameworkRelocationMode.PLANNED_MAINTENANCE,
                                            null,
                                            Duration.ofMinutes(5)))
                            .toCompletableFuture();
            readEntered.get(LIMIT.toSeconds(), TimeUnit.SECONDS);

            // Store temporarily unreachable (storeClock frozen -> lease valid) + target closed.
            cluster.sourceControl.unavailable = true;
            cluster.closeTarget();
            awaitCondition(
                    "source did not observe target peer disconnect",
                    () -> cluster.source.readyPeerCount() == 0);

            for (int elapsed = 0; elapsed < 100_000; elapsed += 5_000) {
                cluster.sourceMonoNanos.addAndGet(Duration.ofSeconds(5).toNanos());
                locations.isOwnerAdmissionOpen();
                try {
                    get(locations.renewOwnerLeaseOnce());
                } catch (Exception ignored) {
                    // Expected while store is unavailable.
                }
            }

            awaitCondition(
                    "actor was not discarded by Rule 3 solo isolation",
                    () -> !cluster.source.hasLocalActor(actorId));

            // Store recovers while lease is still valid.
            cluster.sourceControl.unavailable = false;
            boolean renewed = get(locations.renewOwnerLeaseOnce());
            var ownerAfter = locations.currentOwnerToken();
            System.out.println(
                    "[ZL-252 Java Case 2 renew] renewed="
                            + renewed
                            + " open="
                            + locations.isOwnerAdmissionOpen()
                            + " before="
                            + ownerBefore.ownerId()
                            + "/"
                            + ownerBefore.leaseGeneration()
                            + " after="
                            + ownerAfter.ownerId()
                            + "/"
                            + ownerAfter.leaseGeneration());
            readRelease.complete(null);
            assertTrue(renewed, "lease renewal must succeed with same token");
            assertEquals(ownerBefore.ownerId(), ownerAfter.ownerId());
            assertEquals(ownerBefore.leaseGeneration(), ownerAfter.leaseGeneration());

            var result = relocation.get(LIMIT.toSeconds(), TimeUnit.SECONDS);
            var hostState = cluster.source.host.status().state();
            System.out.println(
                    "[ZL-252 Java Case 2 observed] outcome="
                            + result.outcome()
                            + " reason="
                            + result.reason()
                            + " hostState="
                            + hostState);

            assertEquals(ZLinkFrameworkRelocationOutcome.BLOCKED, result.outcome());
            assertEquals(ZLinkFrameworkRelocationReason.RELOCATION_FAILED, result.reason());
            assertEquals(ZLinkFrameworkRuntimeState.SERVING, hostState);
            assertFalse(
                    cluster.source.hasLocalActor(actorId), "discarded actor must not be revived");
            String freshActorId = "zl252-fresh-" + UUID.randomUUID().toString().substring(0, 8);
            get(
                    cluster.source
                            .host
                            .actorManager()
                            .create(freshActorId, ACTOR_TYPE)
                            .inMesh(cluster.mesh)
                            .submit());
            assertTrue(
                    cluster.source.hasLocalActor(freshActorId),
                    "host in SERVING must create new actor");
        }
    }

    @Test
    void case3bRule3DiscardWithValidLeaseAfterAnotherActorCommittedMustEnterError()
            throws Exception {
        String actor1 = "zl252-c1-" + UUID.randomUUID().toString().substring(0, 8);
        String actor2 = "zl252-c2-" + UUID.randomUUID().toString().substring(0, 8);
        try (var cluster = Cluster.start(actor1, actor2)) {
            var locations = cluster.source.locations;
            var ownerBefore = locations.currentOwnerToken();
            assertNotNull(ownerBefore);
            get(locations.renewOwnerLeaseOnce());

            // In Java, preflight reads each actor first, then executePlan relocates actors in
            // parallel.
            // Hold actor2 on its SECOND read (prepare) so preflight passes and actor1 commits on
            // target.
            var readEntered = new CompletableFuture<Void>();
            var readRelease = new CompletableFuture<Void>();
            cluster.sourceControl.holdNthRead(
                    actorProviderAuthorityKey(actor2), 2, readEntered, readRelease);

            var relocation =
                    cluster.source
                            .host
                            .relocate(
                                    new ZLinkFrameworkRelocationOptions(
                                            ZLinkFrameworkRelocationMode.PLANNED_MAINTENANCE,
                                            null,
                                            Duration.ofMinutes(5)))
                            .toCompletableFuture();
            readEntered.get(LIMIT.toSeconds(), TimeUnit.SECONDS);
            awaitCondition(
                    "actor1 did not commit on target and retire on source",
                    () ->
                            cluster.target.hasLocalActor(actor1)
                                    && !cluster.source.hasLocalActor(actor1));

            cluster.sourceControl.unavailable = true;
            cluster.closeTarget();
            awaitCondition(
                    "source did not observe target peer disconnect",
                    () -> cluster.source.readyPeerCount() == 0);
            for (int elapsed = 0; elapsed < 100_000; elapsed += 5_000) {
                cluster.sourceMonoNanos.addAndGet(Duration.ofSeconds(5).toNanos());
                locations.isOwnerAdmissionOpen();
                try {
                    get(locations.renewOwnerLeaseOnce());
                } catch (Exception ignored) {
                }
            }
            awaitCondition(
                    "actor2 was not discarded by Rule 3",
                    () -> !cluster.source.hasLocalActor(actor2));

            cluster.sourceControl.unavailable = false;
            assertTrue(get(locations.renewOwnerLeaseOnce()));
            assertEquals(
                    ownerBefore.leaseGeneration(), locations.currentOwnerToken().leaseGeneration());
            readRelease.complete(null);

            var result = relocation.get(LIMIT.toSeconds(), TimeUnit.SECONDS);
            var hostState = cluster.source.host.status().state();
            System.out.println(
                    "[ZL-252 Java Case 3b observed] outcome="
                            + result.outcome()
                            + " reason="
                            + result.reason()
                            + " hostState="
                            + hostState);
            assertEquals(ZLinkFrameworkRelocationOutcome.BLOCKED, result.outcome());
            assertEquals(ZLinkFrameworkRelocationReason.RELOCATION_FAILED, result.reason());
            assertEquals(ZLinkFrameworkRuntimeState.ERROR, hostState);
        }
    }

    @Test
    void case4AlreadyDiscardedActorWhoseAuthorityBecomesMissingWithValidLeaseMustReturnServing()
            throws Exception {
        String actorId = "zl252-miss-" + UUID.randomUUID().toString().substring(0, 8);
        try (var cluster = Cluster.start(actorId)) {
            var locations = cluster.source.locations;
            var ownerBefore = locations.currentOwnerToken();
            assertNotNull(ownerBefore);
            get(locations.renewOwnerLeaseOnce());

            var readEntered = new CompletableFuture<Void>();
            var readRelease = new CompletableFuture<Void>();
            String authKey = actorProviderAuthorityKey(actorId);
            cluster.sourceControl.holdRead(authKey, readEntered, readRelease);

            var relocation =
                    cluster.source
                            .host
                            .relocate(
                                    new ZLinkFrameworkRelocationOptions(
                                            ZLinkFrameworkRelocationMode.PLANNED_MAINTENANCE,
                                            null,
                                            Duration.ofMinutes(5)))
                            .toCompletableFuture();
            readEntered.get(LIMIT.toSeconds(), TimeUnit.SECONDS);

            cluster.sourceControl.unavailable = true;
            cluster.closeTarget();
            awaitCondition(
                    "source did not observe target peer disconnect",
                    () -> cluster.source.readyPeerCount() == 0);
            for (int elapsed = 0; elapsed < 100_000; elapsed += 5_000) {
                cluster.sourceMonoNanos.addAndGet(Duration.ofSeconds(5).toNanos());
                locations.isOwnerAdmissionOpen();
                try {
                    get(locations.renewOwnerLeaseOnce());
                } catch (Exception ignored) {
                }
            }
            awaitCondition(
                    "actor was not discarded by Rule 3",
                    () -> !cluster.source.hasLocalActor(actorId));

            // Delete authority row in Store while lease remains valid.
            get(
                    cluster.rawStore.write(
                            new ZLinkStoreWriteRequest(
                                    java.util.List.of(),
                                    java.util.List.of(
                                            new systems.zlink.framework.locationprovider
                                                    .ZLinkStoreDelete(new ZLinkStoreKey(authKey)))),
                            () -> false));
            var afterDelete = get(cluster.rawStore.read(new ZLinkStoreKey(authKey), () -> false));
            assertTrue(
                    afterDelete
                            instanceof
                            systems.zlink.framework.locationprovider.ZLinkStoreReadMissing,
                    "authority must be Missing after deletion");

            cluster.sourceControl.unavailable = false;
            assertTrue(get(locations.renewOwnerLeaseOnce()));
            assertEquals(
                    ownerBefore.leaseGeneration(), locations.currentOwnerToken().leaseGeneration());
            readRelease.complete(null);

            var result = relocation.get(LIMIT.toSeconds(), TimeUnit.SECONDS);
            var hostState = cluster.source.host.status().state();
            System.out.println(
                    "[ZL-252 Java Case 4 observed] outcome="
                            + result.outcome()
                            + " reason="
                            + result.reason()
                            + " hostState="
                            + hostState);
            assertEquals(ZLinkFrameworkRelocationOutcome.BLOCKED, result.outcome());
            assertEquals(ZLinkFrameworkRelocationReason.RELOCATION_FAILED, result.reason());
            assertEquals(ZLinkFrameworkRuntimeState.SERVING, hostState);
        }
    }

    @Test
    void case5DiscardedActorThenOwnerLeaseLostDuringJudgmentMustEnterError() throws Exception {
        String actorId = "zl252-j1-" + UUID.randomUUID().toString().substring(0, 8);
        try (var cluster = Cluster.start(actorId)) {
            var locations = cluster.source.locations;
            get(locations.renewOwnerLeaseOnce());

            var readEntered = new CompletableFuture<Void>();
            var readRelease = new CompletableFuture<Void>();
            cluster.sourceControl.holdRead(
                    actorProviderAuthorityKey(actorId), readEntered, readRelease);

            var relocation =
                    cluster.source
                            .host
                            .relocate(
                                    new ZLinkFrameworkRelocationOptions(
                                            ZLinkFrameworkRelocationMode.PLANNED_MAINTENANCE,
                                            null,
                                            Duration.ofMinutes(5)))
                            .toCompletableFuture();
            readEntered.get(LIMIT.toSeconds(), TimeUnit.SECONDS);

            cluster.sourceControl.unavailable = true;
            cluster.closeTarget();
            awaitCondition(
                    "source did not observe target peer disconnect",
                    () -> cluster.source.readyPeerCount() == 0);
            for (int elapsed = 0; elapsed < 100_000; elapsed += 5_000) {
                cluster.sourceMonoNanos.addAndGet(Duration.ofSeconds(5).toNanos());
                locations.isOwnerAdmissionOpen();
                try {
                    get(locations.renewOwnerLeaseOnce());
                } catch (Exception ignored) {
                }
            }
            awaitCondition(
                    "actor was not discarded by Rule 3",
                    () -> !cluster.source.hasLocalActor(actorId));

            cluster.sourceControl.unavailable = false;
            assertTrue(get(locations.renewOwnerLeaseOnce()));
            var owner = locations.currentOwnerToken();
            var repo = new ZLinkProviderLocationRepository(cluster.rawStore);
            get(repo.releaseOwnerLease(owner, () -> false));
            get(locations.renewOwnerLeaseOnce());

            readRelease.complete(null);
            var result = relocation.get(LIMIT.toSeconds(), TimeUnit.SECONDS);
            var hostState = cluster.source.host.status().state();
            System.out.println(
                    "[ZL-252 Java Case 5 observed] outcome="
                            + result.outcome()
                            + " reason="
                            + result.reason()
                            + " hostState="
                            + hostState);
            assertEquals(ZLinkFrameworkRelocationOutcome.BLOCKED, result.outcome());
            assertEquals(ZLinkFrameworkRelocationReason.RELOCATION_FAILED, result.reason());
            assertEquals(ZLinkFrameworkRuntimeState.ERROR, hostState);
            var actors = ZLinkFrameworkRuntimeTestAccess.actors(cluster.source.host);
            assertEquals(0, actors.executionDiscardedRecordCount());
        }
    }

    @Test
    void discardRecordsDoNotAccumulateOutsideRelocation() throws Exception {
        String id1 = "zl252-leak-1-" + UUID.randomUUID().toString().substring(0, 8);
        String id2 = "zl252-leak-2-" + UUID.randomUUID().toString().substring(0, 8);
        String id3 = "zl252-leak-3-" + UUID.randomUUID().toString().substring(0, 8);
        try (var cluster = Cluster.start(id1, id2, id3)) {
            var locations = cluster.source.locations;
            var owner = locations.currentOwnerToken();
            var repo = new ZLinkProviderLocationRepository(cluster.rawStore);
            get(repo.releaseOwnerLease(owner, () -> false));
            get(locations.renewOwnerLeaseOnce());
            awaitCondition(
                    "actors were not discarded outside relocation",
                    () ->
                            !cluster.source.hasLocalActor(id1)
                                    && !cluster.source.hasLocalActor(id2)
                                    && !cluster.source.hasLocalActor(id3));
            var actors = ZLinkFrameworkRuntimeTestAccess.actors(cluster.source.host);
            assertEquals(0, actors.executionDiscardedRecordCount());
        }
    }

    private static <T> T get(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(LIMIT.toSeconds(), TimeUnit.SECONDS);
    }

    private static void awaitCondition(String message, BooleanSupplier predicate) throws Exception {
        long deadline = System.nanoTime() + LIMIT.toNanos();
        while (System.nanoTime() < deadline) {
            if (predicate.getAsBoolean()) return;
            Thread.sleep(10);
        }
        fail(message);
    }

    private static final class ControlledStore implements ZLinkLocationStore {
        private final ZLinkLocationStore inner;
        private volatile String holdReadKey;
        private volatile CompletableFuture<Void> readEntered;
        private volatile CompletableFuture<Void> readRelease;
        volatile boolean unavailable;

        ControlledStore(ZLinkLocationStore inner) {
            this.inner = inner;
        }

        private final java.util.concurrent.atomic.AtomicInteger holdReadSkip =
                new java.util.concurrent.atomic.AtomicInteger();

        void holdRead(
                String key, CompletableFuture<Void> entered, CompletableFuture<Void> release) {
            holdNthRead(key, 1, entered, release);
        }

        void holdNthRead(
                String key,
                int nth,
                CompletableFuture<Void> entered,
                CompletableFuture<Void> release) {
            this.holdReadSkip.set(nth - 1);
            this.holdReadKey = key;
            this.readEntered = entered;
            this.readRelease = release;
        }

        void releaseAll() {
            unavailable = false;
            var r = readRelease;
            if (r != null) r.complete(null);
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            String held = holdReadKey;
            if (held != null && held.equals(key.value())) {
                if (holdReadSkip.getAndDecrement() > 0) {
                    return inner.read(key, cancellation);
                }
                holdReadKey = null;
                var entered = readEntered;
                var release = readRelease;
                if (entered != null) entered.complete(null);
                if (release != null) {
                    return release.thenCompose(
                            ignored -> {
                                if (unavailable) {
                                    return CompletableFuture.failedFuture(
                                            new IllegalStateException("Store unavailable"));
                                }
                                return inner.read(key, cancellation);
                            });
                }
            }
            if (unavailable) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException("Store unavailable"));
            }
            return inner.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            if (unavailable) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException("Store unavailable"));
            }
            return inner.write(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            if (unavailable) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException("Store unavailable"));
            }
            return inner.scan(request, cancellation);
        }
    }

    public static final class Worker implements ZLinkActor {
        private final ZLinkActorContext context;

        public Worker(ZLinkActorContext context) {
            this.context = context;
        }

        @Override
        public ZLinkActorContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onJoinCompleted(ZLinkActorJoinCompletion completion) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class WorkerFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new Worker(context));
        }
    }

    public static final class EntrySpot implements ZLinkEntrySpot<Worker> {
        private final ZLinkEntrySpotContext context;

        public EntrySpot(ZLinkEntrySpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkEntrySpotContext context() {
            return context;
        }

        @Override
        public CompletionStage<ZLinkActorCreateResponse> onCreateActor(
                Worker actor, ZLinkMessage createRequest) {
            return CompletableFuture.completedFuture(ZLinkActorCreateResponse.accept());
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Worker actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Worker actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    private static final class NodeHost implements AutoCloseable {
        final String mesh;
        final ZLinkLocationRuntime locations;
        final ZLinkFrameworkRuntime host;
        private boolean closed;

        NodeHost(String mesh, ZLinkLocationRuntime locations, ZLinkFrameworkRuntime host) {
            this.mesh = mesh;
            this.locations = locations;
            this.host = host;
        }

        boolean hasLocalActor(String actorId) {
            return ZLinkFrameworkRuntimeTestAccess.actors(host)
                    .localActorAsync(actorId)
                    .toCompletableFuture()
                    .join()
                    .isPresent();
        }

        long readyPeerCount() {
            ZLinkInternalMeshNode node =
                    ZLinkSpotRuntimeTestAccess.routeMeshNodesByName(
                                    ZLinkFrameworkRuntimeTestAccess.spots(host))
                            .get(mesh);
            return node.peers().stream()
                    .filter(peer -> peer.state() == MeshPeerState.ADMITTED)
                    .count();
        }

        String endpoint() {
            return host.listenerStatus(ZLinkListenerKind.ROUTE_MESH, mesh).endpoint();
        }

        static NodeHost start(
                String label,
                String meshName,
                ZLinkLocationStore store,
                AtomicLong monoNanos,
                String peerEndpoint)
                throws Exception {
            var repo = new ZLinkProviderLocationRepository(store);
            var registered = ZLinkRegisteredLocationStores.fromUnified(repo);
            var locations =
                    new ZLinkLocationRuntime(
                            registered,
                            "zl252-" + label + "-" + UUID.randomUUID().toString().substring(0, 8),
                            Duration.ofSeconds(30),
                            Duration.ofSeconds(5),
                            Duration.ofSeconds(3),
                            monoNanos::get,
                            new ZLinkLocationFirstHeartbeatTest.RecordingScheduler(),
                            new ZLinkStateLane(Runnable::run));
            var options = new DefaultZLinkFrameworkOptions();
            options.addLocationStore(store);
            options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
            var mesh = options.addRouteMesh(meshName).listen("tcp://127.0.0.1:0");
            if (peerEndpoint != null) mesh.peerConnections().connect(peerEndpoint);
            var objects = mesh.objects().server();
            objects.addEntrySpot(EntrySpot.class);
            objects.addActorFactory(
                    ACTOR_TYPE,
                    Worker.class,
                    WorkerFactory.class,
                    factory -> factory.recreateOnRelocation());

            var construction =
                    new ZLinkFrameworkRuntimeTestAccess.Construction()
                            .locationRuntime(locations)
                            .locationStores(registered);
            var host =
                    ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                            options,
                            new ZLinkJavaBackendAdapterFactory(),
                            ZLinkHandlerActivator.services(),
                            null,
                            construction);
            try {
                get(ZLinkFrameworkRuntimeTestAccess.startupCompletion(host));
                assertTrue(host.isReady());
                return new NodeHost(meshName, locations, host);
            } catch (Exception | Error failure) {
                host.close();
                throw failure;
            }
        }

        @Override
        public void close() {
            if (closed) return;
            closed = true;
            host.close();
        }
    }

    private static final class Cluster implements AutoCloseable {
        final String mesh;
        final AtomicLong sourceMonoNanos;
        final ZLinkInMemoryLocationStore rawStore;
        final ControlledStore sourceControl;
        final NodeHost source;
        final NodeHost target;

        Cluster(
                String mesh,
                AtomicLong sourceMonoNanos,
                ZLinkInMemoryLocationStore rawStore,
                ControlledStore sourceControl,
                NodeHost source,
                NodeHost target) {
            this.mesh = mesh;
            this.sourceMonoNanos = sourceMonoNanos;
            this.rawStore = rawStore;
            this.sourceControl = sourceControl;
            this.source = source;
            this.target = target;
        }

        static Cluster start(String... actorIds) throws Exception {
            String mesh = "zl252-repro-" + UUID.randomUUID().toString().substring(0, 8);
            var sourceMonoNanos =
                    new AtomicLong(System.nanoTime() - Duration.ofMinutes(5).toNanos());
            var targetMonoNanos = new AtomicLong(System.nanoTime());
            var rawStore =
                    ZLinkInMemoryLocationStoreTestAccess.create(
                            Clock.fixed(Instant.now(), ZoneOffset.UTC));
            var sourceControl = new ControlledStore(rawStore);

            var source = NodeHost.start("source", mesh, sourceControl, sourceMonoNanos, null);
            for (String actorId : actorIds) {
                get(source.host.actorManager().create(actorId, ACTOR_TYPE).inMesh(mesh).submit());
                assertTrue(source.hasLocalActor(actorId), "actor must be hosted on source");
            }

            var target =
                    NodeHost.start("target", mesh, rawStore, targetMonoNanos, source.endpoint());
            awaitCondition(
                    "peers did not become ready",
                    () -> source.readyPeerCount() >= 1 && target.readyPeerCount() >= 1);

            return new Cluster(mesh, sourceMonoNanos, rawStore, sourceControl, source, target);
        }

        void closeTarget() {
            target.close();
        }

        @Override
        public void close() {
            sourceControl.releaseAll();
            target.close();
            source.close();
        }
    }
}
