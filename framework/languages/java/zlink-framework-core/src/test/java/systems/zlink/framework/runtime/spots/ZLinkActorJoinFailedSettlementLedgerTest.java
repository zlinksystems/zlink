package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.actors.ZLinkActorJoinOperationId;
import systems.zlink.framework.actors.ZLinkActorRelocationAdapter;
import systems.zlink.framework.actors.ZLinkRelocationCancellation;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.ZLinkPageRequest;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.actors.ZLinkSessionRelocationPeerClient;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationCoordinator;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.internal.relocation.ZLinkActorJoinRelocationPort;
import systems.zlink.framework.runtime.internal.relocation.ZLinkRelocationAdapterRegistry;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotActorJoinResult;
import systems.zlink.framework.spots.ZLinkSpotContext;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * A Join source whose settlement fails (for example {@code Unavailable} at the host stop deadline,
 * host relocation flow section 14) releases its ledger entry: the cleanup waiters end with that
 * failure, the entry is gone, and the unit makes no further Store call. The test-side {@code
 * orTimeout} only bounds the future under assertion; it is not a product timeout.
 */
final class ZLinkActorJoinFailedSettlementLedgerTest {
    private static final String MESH = "failed-settlement-ledger";
    private static final String ACTOR_ID = "actor-ledger";
    private static final String ACTOR_TYPE = "player";
    private static final String SPOT_TYPE = "room";
    private static final String TARGET_SPOT_ID = "room-ledger";
    private static final RoutingId SOURCE_RID = RoutingId.from("ledger-source");
    private static final RoutingId TARGET_RID = RoutingId.from("ledger-target");
    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    private static final long WAIT_SECONDS = 10;
    private static final systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation
            OPEN = () -> false;

    @Test
    void failedSettlementReleasesTheSourceLedgerWithoutFurtherStoreCalls() throws Exception {
        assertSettlement(false, false, false, StageOutcome.READY);
    }

    @Test
    void failedSettlementReleasesWaitersAfterPreparationLaneCloses() throws Exception {
        assertSettlement(true, false, false, StageOutcome.READY);
    }

    /** Host relocation §14: an undecided unit frees its retained work, even without its record. */
    @Test
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void failedSettlementFreesWorkWhoseRecordCannotBeRead() throws Exception {
        assertSettlement(false, true, false, StageOutcome.READY);
    }

    /** Relocation §4.4: the won Preserve fence resumes the source without another Store answer. */
    @Test
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void preservedSourceResumesItsWorkWithoutTheStore() throws Exception {
        assertSettlement(false, false, true, StageOutcome.READY);
    }

    @Test
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void explicitFailureResumesSourceWithoutTheStore() throws Exception {
        assertSettlement(false, false, false, StageOutcome.REJECTED);
    }

    @Test
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void unansweredPrepareKeepsTheSourceSealedWithoutTheStore() throws Exception {
        assertSettlement(false, false, false, StageOutcome.UNANSWERED);
    }

    private enum StageOutcome {
        READY,
        REJECTED,
        UNANSWERED
    }

    private static void assertSettlement(
            boolean closeLane,
            boolean unreadableRecord,
            boolean preserved,
            StageOutcome stageOutcome)
            throws Exception {
        var locations = new ZLinkInMemoryLocationRepository();
        var targetOptions = options(TARGET_RID, "inproc://ledger-target", locations);
        var sourceOptions = options(SOURCE_RID, "inproc://ledger-source", locations);
        try (ZLinkFrameworkRuntime targetHost =
                        ZLinkFrameworkRuntimeTestAccess.start(targetOptions);
                ZLinkFrameworkRuntime sourceHost =
                        ZLinkFrameworkRuntimeTestAccess.start(sourceOptions)) {
            ZLinkFrameworkRuntimeTestAccess.awaitServingByRenewal(targetHost);
            ZLinkFrameworkRuntimeTestAccess.awaitServingByRenewal(sourceHost);
            var sourceSpots = ZLinkFrameworkRuntimeTestAccess.spots(sourceHost);
            var sourceActors = ZLinkFrameworkRuntimeTestAccess.actors(sourceHost);
            targetHost
                    .spotManager()
                    .getOrCreate(TARGET_SPOT_ID, SPOT_TYPE)
                    .submit()
                    .toCompletableFuture()
                    .get();
            assertInstanceOf(
                    ZLinkActorCreateResult.Created.class,
                    sourceHost
                            .actorManager()
                            .create(ACTOR_ID, ACTOR_TYPE)
                            .submit()
                            .toCompletableFuture()
                            .get());

            var repository = new ZLinkProviderLocationRepository(locations);
            var storeCalls = new AtomicInteger();
            var storeLost = new AtomicBoolean();
            ZLinkLocationRepository observed = counting(repository, storeCalls, storeLost);
            var coordinator = new ZLinkAggregateRelocationCoordinator(observed, ignored -> true);
            ZLinkMeshNodeDescriptor sourceDescriptor = descriptor(repository, SOURCE_RID);
            ZLinkMeshNodeDescriptor targetDescriptor = descriptor(repository, TARGET_RID);
            ZLinkAuthoritySnapshot targetSpotAuthority =
                    assertInstanceOf(
                            ZLinkAuthoritySnapshot.class,
                            repository
                                    .read(ZLinkAuthorityKeyCodec.spot(TARGET_SPOT_ID), OPEN)
                                    .toCompletableFuture()
                                    .get());
            var actorLeftHandler = new AtomicReference<ZLinkInternalMeshNode.ActorLeftHandler>();
            var node = inertNode(actorLeftHandler);
            var adapters =
                    new ZLinkRelocationAdapterRegistry(
                            sourceOptions.registration(), ZLinkHandlerActivator.reflection());
            var builder =
                    new ZLinkStandaloneActorRelocationSourceBuilder(
                            MESH,
                            SOURCE_RID,
                            sourceDescriptor.lifecycleGeneration(),
                            observed,
                            systems.zlink.framework.testing.ZLinkDescriptorLeaseTestFixture
                                    .resolver(observed),
                            coordinator,
                            sourceSpots.actorSessions(),
                            adapters,
                            sourceOptions
                                    .registration()
                                    .meshNodes()
                                    .getFirst()
                                    .relocatableActorFactories(),
                            sourceSpots,
                            new ZLinkSessionRelocationPeerClient(node),
                            TIMEOUT);
            var settlement = new CompletableFuture<ZLinkRelocationTransitionClient.Settlement>();
            var lane =
                    sourceSpots
                            .actorSessions()
                            .actorRelocationLaneAsync(ACTOR_ID)
                            .toCompletableFuture()
                            .get(WAIT_SECONDS, TimeUnit.SECONDS);
            var runs = new AtomicInteger();
            var released = new AtomicInteger();
            var held = new AtomicReference<CompletionStage<Void>>();
            var secondHeld = new AtomicReference<CompletionStage<Void>>();
            var order = new java.util.ArrayList<String>();
            Runnable holdWork =
                    () ->
                            held.set(
                                    lane.enqueueMessage(
                                            "held",
                                            ignored -> true,
                                            () -> {
                                                if (unreadableRecord)
                                                    throw new IllegalStateException(
                                                            "the held record cannot be read");
                                                return new byte[] {1};
                                            },
                                            () -> {
                                                runs.incrementAndGet();
                                                order.add("first");
                                                return CompletableFuture.completedFuture(null);
                                            },
                                            released::incrementAndGet,
                                            null));
            var join = new ZLinkActorJoinCanonicalAdapter(sourceActors, sourceSpots);
            join.register(
                    MESH,
                    node,
                    builder,
                    new HeldSettlement(
                            settlement,
                            () -> {
                                holdWork.run();
                                if (stageOutcome == StageOutcome.REJECTED) {
                                    secondHeld.set(
                                            lane.enqueueMessage(
                                                    "second",
                                                    ignored -> true,
                                                    () -> new byte[] {2},
                                                    () -> {
                                                        order.add("second");
                                                        return CompletableFuture.completedFuture(
                                                                null);
                                                    },
                                                    () -> {},
                                                    null));
                                }
                                if (stageOutcome != StageOutcome.READY) storeLost.set(true);
                            },
                            stageOutcome),
                    java.time.InstantSource.system());

            ZLinkActor actor = sourceActors.localActor(ACTOR_ID).orElseThrow();
            var sourceRef = sourceActors.currentRef(actor);
            var goal =
                    new ZLinkActorJoinRelocationPort.Goal(
                            UUID.randomUUID(),
                            new ZLinkActorJoinOperationId(0x1111L, 0x2222L),
                            sourceRef,
                            MESH,
                            ACTOR_TYPE,
                            TARGET_SPOT_ID,
                            targetSpotAuthority.objectGeneration(),
                            TARGET_RID,
                            targetDescriptor.lifecycleGeneration(),
                            targetSpotAuthority.authorityOwnerGeneration(),
                            targetDescriptor.leaseGeneration(),
                            new byte[] {9, 4},
                            null,
                            0L,
                            "application/json",
                            new byte[0],
                            "application/x-zlink-multipart",
                            true);

            if (stageOutcome != StageOutcome.READY) {
                try {
                    var failure =
                            assertThrows(
                                    ExecutionException.class,
                                    () ->
                                            join.relocate(goal, TIMEOUT)
                                                    .toCompletableFuture()
                                                    .get(WAIT_SECONDS, TimeUnit.SECONDS));
                    if (stageOutcome == StageOutcome.UNANSWERED) {
                        assertInstanceOf(
                                java.util.concurrent.TimeoutException.class, failure.getCause());
                        assertFalse(
                                lane.steady(), "the Aborted record precedes source restoration");
                        assertTrue(
                                lane.awaitQuiescence().toCompletableFuture().isDone(),
                                "an undecided source keeps no accepted work");
                        assertEquals(1, released.get(), "the held message resource is freed once");
                        assertEquals(0, runs.get());
                    } else {
                        var cause =
                                assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
                        assertEquals(ZLinkFrameworkException.class, cause.getClass());
                        assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, cause.kind());
                        assertEquals("target rejected relocation", cause.getMessage());
                        assertTrue(lane.steady(), "the owner keeps an open queue");
                        held.get().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
                        secondHeld.get().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
                        assertEquals(1, runs.get(), "each message runs once on its owner");
                        assertEquals(List.of("first", "second"), order);
                        assertEquals(0, join.sourceAttemptCountForTest());
                    }
                } finally {
                    var seal =
                            lane.relocationPreparationSeal()
                                    .toCompletableFuture()
                                    .get(WAIT_SECONDS, TimeUnit.SECONDS);
                    if (seal.isPresent()) {
                        lane.abortRelocation(seal.orElseThrow())
                                .toCompletableFuture()
                                .get(WAIT_SECONDS, TimeUnit.SECONDS);
                    }
                }
                return;
            }

            var submission =
                    join.relocate(goal, TIMEOUT)
                            .toCompletableFuture()
                            .get(WAIT_SECONDS, TimeUnit.SECONDS);
            var cleanup = join.awaitSourceCleanup(ACTOR_ID, sourceRef.generation());
            assertFalse(cleanup.toCompletableFuture().isDone(), "settlement is still pending");
            assertEquals(1, join.sourceAttemptCountForTest());

            CompletableFuture<Void> actorLeft = null;
            if (closeLane) {
                var sourceAuthority =
                        assertInstanceOf(
                                ZLinkAuthoritySnapshot.class,
                                repository
                                        .read(ZLinkAuthorityKeyCodec.actor(ACTOR_ID), OPEN)
                                        .toCompletableFuture()
                                        .get());
                var membership =
                        new ZLinkActorAuthorityPayloadCodec()
                                .decode(sourceAuthority.payload())
                                .orElseThrow();
                var left =
                        new ZLinkServiceM6BWireCodec.ActorLeft(
                                new ZLinkServiceM6BWireCodec.ActorIdentity(
                                        ACTOR_ID, sourceRef.generation()),
                                membership.currentSpotId(),
                                membership.currentSpotGeneration(),
                                sourceAuthority.authorityOwnerGeneration() + 1);
                actorLeft =
                        actorLeftHandler
                                .get()
                                .handle(TARGET_RID, targetDescriptor.lifecycleGeneration(), left)
                                .toCompletableFuture();
                assertFalse(actorLeft.isDone(), "ActorLeft is waiting for settlement");
                join.preparationLane()
                        .closeAsync()
                        .toCompletableFuture()
                        .get(WAIT_SECONDS, TimeUnit.SECONDS);
            }

            assertFalse(held.get().toCompletableFuture().isDone(), "the seal holds the work");
            if (preserved) {
                storeLost.set(true);
                settlement.complete(ZLinkRelocationTransitionClient.Settlement.SOURCE_PRESERVED);
                assertThrows(
                        ExecutionException.class,
                        () ->
                                submission
                                        .sourceCleanup()
                                        .toCompletableFuture()
                                        .get(WAIT_SECONDS, TimeUnit.SECONDS));
                assertTrue(lane.steady(), "the owner keeps an open queue");
                held.get().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
                assertEquals(1, runs.get(), "each message runs once on its owner");
                return;
            }

            int callsAtFailure = storeCalls.get();
            var settlementFailure =
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                            "host stop deadline reached before the unit settled");
            settlement.completeExceptionally(settlementFailure);
            // The waiters end exceptionally with the settlement failure. No source leave is owed.
            var cleanupWaiter =
                    cleanup.toCompletableFuture().orTimeout(WAIT_SECONDS, TimeUnit.SECONDS);
            var leftWaiter =
                    actorLeft == null ? null : actorLeft.orTimeout(WAIT_SECONDS, TimeUnit.SECONDS);
            assertAll(
                    () ->
                            assertSame(
                                    settlementFailure,
                                    assertThrows(ExecutionException.class, cleanupWaiter::get)
                                            .getCause(),
                                    "awaitSourceCleanup"),
                    () -> {
                        if (leftWaiter != null) {
                            assertSame(
                                    settlementFailure,
                                    assertThrows(ExecutionException.class, leftWaiter::get)
                                            .getCause(),
                                    "ActorLeft");
                        }
                    });
            assertThrows(
                    ExecutionException.class,
                    () ->
                            submission
                                    .sourceCleanup()
                                    .toCompletableFuture()
                                    .get(WAIT_SECONDS, TimeUnit.SECONDS));

            assertEquals(0, join.sourceAttemptCountForTest(), "the ledger entry is removed");
            var again = join.awaitSourceCleanup(ACTOR_ID, sourceRef.generation());
            assertTrue(
                    again.toCompletableFuture().isDone()
                            && !again.toCompletableFuture().isCompletedExceptionally(),
                    "a later waiter for the same Actor returns immediately");
            assertEquals(callsAtFailure, storeCalls.get(), "no Store call after the failure");
            assertTrue(
                    lane.awaitQuiescence().toCompletableFuture().isDone(),
                    "an undecided source keeps no accepted work");
            assertEquals(1, released.get(), "the held message resource is freed once");
            assertEquals(0, runs.get(), "an undecided source runs no accepted work");
        }
    }

    private record HeldSettlement(
            CompletableFuture<ZLinkRelocationTransitionClient.Settlement> settlement,
            Runnable whileSealed,
            StageOutcome stageOutcome)
            implements ZLinkRelocationTransitionClient {
        @Override
        public CompletionStage<Void> stage(
                RoutingId targetNodeRid,
                ZLinkSpotRetireControl.StageRequest request,
                Duration timeout,
                Instant deadline) {
            whileSealed.run();
            if (stageOutcome == StageOutcome.UNANSWERED) {
                return CompletableFuture.failedFuture(
                        new java.util.concurrent.TimeoutException(
                                "prepare reply deadline elapsed"));
            }
            if (stageOutcome == StageOutcome.REJECTED) {
                return CompletableFuture.failedFuture(
                        new ZLinkRelocationHandOff.ExplicitFailure(
                                new ZLinkFrameworkException(
                                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                                        "target rejected relocation")));
            }
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> relay(
                RoutingId targetNodeRid,
                ZLinkSpotRetireControl.Fence fence,
                WireRecord frozenRecord,
                Duration timeout) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> publish(
                RoutingId targetNodeRid, ZLinkSpotRetireControl.Fence fence, Duration timeout) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Settlement> settle(
                RoutingId targetNodeRid, ZLinkSpotRetireControl.Fence fence, Instant preserveAt) {
            return settlement;
        }

        @Override
        public CompletionStage<AuthoritySettlement> settleAuthority(
                RoutingId targetNodeRid,
                ZLinkSpotRetireControl.Fence fence,
                Instant preserveAt,
                java.util.function.Consumer<
                                systems.zlink.framework.runtime.internal.relocation
                                        .ZLinkAuthorityUnsettledAtStopException>
                        onStopDeadline,
                ZLinkActorJoinCanonicalAdapter.SourceLeaveReceipt receipt,
                boolean preserveImmediately) {
            return settlement.thenApply(outcome -> new AuthoritySettlement(outcome, null));
        }

        @Override
        public CompletionStage<Void> abort(
                RoutingId targetNodeRid, ZLinkSpotRetireControl.Fence fence, Duration timeout) {
            return CompletableFuture.completedFuture(null);
        }
    }

    private static ZLinkInternalMeshNode inertNode(
            AtomicReference<ZLinkInternalMeshNode.ActorLeftHandler> actorLeftHandler) {
        return (ZLinkInternalMeshNode)
                Proxy.newProxyInstance(
                        ZLinkInternalMeshNode.class.getClassLoader(),
                        new Class<?>[] {ZLinkInternalMeshNode.class},
                        (proxy, method, arguments) -> {
                            if (method.getName().equals("setActorLeftHandler")) {
                                actorLeftHandler.set(
                                        (ZLinkInternalMeshNode.ActorLeftHandler) arguments[0]);
                                return null;
                            }
                            if (method.getDeclaringClass() == Object.class)
                                return method.invoke(proxy, arguments);
                            throw new UnsupportedOperationException(method.getName());
                        });
    }

    private static ZLinkLocationRepository counting(
            ZLinkLocationRepository delegate, AtomicInteger calls, AtomicBoolean lost) {
        return (ZLinkLocationRepository)
                Proxy.newProxyInstance(
                        ZLinkLocationRepository.class.getClassLoader(),
                        new Class<?>[] {ZLinkLocationRepository.class},
                        (proxy, method, arguments) -> {
                            calls.incrementAndGet();
                            if (lost.get())
                                return CompletableFuture.failedFuture(
                                        new IllegalStateException("store is unreachable"));
                            try {
                                return method.invoke(delegate, arguments);
                            } catch (InvocationTargetException failure) {
                                throw failure.getCause();
                            }
                        });
    }

    private static ZLinkMeshNodeDescriptor descriptor(
            ZLinkLocationRepository repository, RoutingId rid) {
        return repository
                .listMeshNodes(MESH, ZLinkPageRequest.firstPage())
                .toCompletableFuture()
                .join()
                .items()
                .stream()
                .filter(value -> value.rid().equals(rid))
                .findFirst()
                .orElseThrow();
    }

    private static DefaultZLinkFrameworkOptions options(
            RoutingId rid, String endpoint, ZLinkInMemoryLocationRepository locations) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(locations);
        options.registration().locations().options().setRouteCacheMaxAge(Duration.ZERO);
        var mesh = options.addRouteMesh(MESH).setRoutingId(rid).listen(endpoint);
        mesh.channelName(MESH).server();
        mesh.objects()
                .server()
                .addEntrySpot(LedgerEntrySpot.class)
                .addSpotFactory(SPOT_TYPE, LedgerSpot.class, factory -> factory.disableRelocation())
                .addActorFactory(
                        ACTOR_TYPE,
                        LedgerActor.class,
                        LedgerActorFactory.class,
                        factory -> factory.preserveStateWith(LedgerAdapter.class));
        options.validate();
        return options;
    }

    public static final class LedgerEntrySpot implements ZLinkEntrySpot<ZLinkActor> {
        private final ZLinkEntrySpotContext context;

        public LedgerEntrySpot(ZLinkEntrySpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkEntrySpotContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class LedgerSpot implements ZLinkSpot<ZLinkActor> {
        private final ZLinkSpotContext context;

        public LedgerSpot(ZLinkSpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            return CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.accept());
        }
    }

    public static final class LedgerActor implements ZLinkActor {
        private final ZLinkActorContext context;

        public LedgerActor(ZLinkActorContext context) {
            this.context = context;
        }

        @Override
        public ZLinkActorContext context() {
            return context;
        }
    }

    public static final class LedgerActorFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new LedgerActor(context));
        }
    }

    public static final class LedgerAdapter implements ZLinkActorRelocationAdapter<LedgerActor> {
        @Override
        public CompletionStage<byte[]> capture(
                LedgerActor actor, ZLinkRelocationCancellation cancellation) {
            return CompletableFuture.completedFuture(new byte[] {7, 2, 6});
        }

        @Override
        public CompletionStage<Void> restore(
                LedgerActor actor, byte[] state, ZLinkRelocationCancellation cancellation) {
            return CompletableFuture.completedFuture(null);
        }
    }
}
