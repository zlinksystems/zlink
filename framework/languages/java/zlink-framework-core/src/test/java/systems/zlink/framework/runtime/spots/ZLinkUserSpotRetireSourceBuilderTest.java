package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.*;

import static systems.zlink.framework.runtime.spots.ZLinkCanonicalRelocationProtocolTest.opaqueJournal;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.actors.ZLinkActorJoinCompletion;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.*;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerStages;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRequestResult;
import systems.zlink.framework.runtime.internal.execution.ZLinkQueuedWireRecord;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLaneTestAccess;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.*;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationCoordinator;
import systems.zlink.framework.runtime.internal.relocation.ZLinkRelocationAdapterRegistry;
import systems.zlink.framework.runtime.internal.service.ZLinkRelocationStreamFixture;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.runtime.spots.ZLinkUserSpotRetireSourceFixture.LiveSpot;
import systems.zlink.framework.runtime.spots.ZLinkUserSpotRetireSourceFixture.SnapshotAdapter;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotActorRequestHandler;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

final class ZLinkUserSpotRetireSourceBuilderTest {
    private static final ZLinkStoreCancellation NEVER = () -> false;
    private static final String MESH = "retire-source";
    private static final String STABLE_TYPE = "room";
    private static final String ACTOR_TYPE = "player";
    private static final String ACTOR_ID = "player-a";
    private static final String SECOND_ACTOR_ID = "player-b";
    private static final String SPOT_ID = "room-a";
    private static final RoutingId SOURCE_RID = RoutingId.from("source-node");
    private static final RoutingId TARGET_RID = RoutingId.from("target-node");

    @org.junit.jupiter.api.AfterEach
    void clearCaptureCheck() {
        SnapshotAdapter.captureCheck.set(null);
        TestActor.joinCompleted.set(null);
    }

    @Test
    void pendingUserSpotStateLaneReturnsSealAndAbortStagesWithoutWaiting() throws Exception {
        ZLinkInMemoryLocationRepository locations = new ZLinkInMemoryLocationRepository();
        try (ZLinkFrameworkRuntime host =
                ZLinkFrameworkRuntimeTestAccess.start(options(locations))) {
            host.spotManager()
                    .getOrCreate(SPOT_ID, STABLE_TYPE)
                    .submit()
                    .toCompletableFuture()
                    .get(3, TimeUnit.SECONDS);
            ZLinkSpotRuntime runtime =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(
                            host);
            DefaultSpotContext context = (DefaultSpotContext) LiveSpot.last.get().context();
            ZLinkUserSpotRelocationBarrier barrier =
                    context.relocationBarrier(runtime.actorSessions());
            var lane = barrier.stateLane;
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            CompletionStage<Void> held =
                    lane.runAsync(
                            () -> {
                                entered.countDown();
                                try {
                                    release.await();
                                } catch (InterruptedException failure) {
                                    Thread.currentThread().interrupt();
                                    throw new IllegalStateException(failure);
                                }
                            });
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            try {
                var sealCall =
                        CompletableFuture.supplyAsync(
                                () -> barrier.sealAtTurnBoundary(ignored -> true, () -> true));
                var abortCall = CompletableFuture.supplyAsync(() -> barrier.abortAsync(null));
                var sealing = sealCall.get(3, TimeUnit.SECONDS).toCompletableFuture();
                var aborting = abortCall.get(3, TimeUnit.SECONDS).toCompletableFuture();
                assertFalse(sealing.isDone());
                assertFalse(aborting.isDone());
                release.countDown();
                held.toCompletableFuture().get(3, TimeUnit.SECONDS);
                assertTrue(sealing.get(3, TimeUnit.SECONDS).isEmpty());
                assertFalse(aborting.get(3, TimeUnit.SECONDS));
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void applicationSignaledTurnWithoutRelocationCompletesBeforeNextJob() throws Exception {
        ZLinkInMemoryLocationRepository locations = new ZLinkInMemoryLocationRepository();
        LiveSpot.events.clear();
        try (ZLinkFrameworkRuntime host =
                ZLinkFrameworkRuntimeTestAccess.start(options(locations, true))) {
            host.spotManager()
                    .getOrCreate(SPOT_ID, STABLE_TYPE)
                    .submit()
                    .toCompletableFuture()
                    .get();
            DefaultSpotContext context = (DefaultSpotContext) LiveSpot.last.get().context();
            CompletableFuture<Void> releaseTurn = new CompletableFuture<>();
            CompletionStage<Void> first =
                    context.enqueueDispatch(
                            () -> {
                                LiveSpot.events.add("turn");
                                context.relocationReady().defer();
                                assertThrows(ZLinkFrameworkException.class, context::close);
                                return releaseTurn;
                            });
            CompletionStage<Void> next =
                    context.enqueueDispatch(
                            () -> {
                                LiveSpot.events.add("next");
                                return CompletableFuture.completedFuture(null);
                            });
            releaseTurn.complete(null);
            CompletableFuture.allOf(first.toCompletableFuture(), next.toCompletableFuture()).get();

            assertEquals(List.of("turn", "continued", "next"), List.copyOf(LiveSpot.events));
        }
    }

    @Test
    void readinessBoundaryYieldsBusyOwnerAndCancellationWinsBeforeGateReacquisition()
            throws Exception {
        var locations = new ZLinkInMemoryLocationRepository();
        var releaseOwner = new CompletableFuture<Void>();
        var ownerEntered = new CompletableFuture<Void>();
        var releaseGate = new CompletableFuture<Void>();
        var gateEntered = new CompletableFuture<Void>();
        try (ZLinkFrameworkRuntime host =
                ZLinkFrameworkRuntimeTestAccess.start(options(locations, true))) {
            try {
                host.spotManager()
                        .getOrCreate(SPOT_ID, STABLE_TYPE)
                        .submit()
                        .toCompletableFuture()
                        .get();
                var context = (DefaultSpotContext) LiveSpot.last.get().context();
                var owner = context.relocationStateLane;
                var signal = new CompletableFuture<Void>();
                var claims = new java.util.concurrent.atomic.AtomicInteger();
                var readiness =
                        context.awaitRelocationReadySignal(
                                () -> {
                                    claims.incrementAndGet();
                                    return CompletableFuture.completedFuture(Optional.empty());
                                },
                                signal);
                owner.runAsync(() -> null).toCompletableFuture().get(3, TimeUnit.SECONDS);
                owner.runAsync(
                        () -> {
                            ownerEntered.complete(null);
                            releaseOwner.join();
                            return null;
                        });
                ownerEntered.get(3, TimeUnit.SECONDS);
                var attempted = new CompletableFuture<Void>();
                var first =
                        context.enqueueDispatch(
                                () -> {
                                    var completion = context.reachRelocationReadyBoundary();
                                    attempted.complete(null);
                                    return completion;
                                });
                attempted.get(3, TimeUnit.SECONDS);
                var second =
                        context.enqueueDispatch(
                                () -> {
                                    gateEntered.complete(null);
                                    return releaseGate;
                                });
                gateEntered.get(3, TimeUnit.SECONDS);
                signal.complete(null);
                releaseOwner.complete(null);
                assertTrue(readiness.toCompletableFuture().get(3, TimeUnit.SECONDS).isEmpty());
                assertEquals(0, claims.get());
                releaseGate.complete(null);
                CompletableFuture.allOf(first.toCompletableFuture(), second.toCompletableFuture())
                        .get(3, TimeUnit.SECONDS);
                assertEquals(0, claims.get());
            } finally {
                releaseOwner.complete(null);
                releaseGate.complete(null);
            }
        }
    }

    @Test
    void completionAfterWaiterDetachesStillPreventsReadinessClaim() throws Exception {
        var locations = new ZLinkInMemoryLocationRepository();
        var boundaryReading = new CompletableFuture<Void>();
        var releaseRead = new CompletableFuture<Void>();
        var reads = new java.util.concurrent.atomic.AtomicInteger();
        var cancellationSignal =
                new CompletableFuture<Void>() {
                    @Override
                    public boolean isDone() {
                        if (reads.incrementAndGet() == 2) {
                            boundaryReading.complete(null);
                            releaseRead.join();
                        }
                        return super.isDone();
                    }
                };
        var claims = new java.util.concurrent.atomic.AtomicInteger();
        try (ZLinkFrameworkRuntime host =
                ZLinkFrameworkRuntimeTestAccess.start(options(locations, true))) {
            try {
                host.spotManager()
                        .getOrCreate(SPOT_ID, STABLE_TYPE)
                        .submit()
                        .toCompletableFuture()
                        .get();
                var runtime =
                        systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(
                                host);
                var context = (DefaultSpotContext) LiveSpot.last.get().context();
                var barrier = context.relocationBarrier(runtime.actorSessions());
                var sealing =
                        barrier.sealForRelocation(
                                ignored -> {
                                    claims.incrementAndGet();
                                    return true;
                                },
                                () -> false,
                                cancellationSignal);
                var turn =
                        context.enqueueDispatch(
                                () -> {
                                    context.relocationReady().defer();
                                    return CompletableFuture.completedFuture(null);
                                });
                boundaryReading.get(3, TimeUnit.SECONDS);
                cancellationSignal.complete(null);
                var owner = context.relocationStateLane;
                owner.runAsync(() -> null).toCompletableFuture().get(3, TimeUnit.SECONDS);
                releaseRead.complete(null);
                assertTrue(sealing.toCompletableFuture().get(3, TimeUnit.SECONDS).isEmpty());
                turn.toCompletableFuture().get(3, TimeUnit.SECONDS);
                assertEquals(0, claims.get());
            } finally {
                releaseRead.complete(null);
            }
        }
    }

    @Test
    void applicationSignaledReadinessObservesCancellationNotificationWithoutPolling()
            throws Exception {
        var locations = new ZLinkInMemoryLocationRepository();
        try (ZLinkFrameworkRuntime host =
                ZLinkFrameworkRuntimeTestAccess.start(options(locations, true))) {
            host.spotManager()
                    .getOrCreate(SPOT_ID, STABLE_TYPE)
                    .submit()
                    .toCompletableFuture()
                    .get();
            var runtime =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(
                            host);
            var context = (DefaultSpotContext) LiveSpot.last.get().context();
            var barrier = context.relocationBarrier(runtime.actorSessions());
            var completed = new CompletableFuture<Void>();
            var first = barrier.sealForRelocation(ignored -> true, () -> false, completed);
            assertFalse(first.toCompletableFuture().isDone());
            completed.complete(null);
            assertTrue(first.toCompletableFuture().get(3, TimeUnit.SECONDS).isEmpty());
            var secondSignal = new CompletableFuture<Void>();
            var second = barrier.sealForRelocation(ignored -> true, () -> false, secondSignal);
            assertFalse(second.toCompletableFuture().isDone());
            secondSignal.completeExceptionally(
                    new java.util.concurrent.TimeoutException("deadline"));
            assertTrue(second.toCompletableFuture().get(3, TimeUnit.SECONDS).isEmpty());
        }
    }

    @Test
    void applicationSignaledPrecommitAbortContinuesBeforeHeldJob() throws Exception {
        ZLinkInMemoryLocationRepository locations = new ZLinkInMemoryLocationRepository();
        LiveSpot.events.clear();
        try (ZLinkFrameworkRuntime host =
                ZLinkFrameworkRuntimeTestAccess.start(options(locations, true))) {
            host.spotManager()
                    .getOrCreate(SPOT_ID, STABLE_TYPE)
                    .submit()
                    .toCompletableFuture()
                    .get();
            ZLinkSpotRuntime runtime =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(
                            host);
            DefaultSpotContext context = (DefaultSpotContext) LiveSpot.last.get().context();
            ZLinkUserSpotRelocationBarrier barrier =
                    context.relocationBarrier(runtime.actorSessions());
            CompletionStage<Optional<ZLinkUserSpotRelocationBarrier.Seal>> sealing =
                    barrier.sealForRelocation(
                            ignored -> true, () -> false, new CompletableFuture<>());
            CompletableFuture<Void> releaseTurn = new CompletableFuture<>();
            CompletionStage<Void> first =
                    context.enqueueDispatch(
                            () -> {
                                LiveSpot.events.add("turn");
                                context.relocationReady().defer();
                                return releaseTurn;
                            });
            CompletionStage<Void> held =
                    context.enqueueAcceptedDispatch(
                            opaqueJournal(new byte[] {1}),
                            () -> {
                                LiveSpot.events.add("held");
                                return CompletableFuture.completedFuture(null);
                            },
                            () -> {});
            releaseTurn.complete(null);
            ZLinkUserSpotRelocationBarrier.Seal seal =
                    sealing.toCompletableFuture().get().orElseThrow();
            var eventsAtSeal = List.copyOf(LiveSpot.events);

            assertTrue(barrier.abort(seal).toCompletableFuture().get());
            CompletableFuture.allOf(first.toCompletableFuture(), held.toCompletableFuture()).get();

            assertEquals(List.of("turn"), eventsAtSeal);
            assertEquals(List.of("turn", "continued", "held"), List.copyOf(LiveSpot.events));
        }
    }

    @Test
    void anyTurnBoundaryRejectsApplicationDefer() throws Exception {
        ZLinkInMemoryLocationRepository locations = new ZLinkInMemoryLocationRepository();
        try (ZLinkFrameworkRuntime host =
                ZLinkFrameworkRuntimeTestAccess.start(options(locations))) {
            host.spotManager()
                    .getOrCreate(SPOT_ID, STABLE_TYPE)
                    .submit()
                    .toCompletableFuture()
                    .get();
            DefaultSpotContext context = (DefaultSpotContext) LiveSpot.last.get().context();
            CompletionStage<Void> turn =
                    context.enqueueDispatch(
                            () -> {
                                var failure =
                                        assertThrows(
                                                ZLinkFrameworkException.class,
                                                () -> context.relocationReady().defer());
                                assertEquals(
                                        ZLinkFrameworkErrorKind.INVALID_OPERATION, failure.kind());
                                return CompletableFuture.completedFuture(null);
                            });
            turn.toCompletableFuture().get();
        }
    }

    @Test
    void confirmedTargetCommitReportsCleanupFailuresOnceWithoutChangingSettlement()
            throws Exception {
        exercisePreparedSource(true, null);
    }

    @Test
    void capturesLiveSpotAndPreparesVerifiedImmutableRootBeforeSourceCommit() throws Exception {
        exercisePreparedSource(false, null);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void precommitAbortReleasesCapturedReplyFence(boolean relayFromAbortedTarget) throws Exception {
        exercisePreparedSource(
                false, relayFromAbortedTarget ? AbortReplyCheck.OLD_RELAY : AbortReplyCheck.REBIND);
    }

    @Test
    void precommitAbortClearsReplyFenceWhenBindCompletesAfterRestore() throws Exception {
        exercisePreparedSource(false, AbortReplyCheck.BIND_PENDING);
    }

    private static byte[] readSealedParticipantPayload(
            systems.zlink.framework.locationprovider.ZLinkLocationStore store, String authorityKey)
            throws Exception {
        var authorityRecord =
                assertInstanceOf(
                        systems.zlink.framework.locationprovider.ZLinkStoreReadFound.class,
                        store.read(
                                        systems.zlink.framework.runtime.internal.locations
                                                .ZLinkProviderAuthorityRepositoryTestAccess
                                                .authorityKey(authorityKey),
                                        () -> false)
                                .toCompletableFuture()
                                .get());
        String relocationId =
                new com.fasterxml.jackson.databind.ObjectMapper()
                        .readTree(authorityRecord.value().bytes())
                        .path("aggregate")
                        .path("relocation")
                        .path("relocationId")
                        .asText();
        var participantKey =
                new systems.zlink.framework.locationprovider.ZLinkStoreKey(
                        "zlink:v11:aggregate-inventory:"
                                + relocationId
                                + ":1:participant:0:authorityPayload");
        return assertInstanceOf(
                        systems.zlink.framework.locationprovider.ZLinkStoreReadFound.class,
                        store.read(participantKey, () -> false).toCompletableFuture().get())
                .value()
                .bytes();
    }

    private enum AbortReplyCheck {
        REBIND,
        OLD_RELAY,
        BIND_PENDING
    }

    private void exercisePreparedSource(
            boolean failingPostCommitCleanup, AbortReplyCheck abortReplyCheck) throws Exception {
        SnapshotAdapter.captured.set(null);
        ZLinkInMemoryLocationRepository locations = new ZLinkInMemoryLocationRepository();
        ZLinkLocationRepository repository = new ZLinkProviderLocationRepository(locations);
        DefaultZLinkFrameworkOptions options = options(locations);
        var registration = options.registration();
        var nodeRegistration = registration.meshNodes().getFirst();
        try (ZLinkFrameworkRuntime host = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            ZLinkSpotRuntime runtime =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(
                            host);
            ZLinkMeshNodeDescriptor source =
                    repository
                            .listMeshNodes(MESH, ZLinkPageRequest.firstPage())
                            .toCompletableFuture()
                            .get()
                            .items()
                            .stream()
                            .filter(value -> value.rid().equals(nodeRegistration.routingId()))
                            .findFirst()
                            .orElseThrow();
            long sourceGeneration = source.lifecycleGeneration();
            ZLinkLocationOwnerToken targetOwner =
                    assertInstanceOf(
                                    ZLinkOwnerLeaseClaimed.class,
                                    repository
                                            .claimOwnerLease("target-owner", Duration.ofSeconds(30))
                                            .toCompletableFuture()
                                            .get())
                            .token();
            var created =
                    host.spotManager()
                            .getOrCreate(SPOT_ID, STABLE_TYPE)
                            .submit()
                            .toCompletableFuture()
                            .get();
            assertNotNull(created.spot());
            assertSame(LiveSpot.last.get(), runtime.spotFor(SPOT_ID));
            String authorityKey =
                    systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec.spot(SPOT_ID);
            byte[] sourceAuthorityPayload =
                    assertInstanceOf(
                                    ZLinkAuthoritySnapshot.class,
                                    repository
                                            .read(authorityKey, NEVER)
                                            .toCompletableFuture()
                                            .get())
                            .payload();
            repository
                    .updateMeshNode(
                            descriptor(TARGET_RID, 9, targetOwner, "inproc://retire-target"),
                            ZLinkLocationWriteIntent.NEW_CLAIM)
                    .toCompletableFuture()
                    .get();

            ZLinkAggregateRelocationCoordinator coordinator =
                    new ZLinkAggregateRelocationCoordinator(repository, ignored -> true);
            ZLinkUserSpotRetireSourceBuilder builder =
                    new ZLinkUserSpotRetireSourceBuilder(
                            MESH,
                            nodeRegistration.routingId(),
                            sourceGeneration,
                            repository,
                            systems.zlink.framework.testing.ZLinkDescriptorLeaseTestFixture
                                    .resolver(repository),
                            coordinator,
                            runtime.spotLifecycle(),
                            runtime.actorSessions(),
                            new ZLinkRelocationAdapterRegistry(
                                    registration, ZLinkHandlerActivator.reflection()),
                            nodeRegistration.relocatableSpotFactories(),
                            nodeRegistration.relocatableActorFactories(),
                            runtime);

            SnapshotAdapter.captureCheck.set(
                    () ->
                            systems.zlink.framework.runtime.internal.locations
                                    .ZLinkProviderAuthorityRepositoryTestAccess
                                    .assertRelocationPhase(
                                            locations,
                                            systems.zlink.framework.runtime.locations
                                                    .ZLinkAuthorityKeyCodec.spot(SPOT_ID),
                                            "preparing"));
            ZLinkUserSpotRetireSourceBuilder.PreparedSource prepared =
                    builder.prepare(
                                    SPOT_ID,
                                    rollingToVersionOne(),
                                    NEVER,
                                    new CompletableFuture<>())
                            .toCompletableFuture()
                            .get();
            assertArrayEquals(
                    sourceAuthorityPayload,
                    readSealedParticipantPayload(locations, authorityKey),
                    "the sealed participant bytes retain the source authority location");

            if (abortReplyCheck != null) {
                exerciseReplyFenceAbort(runtime, prepared, abortReplyCheck);
                return;
            }
            if (failingPostCommitCleanup) {
                var reports = new AtomicInteger();
                var cleanupAttempts = new AtomicInteger();
                var completed = new AtomicInteger();
                var aborts = new AtomicInteger();
                var diagnosticFailure = new AtomicReference<Throwable>();
                var settlement =
                        new CompletableFuture<ZLinkRelocationTransitionClient.Settlement>();
                var logger = Logger.getLogger(ZLinkRelocationHandOff.class.getName());
                var diagnostics =
                        new Handler() {
                            @Override
                            public void publish(LogRecord record) {
                                if (record.getMessage()
                                        .startsWith("Relocation source cleanup failed:")) {
                                    reports.incrementAndGet();
                                    diagnosticFailure.set(record.getThrown());
                                }
                            }

                            @Override
                            public void flush() {}

                            @Override
                            public void close() {}
                        };
                ZLinkRelocationTransitionClient client =
                        (ZLinkRelocationTransitionClient)
                                Proxy.newProxyInstance(
                                        ZLinkRelocationTransitionClient.class.getClassLoader(),
                                        new Class<?>[] {ZLinkRelocationTransitionClient.class},
                                        (proxy, method, arguments) -> {
                                            if (method.isDefault())
                                                return java.lang.reflect.InvocationHandler
                                                        .invokeDefault(proxy, method, arguments);
                                            if (method.getName().equals("settle"))
                                                return settlement;
                                            if (method.getName().equals("settleAuthority"))
                                                return settlement.thenApply(
                                                        outcome ->
                                                                new ZLinkRelocationTransitionClient
                                                                        .AuthoritySettlement(
                                                                        outcome, null));
                                            if (method.getName().equals("publish"))
                                                settlement.complete(
                                                        ZLinkRelocationTransitionClient.Settlement
                                                                .TARGET_COMMITTED);
                                            if (method.getName().equals("abort"))
                                                aborts.incrementAndGet();
                                            return CompletableFuture.completedFuture(null);
                                        });
                logger.addHandler(diagnostics);
                try {
                    var request =
                            new ZLinkUserSpotRetireScheduler.RemoteRequest(
                                    prepared,
                                    client,
                                    Duration.ofSeconds(1),
                                    Instant.now().plusSeconds(5),
                                    () -> {
                                        cleanupAttempts.incrementAndGet();
                                        return ZLinkHandlerStages.completeAll(
                                                List.of(
                                                        () ->
                                                                CompletableFuture.failedFuture(
                                                                        new IllegalStateException(
                                                                                "first committed"
                                                                                        + " cleanup"
                                                                                        + " failure")),
                                                        () ->
                                                                CompletableFuture.failedFuture(
                                                                        new IllegalStateException(
                                                                                "second committed"
                                                                                        + " cleanup"
                                                                                        + " failure")),
                                                        () ->
                                                                prepared.cleanupLocal(
                                                                                Instant.now()
                                                                                        .plusSeconds(
                                                                                                5))
                                                                        .thenRun(
                                                                                completed
                                                                                        ::incrementAndGet)));
                                    });
                    assertDoesNotThrow(
                            () ->
                                    new ZLinkUserSpotRetireScheduler()
                                            .executeRemote(request, NEVER)
                                            .toCompletableFuture()
                                            .join());
                    ZLinkTelemetryTestFence.awaitIdle();
                    assertEquals(1, reports.get());
                    assertEquals(1, cleanupAttempts.get());
                    assertEquals(1, completed.get());
                    assertNull(
                            runtime.spotFor(SPOT_ID),
                            "source Spot registry must retire after earlier cleanup failures");
                    assertEquals(
                            0,
                            aborts.get(),
                            "confirmed target commit must not abort after source cleanup failure");
                    assertEquals(
                            "first committed cleanup failure",
                            diagnosticFailure.get().getMessage());
                    assertEquals(1, diagnosticFailure.get().getSuppressed().length);
                    assertThrows(
                            CompletionException.class,
                            () -> prepared.discardInitialAfterCommit().toCompletableFuture().join(),
                            "discardInitialAfterCommit must already have run after cleanup"
                                    + " failure");
                } finally {
                    logger.removeHandler(diagnostics);
                }
                return;
            }
            assertSame(LiveSpot.last.get(), SnapshotAdapter.captured.get());
            assertSame(LiveSpot.last.get(), runtime.spotFor(SPOT_ID));
            var envelope =
                    ZLinkCanonicalUserSpotRelocationEnvelope.decode(
                            ZLinkRelocationStreamFixture.decode(
                                    prepared.stageRequest().relocationPayload()),
                            TARGET_RID,
                            (kind, stableType) -> LiveSpot.class,
                            prepared.stageRequest());
            assertEquals(SPOT_ID, envelope.spotId());
            assertArrayEquals(new byte[] {7, 4, 1}, envelope.spotState());
            assertTrue(envelope.restoreSpotSnapshot());
            assertTrue(envelope.actors().isEmpty());

            assertSame(
                    LiveSpot.last.get(),
                    runtime.spotFor(SPOT_ID),
                    "source capture must not publish target-local authority");

            prepared.abortPrecommit().toCompletableFuture().get();
            systems.zlink.framework.runtime.internal.locations
                    .ZLinkProviderAuthorityRepositoryTestAccess.assertRelocationPhase(
                    locations,
                    systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec.spot(SPOT_ID),
                    "");
            assertSame(LiveSpot.last.get(), runtime.spotFor(SPOT_ID));

            assertEquals(
                    ZLinkLocationWriteStatus.STORED,
                    repository
                            .removeMeshNode(
                                    new ZLinkMeshNodeDescriptorKey(MESH, TARGET_RID), targetOwner)
                            .toCompletableFuture()
                            .get());
            SnapshotAdapter.captured.set(null);
            assertThrows(
                    CompletionException.class,
                    () ->
                            builder.prepare(
                                            SPOT_ID,
                                            rollingToVersionOne(),
                                            NEVER,
                                            new CompletableFuture<>())
                                    .toCompletableFuture()
                                    .join());
            assertNull(
                    SnapshotAdapter.captured.get(),
                    "target admission must finish before sealing and Capture");
            assertSame(LiveSpot.last.get(), runtime.spotFor(SPOT_ID));
        }
    }

    private static void exerciseReplyFenceAbort(
            ZLinkSpotRuntime runtime,
            ZLinkUserSpotRetireSourceBuilder.PreparedSource prepared,
            AbortReplyCheck check)
            throws Exception {
        WireRecord accepted =
                ZLinkAcceptedJournalTestRecords.spot(
                        "source-spot", SPOT_ID, 41, "room.query", Map.of(), new byte[] {1});
        AtomicInteger replies = new AtomicInteger();
        var received =
                new ZLinkBackendReceived(
                        ZLinkBackendRequestResult.OK,
                        Optional.of(RoutingId.from("journal-node")),
                        Optional.of(SPOT_ID),
                        Optional.of(41L),
                        MetadataFrame.getDefaultInstance(),
                        accepted,
                        List.of(),
                        parts -> replies.incrementAndGet(),
                        () -> {});
        runtime.registerRelocationReply(accepted, received, SPOT_ID, 1).releaseForRelocation();
        var context = (DefaultSpotContext) LiveSpot.last.get().context();
        var queued =
                context.enqueueAcceptedDispatch(
                        accepted, () -> CompletableFuture.completedFuture(null), () -> {});
        var relayFailure = new IllegalStateException("target relay failed before commit");
        var client =
                (ZLinkRelocationTransitionClient)
                        Proxy.newProxyInstance(
                                ZLinkRelocationTransitionClient.class.getClassLoader(),
                                new Class<?>[] {ZLinkRelocationTransitionClient.class},
                                (proxy, method, arguments) -> {
                                    assertEquals("relay", method.getName());
                                    return CompletableFuture.failedFuture(relayFailure);
                                });
        CompletableFuture<Void> lateBind = null;
        if (check == AbortReplyCheck.BIND_PENDING) {
            var routesLane = runtime.relocationReplyRoutes.stateLane;
            var started = new CompletableFuture<Void>();
            var release = new CompletableFuture<Void>();
            assertTrue(
                    routesLane.tryPost(
                            () -> {
                                started.complete(null);
                                return release;
                            }));
            try {
                started.get(5, TimeUnit.SECONDS);
                lateBind =
                        prepared.relayCapturedIngress(client, Duration.ofSeconds(1))
                                .toCompletableFuture();
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (ZLinkStateLaneTestAccess.queuedTurnCount(routesLane) == 0
                        && !lateBind.isDone()
                        && System.nanoTime() < deadline) {
                    Thread.sleep(1);
                }
                assertEquals(
                        1,
                        ZLinkStateLaneTestAccess.queuedTurnCount(routesLane),
                        "reply bind must be queued before abort");
                prepared.abortPrecommit().toCompletableFuture().get(5, TimeUnit.SECONDS);
                assertFalse(lateBind.isDone(), "reply bind must still be pending after restore");
            } finally {
                release.complete(null);
            }
            // Observe completion before checking whether the late bind left a target on the route.
            lateBind.handle((ignored, failure) -> null).get(5, TimeUnit.SECONDS);
        } else {
            var failure =
                    assertThrows(
                            CompletionException.class,
                            () ->
                                    prepared.relayCapturedIngress(client, Duration.ofSeconds(1))
                                            .toCompletableFuture()
                                            .join());
            assertSame(relayFailure, failure.getCause());
            prepared.abortPrecommit().toCompletableFuture().get();
        }
        long attempt = prepared.stageRequest().fence().aggregateGeneration();
        queued.toCompletableFuture().get();

        if (check != AbortReplyCheck.REBIND) {
            var relay =
                    new ZLinkSpotRelocationReplyRoutes.Relay(
                            new ZLinkSpotRelocationReplyRoutes.OperationId(1, 2),
                            41,
                            SPOT_ID,
                            1,
                            "journal-owner",
                            1,
                            RoutingId.from("journal-node"),
                            1,
                            prepared.stageRequest().targetNodeGeneration(),
                            attempt,
                            0,
                            List.of(new byte[] {1}));
            assertEquals(
                    ZLinkSpotRelocationReplyRoutes.Ack.NOT_ACKNOWLEDGED,
                    runtime.relayRelocationReply(relay, TARGET_RID).toCompletableFuture().get());
            assertEquals(0, replies.get());
        }
        if (check == AbortReplyCheck.BIND_PENDING) {
            var completedRelay = lateBind;
            var failure = assertThrows(CompletionException.class, completedRelay::join);
            assertEquals(
                    "source relocation relay boundary is terminal",
                    failure.getCause().getMessage());
        }
        if (check != AbortReplyCheck.OLD_RELAY) {
            runtime.bindRelocationRepliesAsync(
                            Map.of("spot", List.of(new ZLinkQueuedWireRecord(1, accepted))),
                            RoutingId.from("replacement-target"),
                            9,
                            attempt + 1)
                    .toCompletableFuture()
                    .join();
        }
    }

    @Test
    void abortPrecommitRestoresQueueOrderAndResumesLanesLast() throws Exception {
        ZLinkInMemoryLocationRepository locations = new ZLinkInMemoryLocationRepository();
        ZLinkLocationRepository repository = new ZLinkProviderLocationRepository(locations);
        DefaultZLinkFrameworkOptions options = options(locations);
        var registration = options.registration();
        var nodeRegistration = registration.meshNodes().getFirst();
        try (ZLinkFrameworkRuntime host = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            ZLinkSpotRuntime runtime =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(
                            host);
            ZLinkMeshNodeDescriptor source =
                    repository
                            .listMeshNodes(MESH, ZLinkPageRequest.firstPage())
                            .toCompletableFuture()
                            .get()
                            .items()
                            .stream()
                            .filter(value -> value.rid().equals(nodeRegistration.routingId()))
                            .findFirst()
                            .orElseThrow();
            ZLinkLocationOwnerToken targetOwner =
                    assertInstanceOf(
                                    ZLinkOwnerLeaseClaimed.class,
                                    repository
                                            .claimOwnerLease("target-owner", Duration.ofSeconds(30))
                                            .toCompletableFuture()
                                            .get())
                            .token();
            host.spotManager()
                    .getOrCreate(SPOT_ID, STABLE_TYPE)
                    .submit()
                    .toCompletableFuture()
                    .get();
            repository
                    .updateMeshNode(
                            descriptor(TARGET_RID, 9, targetOwner, "inproc://retire-target"),
                            ZLinkLocationWriteIntent.NEW_CLAIM)
                    .toCompletableFuture()
                    .get();

            List<String> events = new CopyOnWriteArrayList<>();
            ZLinkAggregateRelocationCoordinator coordinator =
                    new ZLinkAggregateRelocationCoordinator(repository, ignored -> true);
            ZLinkUserSpotRetireSourceBuilder builder =
                    new ZLinkUserSpotRetireSourceBuilder(
                            MESH,
                            nodeRegistration.routingId(),
                            source.lifecycleGeneration(),
                            repository,
                            systems.zlink.framework.testing.ZLinkDescriptorLeaseTestFixture
                                    .resolver(repository),
                            coordinator,
                            runtime.spotLifecycle(),
                            runtime.actorSessions(),
                            new ZLinkRelocationAdapterRegistry(
                                    registration, ZLinkHandlerActivator.reflection()),
                            nodeRegistration.relocatableSpotFactories(),
                            nodeRegistration.relocatableActorFactories());

            ZLinkUserSpotRetireSourceBuilder.PreparedSource prepared =
                    builder.prepare(
                                    SPOT_ID,
                                    rollingToVersionOne(),
                                    NEVER,
                                    new CompletableFuture<>())
                            .toCompletableFuture()
                            .get();
            DefaultSpotContext context = (DefaultSpotContext) LiveSpot.last.get().context();
            CompletionStage<Void> second =
                    context.enqueueAcceptedDispatch(
                            opaqueJournal(new byte[] {2}),
                            () -> {
                                events.add("resumed:second");
                                return CompletableFuture.completedFuture(null);
                            },
                            () -> {});
            CompletionStage<Void> third =
                    context.enqueueAcceptedDispatch(
                            opaqueJournal(new byte[] {3}),
                            () -> {
                                events.add("resumed:third");
                                return CompletableFuture.completedFuture(null);
                            },
                            () -> {});
            assertTrue(
                    events.stream().noneMatch(event -> event.startsWith("resumed:")),
                    "records admitted after the seal must stay held");

            prepared.abortPrecommit().toCompletableFuture().get();

            CompletionStage<Void> fourth =
                    context.enqueueAcceptedDispatch(
                            opaqueJournal(new byte[] {4}),
                            () -> {
                                events.add("resumed:fourth");
                                return CompletableFuture.completedFuture(null);
                            },
                            () -> {});
            CompletableFuture.allOf(
                            second.toCompletableFuture(),
                            third.toCompletableFuture(),
                            fourth.toCompletableFuture())
                    .get();

            List<String> observed = List.copyOf(events);
            int resumed = observed.indexOf("resumed:second");
            assertTrue(resumed >= 0, "the held lanes must resume: " + observed);
            assertTrue(
                    observed.stream().noneMatch(event -> event.startsWith("staged-root")),
                    "direct payload relocation must not stage a Store root: " + observed);
            assertEquals(
                    List.of("resumed:second", "resumed:third", "resumed:fourth"),
                    observed.subList(resumed, observed.size()),
                    "restored records keep the original queue order");
            assertSame(LiveSpot.last.get(), runtime.spotFor(SPOT_ID));
        }
    }

    @Test
    void sourceCanReleaseTheActiveSealAfterARejectedResumeStep() throws Exception {
        var locations = new ZLinkInMemoryLocationRepository();
        try (var host = ZLinkFrameworkRuntimeTestAccess.start(options(locations))) {
            host.spotManager()
                    .getOrCreate(SPOT_ID, STABLE_TYPE)
                    .submit()
                    .toCompletableFuture()
                    .get();
            var runtime = ZLinkFrameworkRuntimeTestAccess.spots(host);
            var context = (DefaultSpotContext) LiveSpot.last.get().context();
            var barrier = context.relocationBarrier(runtime.actorSessions());
            var seal =
                    barrier.sealForRelocation(
                                    ignored -> true, () -> false, new CompletableFuture<>())
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS)
                            .orElseThrow();
            var rejection = new IllegalStateException("resume declined");
            var failure =
                    assertThrows(
                            CompletionException.class,
                            () ->
                                    barrier.abortAsync(
                                                    seal,
                                                    () -> {
                                                        throw rejection;
                                                    })
                                            .toCompletableFuture()
                                            .join());
            var resumed = barrier.abortAsync(seal).toCompletableFuture().get(5, TimeUnit.SECONDS);
            if (!resumed)
                host.shutdown(Duration.ofSeconds(2)).toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertSame(rejection, failure.getCause());
            assertTrue(resumed);
        }
    }

    @Test
    void nextPreparationClearsTheRecordOfAResumedSource() throws Exception {
        ZLinkInMemoryLocationRepository locations = new ZLinkInMemoryLocationRepository();
        ZLinkLocationRepository repository = new ZLinkProviderLocationRepository(locations);
        DefaultZLinkFrameworkOptions options = options(locations, true);
        var registration = options.registration();
        var nodeRegistration = registration.meshNodes().getFirst();
        try (ZLinkFrameworkRuntime host = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            ZLinkSpotRuntime runtime =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(
                            host);
            ZLinkMeshNodeDescriptor source =
                    repository
                            .listMeshNodes(MESH, ZLinkPageRequest.firstPage())
                            .toCompletableFuture()
                            .get()
                            .items()
                            .stream()
                            .filter(value -> value.rid().equals(nodeRegistration.routingId()))
                            .findFirst()
                            .orElseThrow();
            ZLinkLocationOwnerToken targetOwner =
                    assertInstanceOf(
                                    ZLinkOwnerLeaseClaimed.class,
                                    repository
                                            .claimOwnerLease("target-owner", Duration.ofSeconds(30))
                                            .toCompletableFuture()
                                            .get())
                            .token();
            host.spotManager()
                    .getOrCreate(SPOT_ID, STABLE_TYPE)
                    .submit()
                    .toCompletableFuture()
                    .get();
            repository
                    .updateMeshNode(
                            descriptor(TARGET_RID, 9, targetOwner, "inproc://retire-target"),
                            ZLinkLocationWriteIntent.NEW_CLAIM)
                    .toCompletableFuture()
                    .get();

            ZLinkAggregateRelocationCoordinator coordinator =
                    new ZLinkAggregateRelocationCoordinator(repository, ignored -> true);
            ZLinkUserSpotRetireSourceBuilder builder =
                    new ZLinkUserSpotRetireSourceBuilder(
                            MESH,
                            nodeRegistration.routingId(),
                            source.lifecycleGeneration(),
                            repository,
                            systems.zlink.framework.testing.ZLinkDescriptorLeaseTestFixture
                                    .resolver(repository),
                            coordinator,
                            runtime.spotLifecycle(),
                            runtime.actorSessions(),
                            new ZLinkRelocationAdapterRegistry(
                                    registration, ZLinkHandlerActivator.reflection()),
                            nodeRegistration.relocatableSpotFactories(),
                            nodeRegistration.relocatableActorFactories());

            var spot = LiveSpot.last.get();
            var context = (DefaultSpotContext) spot.context();
            var captureFailure = new IllegalStateException("capture rejected");
            var callbackFailure = new IllegalStateException("relocation completion rejected");
            SnapshotAdapter.captureCheck.set(
                    () -> {
                        throw captureFailure;
                    });
            spot.readyCompletionFailure.set(callbackFailure);

            var first =
                    builder.prepare(
                                    SPOT_ID,
                                    rollingToVersionOne(),
                                    NEVER,
                                    new CompletableFuture<>())
                            .toCompletableFuture();
            context.enqueueDispatch(
                            () -> {
                                context.relocationReady().defer();
                                return CompletableFuture.completedFuture(null);
                            })
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            var failure =
                    assertThrows(
                            java.util.concurrent.ExecutionException.class,
                            () -> first.get(5, TimeUnit.SECONDS));
            assertSame(captureFailure, failure.getCause());
            assertEquals(List.of(callbackFailure), List.of(captureFailure.getSuppressed()));
            assertEquals(1, builder.unresolvedPreparationCount());

            String key =
                    systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec.spot(SPOT_ID);
            var recorded =
                    assertInstanceOf(
                            systems.zlink.framework.runtime.internal.locations
                                    .ZLinkAuthoritySnapshot.class,
                            repository.read(key, NEVER).toCompletableFuture().join());
            org.junit.jupiter.api.Assertions.assertNotNull(recorded.relocation());

            builder.prepare(SPOT_ID, rollingToVersionOne(), () -> true, new CompletableFuture<>())
                    .handle((ignored, stopped) -> null)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            assertEquals(0, builder.unresolvedPreparationCount());
            var recovered =
                    assertInstanceOf(
                            systems.zlink.framework.runtime.internal.locations
                                    .ZLinkAuthoritySnapshot.class,
                            repository.read(key, NEVER).toCompletableFuture().join());
            org.junit.jupiter.api.Assertions.assertNull(recovered.relocation());
        }
    }

    @Test
    void hostRelocationPlanPreflightsAndRecoversUnresolvedPreparation() throws Exception {
        ZLinkInMemoryLocationRepository locations = new ZLinkInMemoryLocationRepository();
        ZLinkLocationRepository repository = new ZLinkProviderLocationRepository(locations);
        DefaultZLinkFrameworkOptions options = options(locations, true);
        var registration = options.registration();
        var nodeRegistration = registration.meshNodes().getFirst();
        try (ZLinkFrameworkRuntime host = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            ZLinkSpotRuntime runtime =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(
                            host);
            ZLinkMeshNodeDescriptor source =
                    repository
                            .listMeshNodes(MESH, ZLinkPageRequest.firstPage())
                            .toCompletableFuture()
                            .get(30, TimeUnit.SECONDS)
                            .items()
                            .stream()
                            .filter(value -> value.rid().equals(nodeRegistration.routingId()))
                            .findFirst()
                            .orElseThrow();
            ZLinkLocationOwnerToken targetOwner =
                    assertInstanceOf(
                                    ZLinkOwnerLeaseClaimed.class,
                                    repository
                                            .claimOwnerLease("target-owner", Duration.ofSeconds(30))
                                            .toCompletableFuture()
                                            .get(30, TimeUnit.SECONDS))
                            .token();
            host.spotManager()
                    .getOrCreate(SPOT_ID, STABLE_TYPE)
                    .submit()
                    .toCompletableFuture()
                    .get(30, TimeUnit.SECONDS);
            repository
                    .updateMeshNode(
                            descriptor(TARGET_RID, 9, targetOwner, "inproc://retire-target"),
                            ZLinkLocationWriteIntent.NEW_CLAIM)
                    .toCompletableFuture()
                    .get(30, TimeUnit.SECONDS);

            ZLinkUserSpotRetireSourceBuilder builder =
                    new ZLinkUserSpotRetireSourceBuilder(
                            MESH,
                            nodeRegistration.routingId(),
                            source.lifecycleGeneration(),
                            repository,
                            systems.zlink.framework.testing.ZLinkDescriptorLeaseTestFixture
                                    .resolver(repository),
                            new ZLinkAggregateRelocationCoordinator(repository, ignored -> true),
                            runtime.spotLifecycle(),
                            runtime.actorSessions(),
                            new ZLinkRelocationAdapterRegistry(
                                    registration, ZLinkHandlerActivator.reflection()),
                            nodeRegistration.relocatableSpotFactories(),
                            nodeRegistration.relocatableActorFactories());

            var spot = LiveSpot.last.get();
            var context = (DefaultSpotContext) spot.context();
            var captureFailure = new IllegalStateException("capture rejected");
            var callbackFailure = new IllegalStateException("relocation completion rejected");
            SnapshotAdapter.captureCheck.set(
                    () -> {
                        throw captureFailure;
                    });
            spot.readyCompletionFailure.set(callbackFailure);

            var first =
                    builder.prepare(
                                    SPOT_ID,
                                    rollingToVersionOne(),
                                    NEVER,
                                    new CompletableFuture<>())
                            .toCompletableFuture();
            context.enqueueDispatch(
                            () -> {
                                context.relocationReady().defer();
                                return CompletableFuture.completedFuture(null);
                            })
                    .toCompletableFuture()
                    .get(30, TimeUnit.SECONDS);
            var failure =
                    assertThrows(
                            java.util.concurrent.ExecutionException.class,
                            () -> first.get(30, TimeUnit.SECONDS));
            assertSame(captureFailure, failure.getCause());
            assertEquals(1, builder.unresolvedPreparationCount());
            String key =
                    systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec.spot(SPOT_ID);
            var recorded =
                    assertInstanceOf(
                            systems.zlink.framework.runtime.internal.locations
                                    .ZLinkAuthoritySnapshot.class,
                            repository.read(key, NEVER).toCompletableFuture().join());
            assertNotNull(recorded.relocation());
            var firstRelocationId = recorded.relocation().relocationId();

            var unit =
                    relocationUnit(runtime, nodeRegistration.relocatableSpotFactories(), SPOT_ID);
            var prepared = new AtomicReference<ZLinkUserSpotRetireSourceBuilder.PreparedSource>();
            var plan =
                    new ZLinkUserSpotRetireRuntime.RelocationPlan<>(
                            List.of(), List.of(), List.of(SPOT_ID));
            builder.preflight(unit, rollingToVersionOne(), NEVER)
                    .thenCompose(
                            passed ->
                                    ZLinkUserSpotRetireRuntime.executePlan(
                                            plan,
                                            () -> false,
                                            spotId -> {
                                                var next =
                                                        builder.prepare(
                                                                        unit,
                                                                        rollingToVersionOne(),
                                                                        NEVER,
                                                                        new CompletableFuture<>())
                                                                .toCompletableFuture();
                                                context.enqueueDispatch(
                                                        () -> {
                                                            context.relocationReady().defer();
                                                            return CompletableFuture
                                                                    .completedFuture(null);
                                                        });
                                                return next.thenApply(
                                                        value -> {
                                                            prepared.set(value.orElseThrow());
                                                            return true;
                                                        });
                                            },
                                            ignored -> CompletableFuture.completedFuture(true),
                                            () -> CompletableFuture.completedFuture(null)))
                    .toCompletableFuture()
                    .get(30, TimeUnit.SECONDS);
            assertNotNull(prepared.get());
            try {
                assertEquals(0, builder.unresolvedPreparationCount());
                var retried =
                        assertInstanceOf(
                                systems.zlink.framework.runtime.internal.locations
                                        .ZLinkAuthoritySnapshot.class,
                                repository.read(key, NEVER).toCompletableFuture().join());
                assertNotNull(retried.relocation());
                assertNotEquals(firstRelocationId, retried.relocation().relocationId());
            } finally {
                prepared.get().resumePreserved().toCompletableFuture().get(30, TimeUnit.SECONDS);
            }
            var afterResume =
                    assertInstanceOf(
                            systems.zlink.framework.runtime.internal.locations
                                    .ZLinkAuthoritySnapshot.class,
                            repository.read(key, NEVER).toCompletableFuture().join());
            assertNull(afterResume.relocation());
        }
    }

    @Test
    void concurrentSpotPreparationsRecoverEachEntryOnceIncludingLateEntries() throws Exception {
        String secondSpotId = "room-b";
        String firstKey =
                systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec.spot(SPOT_ID);
        String secondKey =
                systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec.spot(secondSpotId);
        ZLinkInMemoryLocationRepository locations = new ZLinkInMemoryLocationRepository();
        ZLinkLocationRepository baseRepository = new ZLinkProviderLocationRepository(locations);
        var pauseFirstRecovery = new AtomicBoolean();
        var firstEntered = new CompletableFuture<Void>();
        var firstRelease = new CompletableFuture<Void>();
        var firstWrites = new AtomicInteger();
        var secondWrites = new AtomicInteger();
        ZLinkLocationRepository repository =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, args) -> {
                                    if (pauseFirstRecovery.get()
                                            && method.getName().equals("compareExchange")) {
                                        if (firstKey.equals(args[0])) {
                                            if (firstWrites.incrementAndGet() == 1) {
                                                firstEntered.complete(null);
                                                return firstRelease.thenCompose(
                                                        ignored -> {
                                                            try {
                                                                return (CompletionStage<?>)
                                                                        method.invoke(
                                                                                baseRepository,
                                                                                args);
                                                            } catch (
                                                                    ReflectiveOperationException
                                                                            failure) {
                                                                return CompletableFuture
                                                                        .failedFuture(failure);
                                                            }
                                                        });
                                            }
                                        } else if (secondKey.equals(args[0])) {
                                            secondWrites.incrementAndGet();
                                        }
                                    }
                                    try {
                                        return method.invoke(baseRepository, args);
                                    } catch (java.lang.reflect.InvocationTargetException failure) {
                                        throw failure.getCause();
                                    }
                                });
        DefaultZLinkFrameworkOptions options = options(locations, true);
        var registration = options.registration();
        var nodeRegistration = registration.meshNodes().getFirst();
        try (ZLinkFrameworkRuntime host = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            ZLinkSpotRuntime runtime =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(
                            host);
            ZLinkMeshNodeDescriptor source =
                    repository
                            .listMeshNodes(MESH, ZLinkPageRequest.firstPage())
                            .toCompletableFuture()
                            .get(30, TimeUnit.SECONDS)
                            .items()
                            .stream()
                            .filter(value -> value.rid().equals(nodeRegistration.routingId()))
                            .findFirst()
                            .orElseThrow();
            ZLinkLocationOwnerToken targetOwner =
                    assertInstanceOf(
                                    ZLinkOwnerLeaseClaimed.class,
                                    repository
                                            .claimOwnerLease("target-owner", Duration.ofSeconds(30))
                                            .toCompletableFuture()
                                            .get(30, TimeUnit.SECONDS))
                            .token();
            host.spotManager()
                    .getOrCreate(SPOT_ID, STABLE_TYPE)
                    .submit()
                    .toCompletableFuture()
                    .get(30, TimeUnit.SECONDS);
            var spotA = LiveSpot.last.get();
            host.spotManager()
                    .getOrCreate(secondSpotId, STABLE_TYPE)
                    .submit()
                    .toCompletableFuture()
                    .get(30, TimeUnit.SECONDS);
            var spotB = LiveSpot.last.get();
            repository
                    .updateMeshNode(
                            descriptor(TARGET_RID, 9, targetOwner, "inproc://retire-target"),
                            ZLinkLocationWriteIntent.NEW_CLAIM)
                    .toCompletableFuture()
                    .get(30, TimeUnit.SECONDS);

            ZLinkUserSpotRetireSourceBuilder builder =
                    new ZLinkUserSpotRetireSourceBuilder(
                            MESH,
                            nodeRegistration.routingId(),
                            source.lifecycleGeneration(),
                            repository,
                            systems.zlink.framework.testing.ZLinkDescriptorLeaseTestFixture
                                    .resolver(repository),
                            new ZLinkAggregateRelocationCoordinator(repository, ignored -> true),
                            runtime.spotLifecycle(),
                            runtime.actorSessions(),
                            new ZLinkRelocationAdapterRegistry(
                                    registration, ZLinkHandlerActivator.reflection()),
                            nodeRegistration.relocatableSpotFactories(),
                            nodeRegistration.relocatableActorFactories());

            // Both preparations pass the recovery check before either of them fails, so the entry
            // of
            // the second Spot appears while the first recovery runs.
            var preparingA =
                    builder.prepare(
                                    SPOT_ID,
                                    rollingToVersionOne(),
                                    NEVER,
                                    new CompletableFuture<>())
                            .toCompletableFuture();
            var preparingB =
                    builder.prepare(
                                    secondSpotId,
                                    rollingToVersionOne(),
                                    NEVER,
                                    new CompletableFuture<>())
                            .toCompletableFuture();
            rejectCapture(spotA, preparingA);
            assertEquals(1, builder.unresolvedPreparationCount());

            var unitA =
                    relocationUnit(runtime, nodeRegistration.relocatableSpotFactories(), SPOT_ID);
            var unitB =
                    relocationUnit(
                            runtime, nodeRegistration.relocatableSpotFactories(), secondSpotId);
            pauseFirstRecovery.set(true);
            var first =
                    builder.preflight(unitA, rollingToVersionOne(), NEVER).toCompletableFuture();
            CompletableFuture<Void> sameSpot;
            CompletableFuture<Void> second;
            try {
                firstEntered.get(30, TimeUnit.SECONDS);
                // The record of the first Spot is still being removed, although the running
                // recovery
                // already took its entry.
                sameSpot =
                        builder.preflight(unitA, rollingToVersionOne(), NEVER)
                                .toCompletableFuture();
                assertEquals(0, builder.unresolvedPreparationCount());
                rejectCapture(spotB, preparingB);
                assertEquals(1, builder.unresolvedPreparationCount());
                secondWrites.set(0);
                second =
                        builder.preflight(unitB, rollingToVersionOne(), NEVER)
                                .toCompletableFuture();
            } finally {
                firstRelease.complete(null);
            }
            first.get(30, TimeUnit.SECONDS);
            sameSpot.get(30, TimeUnit.SECONDS);
            second.get(30, TimeUnit.SECONDS);
            assertEquals(2, firstWrites.get());
            assertEquals(2, secondWrites.get());
            assertEquals(0, builder.unresolvedPreparationCount());
            for (String key : List.of(firstKey, secondKey)) {
                var recovered =
                        assertInstanceOf(
                                systems.zlink.framework.runtime.internal.locations
                                        .ZLinkAuthoritySnapshot.class,
                                baseRepository.read(key, NEVER).toCompletableFuture().join());
                assertNull(recovered.relocation());
            }
        }
    }

    private static ZLinkSpotRelocationUnit relocationUnit(
            ZLinkSpotRuntime runtime,
            Map<
                            String,
                            systems.zlink.framework.runtime.internal.configuration
                                            .ZLinkObjectFactoryRegistration.RelocatableSpotFactory<
                                    ?>>
                    spotFactories,
            String spotId) {
        var activation = runtime.spotLifecycle().spotActivationFor(spotId);
        var factory =
                spotFactories.values().stream()
                        .filter(value -> value.spotType().equals(activation.spot().getClass()))
                        .findFirst()
                        .orElseThrow();
        return new ZLinkSpotRelocationUnit(
                spotId,
                MESH,
                ZLinkPlacementObjectKind.USER_SPOT,
                factory.stableType(),
                factory.spotType(),
                factory.relocationPolicy(),
                activation);
    }

    /** Ends a pending preparation at its capture, with a source that cannot resume at once. */
    private static void rejectCapture(LiveSpot spot, CompletableFuture<?> preparation)
            throws Exception {
        var context = (DefaultSpotContext) spot.context();
        var captureFailure = new IllegalStateException("capture rejected");
        SnapshotAdapter.captureCheck.set(
                () -> {
                    throw captureFailure;
                });
        spot.readyCompletionFailure.set(
                new IllegalStateException("relocation completion rejected"));
        context.enqueueDispatch(
                        () -> {
                            context.relocationReady().defer();
                            return CompletableFuture.completedFuture(null);
                        })
                .toCompletableFuture()
                .get(30, TimeUnit.SECONDS);
        var failure =
                assertThrows(
                        java.util.concurrent.ExecutionException.class,
                        () -> preparation.get(30, TimeUnit.SECONDS));
        assertSame(captureFailure, failure.getCause());
    }

    @Test
    void directPayloadPreparationDoesNotStageLocationStoreRoot() throws Exception {
        ZLinkInMemoryLocationRepository locations = new ZLinkInMemoryLocationRepository();
        ZLinkLocationRepository repository = new ZLinkProviderLocationRepository(locations);
        DefaultZLinkFrameworkOptions options = options(locations);
        var registration = options.registration();
        var nodeRegistration = registration.meshNodes().getFirst();
        try (ZLinkFrameworkRuntime host = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            ZLinkSpotRuntime runtime =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(
                            host);
            ZLinkMeshNodeDescriptor source =
                    repository
                            .listMeshNodes(MESH, ZLinkPageRequest.firstPage())
                            .toCompletableFuture()
                            .get()
                            .items()
                            .stream()
                            .filter(value -> value.rid().equals(nodeRegistration.routingId()))
                            .findFirst()
                            .orElseThrow();
            ZLinkLocationOwnerToken targetOwner =
                    assertInstanceOf(
                                    ZLinkOwnerLeaseClaimed.class,
                                    repository
                                            .claimOwnerLease("target-owner", Duration.ofSeconds(30))
                                            .toCompletableFuture()
                                            .get())
                            .token();
            host.spotManager()
                    .getOrCreate(SPOT_ID, STABLE_TYPE)
                    .submit()
                    .toCompletableFuture()
                    .get();
            repository
                    .updateMeshNode(
                            descriptor(TARGET_RID, 9, targetOwner, "inproc://retire-target"),
                            ZLinkLocationWriteIntent.NEW_CLAIM)
                    .toCompletableFuture()
                    .get();

            List<String> events = new CopyOnWriteArrayList<>();
            List<String> putReferences = new CopyOnWriteArrayList<>();
            List<String> deleteReferences = new CopyOnWriteArrayList<>();
            //  The in-memory store ignores cancellation, so a flag raised on
            //  the first staged read-back deterministically fails the first
            //  step after coordinator.stageRoot succeeded.
            AtomicBoolean lateCancel = new AtomicBoolean();
            ZLinkAggregateRelocationCoordinator coordinator =
                    new ZLinkAggregateRelocationCoordinator(repository, ignored -> true);
            ZLinkUserSpotRetireSourceBuilder builder =
                    new ZLinkUserSpotRetireSourceBuilder(
                            MESH,
                            nodeRegistration.routingId(),
                            source.lifecycleGeneration(),
                            repository,
                            systems.zlink.framework.testing.ZLinkDescriptorLeaseTestFixture
                                    .resolver(repository),
                            coordinator,
                            runtime.spotLifecycle(),
                            runtime.actorSessions(),
                            new ZLinkRelocationAdapterRegistry(
                                    registration, ZLinkHandlerActivator.reflection()),
                            nodeRegistration.relocatableSpotFactories(),
                            nodeRegistration.relocatableActorFactories());

            var prepared =
                    builder.prepare(
                                    SPOT_ID,
                                    rollingToVersionOne(),
                                    NEVER,
                                    new CompletableFuture<>())
                            .toCompletableFuture()
                            .get(30, TimeUnit.SECONDS);

            assertTrue(
                    putReferences.isEmpty(),
                    "direct relocation payload must not create a Store root");
            assertTrue(
                    deleteReferences.isEmpty(),
                    "direct relocation payload has no Store root to delete");
            prepared.abortPrecommit().toCompletableFuture().get();
            assertEquals(0, builder.unresolvedPreparationCount());
            assertSame(LiveSpot.last.get(), runtime.spotFor(SPOT_ID));
        }
    }

    @Test
    void restoreSourceAndLeaseExpiryClearStagedSpotForward() throws Exception {
        for (boolean leaseExpiry : new boolean[] {false, true}) {
            ZLinkInMemoryLocationRepository locations = new ZLinkInMemoryLocationRepository();
            ZLinkLocationRepository repository = new ZLinkProviderLocationRepository(locations);
            DefaultZLinkFrameworkOptions options = options(locations);
            var registration = options.registration();
            var nodeRegistration = registration.meshNodes().getFirst();
            try (ZLinkFrameworkRuntime host = ZLinkFrameworkRuntimeTestAccess.start(options)) {
                ZLinkSpotRuntime runtime =
                        systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(
                                host);
                ZLinkMeshNodeDescriptor source =
                        repository
                                .listMeshNodes(MESH, ZLinkPageRequest.firstPage())
                                .toCompletableFuture()
                                .get()
                                .items()
                                .getFirst();
                ZLinkLocationOwnerToken targetOwner =
                        assertInstanceOf(
                                        ZLinkOwnerLeaseClaimed.class,
                                        repository
                                                .claimOwnerLease(
                                                        "target-owner", Duration.ofSeconds(30))
                                                .toCompletableFuture()
                                                .get())
                                .token();
                host.spotManager()
                        .getOrCreate(SPOT_ID, STABLE_TYPE)
                        .submit()
                        .toCompletableFuture()
                        .get();
                repository
                        .updateMeshNode(
                                descriptor(TARGET_RID, 9, targetOwner, "inproc://retire-target"),
                                ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get();
                var builder =
                        new ZLinkUserSpotRetireSourceBuilder(
                                MESH,
                                nodeRegistration.routingId(),
                                source.lifecycleGeneration(),
                                repository,
                                systems.zlink.framework.testing.ZLinkDescriptorLeaseTestFixture
                                        .resolver(repository),
                                new ZLinkAggregateRelocationCoordinator(
                                        repository, ignored -> true),
                                runtime.spotLifecycle(),
                                runtime.actorSessions(),
                                new ZLinkRelocationAdapterRegistry(
                                        registration, ZLinkHandlerActivator.reflection()),
                                nodeRegistration.relocatableSpotFactories(),
                                nodeRegistration.relocatableActorFactories(),
                                runtime);
                var prepared =
                        builder.prepare(
                                        SPOT_ID,
                                        rollingToVersionOne(),
                                        NEVER,
                                        new CompletableFuture<>())
                                .toCompletableFuture()
                                .get();
                var client =
                        (ZLinkRelocationTransitionClient)
                                Proxy.newProxyInstance(
                                        ZLinkRelocationTransitionClient.class.getClassLoader(),
                                        new Class<?>[] {ZLinkRelocationTransitionClient.class},
                                        (proxy, method, args) ->
                                                CompletableFuture.completedFuture(null));
                prepared.relayCapturedIngress(client, Duration.ofSeconds(1))
                        .toCompletableFuture()
                        .get();
                var sourceNode =
                        runtime.nodeByRid(
                                prepared.stageRequest().meshName(),
                                prepared.stageRequest().sourceNodeRid());
                var spotFence =
                        new systems.zlink.framework.runtime.internal.service
                                .ZLinkServiceM6BWireCodec.SpotRouteFence(
                                SPOT_ID,
                                prepared.stageRequest()
                                        .participants()
                                        .getFirst()
                                        .objectGeneration(),
                                prepared.stageRequest().sourceNodeRid(),
                                prepared.stageRequest().sourceNodeGeneration(),
                                prepared.stageRequest()
                                        .participants()
                                        .getFirst()
                                        .sourceAuthorityOwnerGeneration(),
                                prepared.stageRequest().sourceOwnerLeaseGeneration());
                var otherTarget =
                        new systems.zlink.framework.runtime.internal.service
                                .ZLinkServiceM6BWireCodec.SpotRouteFence(
                                SPOT_ID,
                                spotFence.spotGeneration(),
                                RoutingId.from("other-target"),
                                99L,
                                spotFence.authorityOwnerGeneration(),
                                99L);
                assertThrows(
                        IllegalStateException.class,
                        () -> sourceNode.stageRelocationSpotForward(spotFence, otherTarget));

                if (leaseExpiry) {
                    prepared.discardAfterSourceLeaseExpiry(
                                    () -> CompletableFuture.completedFuture(null))
                            .toCompletableFuture()
                            .get();
                } else {
                    prepared.abortPrecommit().toCompletableFuture().get();
                }

                // After restore or lease expiry, the staged forward must be gone so another target
                // can be staged without IllegalStateException.
                sourceNode.stageRelocationSpotForward(spotFence, otherTarget);
                sourceNode.clearStagedRelocationSpotForward(spotFence);
            }
        }
    }

    @Test
    void selectingARelocationTargetReplacesItsRememberedOwner() throws Exception {
        ZLinkInMemoryLocationRepository locations = new ZLinkInMemoryLocationRepository();
        ZLinkLocationRepository repository = new ZLinkProviderLocationRepository(locations);
        ZLinkLocationRepository targetHost = new ZLinkProviderLocationRepository(locations);
        var peerOwners =
                new systems.zlink.framework.runtime.locations.ZLinkMeshPeerAuthorityResolver(
                        repository);
        repository.observePeerOwnerReads(peerOwners);
        DefaultZLinkFrameworkOptions options = options(locations);
        try (ZLinkFrameworkRuntime host = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            var registration = options.registration();
            var nodeRegistration = registration.meshNodes().getFirst();
            ZLinkSpotRuntime runtime = ZLinkFrameworkRuntimeTestAccess.spots(host);
            ZLinkMeshNodeDescriptor source =
                    targetHost
                            .listMeshNodes(MESH, ZLinkPageRequest.firstPage())
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS)
                            .items()
                            .getFirst();
            host.spotManager()
                    .getOrCreate(SPOT_ID, STABLE_TYPE)
                    .submit()
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            assertInstanceOf(
                    ZLinkOwnerLeaseClaimed.class,
                    repository
                            .claimOwnerLease("source-owner", Duration.ofSeconds(30))
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS));
            ZLinkLocationOwnerToken first = publishTarget(targetHost, "target-owner");
            assertEquals(first.ownerId(), rememberedTargetOwner(peerOwners));
            targetHost.releaseOwnerLease(first).toCompletableFuture().get(5, TimeUnit.SECONDS);
            ZLinkLocationOwnerToken next = publishTarget(targetHost, "next-target-owner");
            assertEquals(first.ownerId(), rememberedTargetOwner(peerOwners));

            var builder =
                    new ZLinkUserSpotRetireSourceBuilder(
                            MESH,
                            nodeRegistration.routingId(),
                            source.lifecycleGeneration(),
                            repository,
                            systems.zlink.framework.testing.ZLinkDescriptorLeaseTestFixture
                                    .resolver(repository),
                            new ZLinkAggregateRelocationCoordinator(repository, ignored -> true),
                            runtime.spotLifecycle(),
                            runtime.actorSessions(),
                            new ZLinkRelocationAdapterRegistry(
                                    registration, ZLinkHandlerActivator.reflection()),
                            nodeRegistration.relocatableSpotFactories(),
                            nodeRegistration.relocatableActorFactories(),
                            runtime);
            var prepared =
                    builder.prepare(
                                    SPOT_ID,
                                    rollingToVersionOne(),
                                    NEVER,
                                    new CompletableFuture<>())
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);

            String remembered = rememberedTargetOwner(peerOwners);
            prepared.resumePreserved().toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertEquals(next.ownerId(), remembered);
        }
    }

    private static ZLinkLocationOwnerToken publishTarget(
            ZLinkLocationRepository targetHost, String ownerId) throws Exception {
        var claimed =
                assertInstanceOf(
                        ZLinkOwnerLeaseClaimed.class,
                        targetHost
                                .claimOwnerLease(ownerId, Duration.ofSeconds(30))
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS));
        targetHost
                .updateMeshNode(
                        descriptor(TARGET_RID, 9, claimed.token(), "inproc://retire-target"),
                        ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
        return claimed.token();
    }

    private static String rememberedTargetOwner(
            systems.zlink.framework.runtime.locations.ZLinkMeshPeerAuthorityResolver peerOwners)
            throws Exception {
        return peerOwners
                .resolve(MESH, TARGET_RID, 9)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS)
                .orElseThrow()
                .ownerId();
    }

    @Test
    void restoreSourceClearsActorRouteBeforeQueueRestoreAndSpotRouteAfter() throws Exception {
        // Keeps the staged Spot route while queue restoration is pending, clears the Actor route
        // before restoration starts, and clears the Spot route after restoration finishes.
        ZLinkInMemoryLocationRepository locations = new ZLinkInMemoryLocationRepository();
        ZLinkLocationRepository repository = new ZLinkProviderLocationRepository(locations);
        DefaultZLinkFrameworkOptions options = optionsWithJoinedActor(locations);
        try (ZLinkFrameworkRuntime host = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            var scenario = prepareSpotWideWithJoinedActor(host, options, repository, false);
            var context = (DefaultSpotContext) LiveSpot.last.get().context();
            var gate = context.serials.spotQueue.sharedSpotGate();
            assertNotNull(gate);
            var gateHeld = new CompletableFuture<Void>();
            var releaseGate = new CompletableFuture<Void>();
            var hold =
                    gate.controlAsync(
                            () -> {
                                gateHeld.complete(null);
                                releaseGate.join();
                                return null;
                            });
            try {
                gateHeld.get(5, TimeUnit.SECONDS);
                var resuming = scenario.prepared().resumePreserved().toCompletableFuture();
                // Keep the queue gated while the state lane clears the Actor route.
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (scenario.actors().hasMessageFollowSource(ACTOR_ID)
                        && !resuming.isDone()
                        && System.nanoTime() - deadline < 0) {
                    Thread.sleep(1);
                }
                assertFalse(resuming.isDone());
                assertFalse(scenario.actors().hasMessageFollowSource(ACTOR_ID));
                assertThrows(
                        IllegalStateException.class,
                        () ->
                                scenario.sourceNode()
                                        .stageRelocationSpotForward(
                                                scenario.spotFence(), scenario.otherTarget()));
                releaseGate.complete(null);
                hold.toCompletableFuture().get(5, TimeUnit.SECONDS);
                resuming.get(5, TimeUnit.SECONDS);
            } finally {
                releaseGate.complete(null);
            }

            scenario.sourceNode()
                    .stageRelocationSpotForward(scenario.spotFence(), scenario.otherTarget());
            scenario.sourceNode()
                    .clearStagedRelocationSpotForward(scenario.spotFence(), scenario.otherTarget());
        }
    }

    @Test
    void restoreSourceClearsSpotRouteWhenQueueRestoreFailsAndPropagatesFailure() throws Exception {
        // Clears the staged Spot route and propagates the original failure when queue restoration
        // fails.
        ZLinkInMemoryLocationRepository locations = new ZLinkInMemoryLocationRepository();
        ZLinkLocationRepository repository = new ZLinkProviderLocationRepository(locations);
        DefaultZLinkFrameworkOptions options = optionsWithJoinedActor(locations);
        try (ZLinkFrameworkRuntime host = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            var scenario = prepareSpotWideWithJoinedActor(host, options, repository, true);
            scenario.runtime()
                    .relocationReplyRoutes
                    .stateLane
                    .closeAsync()
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);

            var failure =
                    assertThrows(
                            CompletionException.class,
                            () ->
                                    scenario.prepared()
                                            .resumePreserved()
                                            .toCompletableFuture()
                                            .join());
            assertInstanceOf(IllegalStateException.class, failure.getCause());
            assertEquals("state lane is closed", failure.getCause().getMessage());
            assertFalse(scenario.actors().hasMessageFollowSource(ACTOR_ID));
            scenario.sourceNode()
                    .stageRelocationSpotForward(scenario.spotFence(), scenario.otherTarget());
            scenario.sourceNode()
                    .clearStagedRelocationSpotForward(scenario.spotFence(), scenario.otherTarget());
        }
    }

    private record StagedSpotWideScenario(
            ZLinkSpotRuntime runtime,
            systems.zlink.framework.runtime.actors.ZLinkActorRuntime actors,
            ZLinkUserSpotRetireSourceBuilder.PreparedSource prepared,
            systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode sourceNode,
            systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec.SpotRouteFence
                    spotFence,
            systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec.SpotRouteFence
                    otherTarget) {}

    private static StagedSpotWideScenario prepareSpotWideWithJoinedActor(
            ZLinkFrameworkRuntime host,
            DefaultZLinkFrameworkOptions options,
            ZLinkLocationRepository repository,
            boolean registerReply)
            throws Exception {
        var registration = options.registration();
        var nodeRegistration = registration.meshNodes().getFirst();
        ZLinkSpotRuntime runtime = ZLinkFrameworkRuntimeTestAccess.spots(host);
        ZLinkMeshNodeDescriptor source =
                repository
                        .listMeshNodes(MESH, ZLinkPageRequest.firstPage())
                        .toCompletableFuture()
                        .get()
                        .items()
                        .getFirst();
        ZLinkLocationOwnerToken targetOwner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                repository
                                        .claimOwnerLease("target-owner", Duration.ofSeconds(30))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        host.spotManager()
                .getOrCreate(SPOT_ID, STABLE_TYPE)
                .submit()
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
        var joined = new CompletableFuture<ZLinkActorJoinCompletion>();
        TestActor.joinCompleted.set(joined);
        assertInstanceOf(
                ZLinkActorCreateResult.Created.class,
                host.actorManager()
                        .create(ACTOR_ID, ACTOR_TYPE)
                        .submit()
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS));
        assertEquals(
                "scheduled",
                host.actorClient()
                        .requestToActor(ACTOR_ID, new JoinSpotRequest(SPOT_ID))
                        .timeout(Duration.ofSeconds(5))
                        .submit(String.class)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS));
        assertInstanceOf(ZLinkActorJoinCompletion.Accepted.class, joined.get(5, TimeUnit.SECONDS));
        repository
                .updateMeshNode(
                        descriptor(TARGET_RID, 9, targetOwner, "inproc://retire-target"),
                        ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get();

        var builder =
                new ZLinkUserSpotRetireSourceBuilder(
                        MESH,
                        nodeRegistration.routingId(),
                        source.lifecycleGeneration(),
                        repository,
                        systems.zlink.framework.testing.ZLinkDescriptorLeaseTestFixture.resolver(
                                repository),
                        new ZLinkAggregateRelocationCoordinator(repository, ignored -> true),
                        runtime.spotLifecycle(),
                        runtime.actorSessions(),
                        new ZLinkRelocationAdapterRegistry(
                                registration, ZLinkHandlerActivator.reflection()),
                        nodeRegistration.relocatableSpotFactories(),
                        nodeRegistration.relocatableActorFactories(),
                        runtime);
        var prepared =
                builder.prepare(SPOT_ID, rollingToVersionOne(), NEVER, new CompletableFuture<>())
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
        if (registerReply) {
            WireRecord accepted =
                    ZLinkAcceptedJournalTestRecords.spot(
                            "source-spot", SPOT_ID, 41, "room.query", Map.of(), new byte[] {1});
            var received =
                    new ZLinkBackendReceived(
                            ZLinkBackendRequestResult.OK,
                            Optional.of(RoutingId.from("journal-node")),
                            Optional.of(SPOT_ID),
                            Optional.of(41L),
                            MetadataFrame.getDefaultInstance(),
                            accepted,
                            List.of(),
                            parts -> {},
                            () -> {});
            runtime.registerRelocationReply(accepted, received, SPOT_ID, 1).releaseForRelocation();
            var context = (DefaultSpotContext) LiveSpot.last.get().context();
            context.enqueueAcceptedDispatch(
                    accepted, () -> CompletableFuture.completedFuture(null), () -> {});
        }
        var client =
                (ZLinkRelocationTransitionClient)
                        Proxy.newProxyInstance(
                                ZLinkRelocationTransitionClient.class.getClassLoader(),
                                new Class<?>[] {ZLinkRelocationTransitionClient.class},
                                (proxy, method, args) -> CompletableFuture.completedFuture(null));
        prepared.relayCapturedIngress(client, Duration.ofSeconds(1))
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
        var sourceNode =
                runtime.nodeByRid(
                        prepared.stageRequest().meshName(),
                        prepared.stageRequest().sourceNodeRid());
        var spotParticipant =
                prepared.stageRequest().participants().stream()
                        .filter(
                                value ->
                                        value.authorityKey()
                                                .equals(
                                                        systems.zlink.framework.runtime.locations
                                                                .ZLinkAuthorityKeyCodec.spot(
                                                                SPOT_ID)))
                        .findFirst()
                        .orElseThrow();
        var spotFence =
                new systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                        .SpotRouteFence(
                        SPOT_ID,
                        spotParticipant.objectGeneration(),
                        prepared.stageRequest().sourceNodeRid(),
                        prepared.stageRequest().sourceNodeGeneration(),
                        spotParticipant.sourceAuthorityOwnerGeneration(),
                        prepared.stageRequest().sourceOwnerLeaseGeneration());
        var otherTarget =
                new systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                        .SpotRouteFence(
                        SPOT_ID,
                        spotFence.spotGeneration(),
                        RoutingId.from("other-target"),
                        99L,
                        spotFence.authorityOwnerGeneration(),
                        99L);
        var actors = runtime.actorSessions().actors;
        assertTrue(actors.hasMessageFollowSource(ACTOR_ID));
        assertThrows(
                IllegalStateException.class,
                () -> sourceNode.stageRelocationSpotForward(spotFence, otherTarget));
        return new StagedSpotWideScenario(
                runtime, actors, prepared, sourceNode, spotFence, otherTarget);
    }

    private static DefaultZLinkFrameworkOptions optionsWithJoinedActor(
            systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository locations) {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(locations);
        var mesh =
                options.addRouteMesh(MESH)
                        .setRoutingIdPrefix(SOURCE_RID.toString())
                        .listen("inproc://retire-source");
        mesh.channelName(MESH).server();
        var objects = mesh.objects().server();
        objects.addEntrySpot(JoinEntrySpot.class);
        objects.addSpotFactory(
                STABLE_TYPE,
                LiveSpot.class,
                factory -> factory.preserveStateWith(SnapshotAdapter.class));
        objects.addActorFactory(
                ACTOR_TYPE,
                TestActor.class,
                TestActorFactory.class,
                factory -> factory.recreateOnRelocation());
        options.validate();
        return options;
    }

    private static DefaultZLinkFrameworkOptions options(
            systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository locations) {
        return options(locations, false);
    }

    private static DefaultZLinkFrameworkOptions options(
            systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository locations,
            boolean applicationSignaled) {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(locations);
        var mesh =
                options.addRouteMesh(MESH)
                        .setRoutingIdPrefix(SOURCE_RID.toString())
                        .listen("inproc://retire-source");
        mesh.channelName(MESH).server();
        mesh.objects()
                .server()
                .addSpotFactory(
                        STABLE_TYPE,
                        LiveSpot.class,
                        factory -> {
                            factory.preserveStateWith(SnapshotAdapter.class);
                            if (applicationSignaled) {
                                factory.relocationCoordinationMode(
                                        systems.zlink.framework.configuration
                                                .ZLinkSpotRelocationCoordinationMode
                                                .APPLICATION_SIGNALED);
                            }
                        });
        mesh.objects()
                .server()
                .addActorFactory(
                        ACTOR_TYPE,
                        TestActor.class,
                        TestActorFactory.class,
                        factory -> factory.recreateOnRelocation());
        options.validate();
        return options;
    }

    private static ZLinkMeshNodeDescriptor descriptor(
            RoutingId rid,
            long lifecycleGeneration,
            ZLinkLocationOwnerToken owner,
            String endpoint) {
        return new ZLinkMeshNodeDescriptor(
                MESH,
                rid,
                lifecycleGeneration,
                1,
                endpoint,
                Map.of(MESH, 100),
                1,
                List.of(
                        new ZLinkObjectCapability(
                                ZLinkPlacementObjectKind.USER_SPOT,
                                STABLE_TYPE,
                                ZLinkObjectMaintenancePolicyKind.SNAPSHOT,
                                true,
                                0),
                        new ZLinkObjectCapability(
                                ZLinkPlacementObjectKind.ACTOR,
                                ACTOR_TYPE,
                                ZLinkObjectMaintenancePolicyKind.RECREATE,
                                false,
                                0)),
                ZLinkMeshNodeObjectRole.SERVER,
                Optional.of("node-entry-00000000-0000-4000-8000-000000000001"),
                100,
                new ZLinkPlacementCapacity(
                        new ZLinkCapacityUsage(0, 0, 64),
                        new ZLinkCapacityUsage(0, 0, 64),
                        List.of()),
                new ZLinkActivationConcurrency(0, 64),
                Optional.empty(),
                ZLinkFrameworkRuntimeState.SERVING,
                "security",
                owner.ownerId(),
                owner.leaseGeneration(),
                Instant.now());
    }

    private static ZLinkRelocationTargetPolicy rollingToVersionOne() {
        return new ZLinkRelocationTargetPolicy(
                systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationMode.ROLLING_UPDATE,
                0,
                Optional.empty(),
                1,
                candidate -> true);
    }

    public record JoinSpotRequest(String spotId) {}

    public static final class JoinSpotHandler
            implements ZLinkEntrySpotActorRequestHandler<
                    JoinEntrySpot, TestActor, JoinSpotRequest, String> {
        @Override
        public CompletionStage<String> handle(
                JoinEntrySpot spot,
                TestActor actor,
                ZLinkMessageContext context,
                JoinSpotRequest request) {
            actor.context().joinSpot(request.spotId()).defer();
            return CompletableFuture.completedFuture("scheduled");
        }
    }

    public static final class JoinEntrySpot implements ZLinkEntrySpot<TestActor> {
        private final ZLinkEntrySpotContext context;

        public JoinEntrySpot(ZLinkEntrySpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkEntrySpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addHandler(JoinSpotHandler.class);
        }

        @Override
        public CompletionStage<Void> onJoinedActor(TestActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(TestActor actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class TestActor implements ZLinkActor {
        private static final AtomicReference<TestActor> last = new AtomicReference<>();
        static final AtomicReference<CompletableFuture<ZLinkActorJoinCompletion>> joinCompleted =
                new AtomicReference<>();
        private final ZLinkActorContext context;

        public TestActor(ZLinkActorContext context) {
            this.context = context;
            last.set(this);
        }

        @Override
        public ZLinkActorContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onJoinCompleted(ZLinkActorJoinCompletion completion) {
            var pending = joinCompleted.get();
            if (pending != null) {
                pending.complete(completion);
            }
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class TestActorFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new TestActor(context));
        }
    }
}
