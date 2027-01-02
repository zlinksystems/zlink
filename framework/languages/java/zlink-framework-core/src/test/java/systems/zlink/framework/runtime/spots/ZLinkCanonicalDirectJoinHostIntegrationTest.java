package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.*;

import static systems.zlink.framework.runtime.internal.service.ZLinkRelocationStreamFixture.decode;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.actors.ZLinkActorJoinCompletion;
import systems.zlink.framework.actors.ZLinkActorJoinOperationId;
import systems.zlink.framework.actors.ZLinkActorRelocationAdapter;
import systems.zlink.framework.actors.ZLinkRelocationCancellation;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreReadFound;
import systems.zlink.framework.locationprovider.ZLinkStoreVersionCondition;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteApplied;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locations.ZLinkPageRequest;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.actors.ZLinkActorDispatchTarget.QueuedTurn;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntime;
import systems.zlink.framework.runtime.actors.ZLinkSessionActorsRuntime.LocalActorReply;
import systems.zlink.framework.runtime.actors.ZLinkSessionRelocationPeerClient;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationMode;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationOutcome;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationReason;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.host.ZLinkFrameworkTerminationOutcome;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkBoundSessionSequence;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.execution.ZLinkDrainDeadline;
import systems.zlink.framework.runtime.internal.execution.ZLinkQueuedWireRecord;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLaneTestAccess;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationCoordinator;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationCoordinatorTestAccess;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation;
import systems.zlink.framework.runtime.internal.relocation.ZLinkActorJoinRelocationPort;
import systems.zlink.framework.runtime.internal.relocation.ZLinkAuthorityUnsettledAtStopException;
import systems.zlink.framework.runtime.internal.relocation.ZLinkRelocationAdapterRegistry;
import systems.zlink.framework.runtime.internal.service.ZLinkActorJoinRecoveryCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkRelocationStreamFixture;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.runtime.spots.ZLinkUserSpotAggregateStagingOwner.PreparedSpot;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotActorJoinResult;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.testsupport.ZLinkTestRepeat;

import zlink.framework.service.v1.ServiceWireV1;
import zlink.framework.service.v1.ServiceWireV1.ServiceRecord;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

final class ZLinkCanonicalDirectJoinHostIntegrationTest {
    private static final String MESH = "canonical-direct-join";
    private static final String ACTOR_TYPE = "player";
    private static final String SPOT_TYPE = "room";
    private static final String ACTOR_ID = "actor-direct";
    private static final String TARGET_SPOT_ID = "room-direct";
    private static final RoutingId SOURCE_RID = RoutingId.from("join-source");
    private static final RoutingId TARGET_RID = RoutingId.from("join-target");
    private static final RoutingId SESSION_RID = RoutingId.from("session-a");
    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    private static final ZLinkStoreCancellation OPEN = () -> false;

    private static Scenario currentScenario;
    private static final AtomicReference<CompletableFuture<ZLinkActorJoinCompletion>> COMPLETION =
            new AtomicReference<>();

    private static final List<String> EVENTS = new CopyOnWriteArrayList<>();
    private static final AtomicReference<CompletableFuture<Void>> LEAVE_GATE =
            new AtomicReference<>();
    private static final AtomicReference<CompletableFuture<Void>> LEAVE_ENTERED =
            new AtomicReference<>();
    private static final AtomicReference<CompletableFuture<Void>> LEAVE_SUBMISSION_GATE =
            new AtomicReference<>();
    private static final AtomicReference<CompletableFuture<Void>> LEAVE_SUBMISSION_ENTERED =
            new AtomicReference<>();
    private static final AtomicReference<ZLinkActorJoinOperationId> ACCEPTED =
            new AtomicReference<>();
    private static final AtomicReference<CompletableFuture<ZLinkActorJoinOperationId>>
            ACCEPTED_STAGE = new AtomicReference<>();
    private static final AtomicReference<CompletableFuture<Void>> PUSH_SUBMITTED =
            new AtomicReference<>();
    private static final AtomicReference<CompletableFuture<Void>> PUSH_TERMINAL =
            new AtomicReference<>();
    private static final AtomicReference<CompletableFuture<Void>> RESTORE_ENTERED =
            new AtomicReference<>();
    private static final AtomicReference<CompletableFuture<Void>> RESTORE_GATE =
            new AtomicReference<>();
    private static final AtomicInteger SESSION_SEAL_COUNT = new AtomicInteger();
    private static final AtomicReference<CompletableFuture<Void>> SECOND_SESSION_SEAL_SENT =
            new AtomicReference<>();
    private static final AtomicReference<
                    CompletableFuture<ZLinkServiceM6BWireCodec.SessionRelocationSealed>>
            SECOND_SESSION_SEAL = new AtomicReference<>();
    private static final AtomicReference<ZLinkServiceM6BWireCodec.SessionRelocationSeal>
            SESSION_SEAL = new AtomicReference<>();

    private static final String NEXT_SPOT_ID = "canonical-next-room";
    private static CompletableFuture<Void> nextJoined;
    private static CompletableFuture<Void> nextJoinRelease;
    private static CompletableFuture<Void> nextCompleted;
    private static CompletableFuture<Void> firstPrefixTerminal;

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void canonicalJoinRejectsMissingLocalTargetAsUnavailable(boolean entry) {
        var options =
                options(
                        TARGET_RID,
                        "inproc://canonical-missing-target-" + UUID.randomUUID(),
                        new ZLinkInMemoryLocationRepository(),
                        Duration.ofSeconds(1));
        try (var host = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            var spots =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(
                            host);
            var fence =
                    ZLinkActorJoinStoreAdmissionTest.actorFence(
                            "actor", 1L, TARGET_RID, 1L, 1L, 1L);
            var target =
                    ZLinkActorJoinStoreAdmissionTest.spotFence(
                            "absent-spot", 1L, TARGET_RID, 1L, 1L, 1L);
            var join = ZLinkActorJoinStoreAdmissionTest.canonicalJoin(1L, fence, entry, target);

            var failure =
                    assertThrows(
                            CompletionException.class,
                            () ->
                                    spots.admitCanonicalActorJoin(join, SOURCE_RID, null)
                                            .toCompletableFuture()
                                            .join());
            assertEquals(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            assertNull(spots.spotFor("absent-spot"));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void acceptedJoinWithoutPrepareIsReleasedByTargetShutdownOrExpiry(boolean shutdown)
            throws Exception {
        var locationStore = new ZLinkInMemoryLocationRepository();
        var targetOptions =
                options(TARGET_RID, "inproc://join-no-prepare-target", locationStore, TIMEOUT);
        var sourceOptions =
                options(SOURCE_RID, "inproc://join-no-prepare-source", locationStore, TIMEOUT);
        try (var timer = new ZLinkRelocatedTimerRebindTest.ManualScheduler();
                var targetHost =
                        ZLinkFrameworkRuntimeTestAccess.startHostWithConstruction(
                                targetOptions,
                                new ZLinkJavaBackendAdapterFactory(),
                                ZLinkHandlerActivator.reflection(),
                                null,
                                new ZLinkFrameworkRuntimeTestAccess.Construction()
                                        .spotTimerExecutor(timer));
                var sourceHost = ZLinkFrameworkRuntimeTestAccess.start(sourceOptions)) {
            awaitInitialFixedRidRetry(targetHost);
            awaitInitialFixedRidRetry(sourceHost);
            assertInstanceOf(
                    ZLinkActorCreateResult.Created.class,
                    sourceHost
                            .actorManager()
                            .create(ACTOR_ID, ACTOR_TYPE)
                            .submit()
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS));

            var repository = new ZLinkProviderLocationRepository(locationStore);
            var source = descriptor(repository, SOURCE_RID);
            var target = descriptor(repository, TARGET_RID);
            var authority =
                    assertInstanceOf(
                            ZLinkAuthoritySnapshot.class,
                            repository
                                    .read(ZLinkAuthorityKeyCodec.actor(ACTOR_ID), OPEN)
                                    .toCompletableFuture()
                                    .get(5, TimeUnit.SECONDS));
            var entry =
                    ZLinkFrameworkRuntimeTestAccess.meshNode(targetHost, MESH)
                            .spotNode()
                            .entrySpot();
            var actorFence =
                    ZLinkActorJoinStoreAdmissionTest.actorFence(
                            ACTOR_ID,
                            authority.objectGeneration(),
                            SOURCE_RID,
                            source.lifecycleGeneration(),
                            authority.authorityOwnerGeneration(),
                            authority.ownerLeaseGeneration());
            var entryFence =
                    ZLinkActorJoinStoreAdmissionTest.spotFence(
                            entry.spotId(),
                            entry.lifecycleGeneration(),
                            TARGET_RID,
                            target.lifecycleGeneration(),
                            1L,
                            target.leaseGeneration());
            var join =
                    ZLinkActorJoinStoreAdmissionTest.canonicalJoin(
                            1L, actorFence, true, entryFence);
            var spots = ZLinkFrameworkRuntimeTestAccess.spots(targetHost);
            assertTrue(
                    spots.admitCanonicalActorJoin(join, SOURCE_RID, null)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS)
                            .accepted());

            var relocationId =
                    ZLinkActorJoinRecoveryCodec.canonicalHandoffId(
                            actorFence.getTargetNodeRid().toByteArray(),
                            ACTOR_ID,
                            authority.objectGeneration(),
                            source.lifecycleGeneration(),
                            join.getCorrelation());
            var actors = ZLinkFrameworkRuntimeTestAccess.actors(targetHost);
            var targetJoin =
                    assertInstanceOf(
                            ZLinkActorJoinCanonicalAdapter.class,
                            systems.zlink.framework.runtime.actors.ZLinkActorRuntimeTestAccess
                                    .actorJoinRelocationPort(actors));
            assertTrue(targetJoin.findPrewarm(relocationId).isPresent());
            var failed = new CompletableFuture<Throwable>();
            var failures = new AtomicInteger();
            assertEquals(
                    ZLinkActorJoinPrewarmRegistry.IngressRoute.PARKED,
                    targetJoin.routeIngress(
                            ACTOR_ID,
                            authority.objectGeneration(),
                            () ->
                                    new ZLinkActorJoinPrewarmRegistry.ParkedMessage(
                                            ZLinkCanonicalRelocationProtocolTest.opaqueJournal(
                                                    new byte[0]),
                                            ignored -> fail("parked ingress replied"),
                                            failure -> {
                                                failures.incrementAndGet();
                                                failed.complete(failure);
                                            })));
            var expiry = timer.due.poll(5, TimeUnit.SECONDS);
            assertNotNull(expiry, "Accepted must schedule preparation expiry");

            if (shutdown) {
                assertEquals(
                        ZLinkFrameworkTerminationOutcome.STOPPED,
                        targetHost
                                .shutdown(TIMEOUT)
                                .toCompletableFuture()
                                .get(7, TimeUnit.SECONDS)
                                .outcome());
                assertTrue(
                        targetJoin.findPrewarm(relocationId).isEmpty(),
                        "target Shutdown must discard the Accepted reservation before expiry");
                assertEquals(1, failures.get());
            } else {
                assertEquals(0, failures.get());
            }

            expiry.run();
            assertEquals(
                    "Actor Join relocation temporary queue was aborted",
                    failed.get(5, TimeUnit.SECONDS).getMessage());
            assertTrue(targetJoin.findPrewarm(relocationId).isEmpty());
            assertEquals(1, failures.get());
        }
    }

    private static java.util.stream.Stream<Scenario> canonicalScenarios() {
        return java.util.Arrays.stream(Scenario.values())
                .flatMap(
                        scenario ->
                                java.util.stream.Stream.generate(() -> scenario)
                                        .limit(
                                                scenario == Scenario.NEXT_DEFERRED_JOIN
                                                        ? ZLinkTestRepeat.count(20)
                                                        : 1));
    }

    @org.junit.jupiter.api.Test
    void sourceLeaveReceiptUsesInjectedSettlementClock() throws Exception {
        Instant arrivedAt = Instant.parse("2026-12-10T09:00:00Z");
        InstantSource clock = InstantSource.fixed(arrivedAt);
        var receipt =
                new ZLinkActorJoinCanonicalAdapter.SourceLeaveReceipt(
                        new ZLinkStateLane(), clock, Optional::empty);

        receipt.receive().toCompletableFuture().get(1, TimeUnit.SECONDS);

        assertEquals(arrivedAt, receipt.observe().toCompletableFuture().get().arrivedAt());
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(MissingNotice.class)
    void actorLeftSettlesMissingSourceAuthority(MissingNotice notice) throws Exception {
        runCanonicalJoin(Scenario.TARGET_AUTHORITY_MISSING, null, null, false, false, notice);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("canonicalScenarios")
    void actualHostsUseOneCanonicalOwnerForB1B2D1AndLifecycleOrdering(Scenario scenario)
            throws Exception {
        runCanonicalJoin(scenario, null, null);
    }

    void runCanonicalJoinWithPreparationExpiry(
            ZLinkRelocatedTimerRebindTest.ManualScheduler scheduler) throws Exception {
        runCanonicalJoin(Scenario.NORMAL, scheduler, null);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void canonicalPrepareArrivalDecidesTakeoverWithDelayedExpiry(boolean late) throws Exception {
        try (var scheduler = new ZLinkRelocatedTimerRebindTest.ManualScheduler()) {
            runCanonicalJoin(Scenario.NORMAL, scheduler, late);
        }
    }

    @org.junit.jupiter.api.Test
    void canonicalPrepareArrivalBeforeExpiryTakesOverOnBusyLane() throws Exception {
        try (var scheduler = new ZLinkRelocatedTimerRebindTest.ManualScheduler()) {
            runCanonicalJoin(Scenario.NORMAL, scheduler, false, true);
        }
    }

    @org.junit.jupiter.api.Test
    void canonicalPrepareReceivedBeforeDeadlineWinsWhileTargetLaneIsBusy() throws Exception {
        try (var scheduler = new ZLinkRelocatedTimerRebindTest.ManualScheduler()) {
            runCanonicalJoin(Scenario.NORMAL, scheduler, false, false, true);
        }
    }

    private void runCanonicalJoin(
            Scenario scenario,
            ZLinkRelocatedTimerRebindTest.ManualScheduler scheduler,
            Boolean latePrepare)
            throws Exception {
        runCanonicalJoin(scenario, scheduler, latePrepare, false);
    }

    private static void raceExpirySubmission(ZLinkStateLane lane, FutureTask<Void> expiration) {
        var releaseLane = new CompletableFuture<Void>();
        var occupied = new CompletableFuture<Void>();
        assertTrue(
                lane.tryPost(
                        () -> {
                            occupied.complete(null);
                            return releaseLane;
                        }));
        try {
            occupied.orTimeout(4, TimeUnit.SECONDS).join();
            var timer =
                    Thread.ofPlatform().daemon().name("test-preparation-expiry").start(expiration);
            // PREPARE has sampled its arrival. Let the timer contend before it can submit.
            long stop = System.nanoTime() + TimeUnit.SECONDS.toNanos(4);
            while (!expiration.isDone()
                    && timer.getState() != Thread.State.BLOCKED
                    && System.nanoTime() < stop) {
                LockSupport.parkNanos(TimeUnit.MICROSECONDS.toNanos(100));
            }
            if (expiration.isDone()) {
                expiration.resultNow();
                assertEquals(1, ZLinkStateLaneTestAccess.queuedTurnCount(lane));
            } else {
                assertEquals(Thread.State.BLOCKED, timer.getState());
            }
        } finally {
            releaseLane.complete(null);
        }
    }

    private void runCanonicalJoin(
            Scenario scenario,
            ZLinkRelocatedTimerRebindTest.ManualScheduler scheduler,
            Boolean latePrepare,
            boolean raceExpiry)
            throws Exception {
        runCanonicalJoin(scenario, scheduler, latePrepare, raceExpiry, false);
    }

    private void runCanonicalJoin(
            Scenario scenario,
            ZLinkRelocatedTimerRebindTest.ManualScheduler scheduler,
            Boolean latePrepare,
            boolean raceExpiry,
            boolean delayTargetLane)
            throws Exception {
        runCanonicalJoin(scenario, scheduler, latePrepare, raceExpiry, delayTargetLane, null);
    }

    private void runCanonicalJoin(
            Scenario scenario,
            ZLinkRelocatedTimerRebindTest.ManualScheduler scheduler,
            Boolean latePrepare,
            boolean raceExpiry,
            boolean delayTargetLane,
            MissingNotice notice)
            throws Exception {
        var releaseTargetLane = new CompletableFuture<Void>();
        currentScenario = scenario;
        nextJoined = new CompletableFuture<>();
        nextJoinRelease = new CompletableFuture<>();
        nextCompleted = new CompletableFuture<>();
        firstPrefixTerminal = null;
        COMPLETION.set(new CompletableFuture<>());
        EVENTS.clear();
        ACCEPTED.set(null);
        ACCEPTED_STAGE.set(new CompletableFuture<>());
        PUSH_SUBMITTED.set(new CompletableFuture<>());
        PUSH_TERMINAL.set(new CompletableFuture<>());
        LEAVE_GATE.set(new CompletableFuture<>());
        LEAVE_ENTERED.set(new CompletableFuture<>());
        LEAVE_SUBMISSION_GATE.set(new CompletableFuture<>());
        LEAVE_SUBMISSION_ENTERED.set(new CompletableFuture<>());
        RESTORE_ENTERED.set(new CompletableFuture<>());
        RESTORE_GATE.set(CompletableFuture.completedFuture(null));
        SESSION_SEAL_COUNT.set(0);
        SECOND_SESSION_SEAL_SENT.set(new CompletableFuture<>());
        SECOND_SESSION_SEAL.set(null);
        SESSION_SEAL.set(null);
        var locationStore = new ZLinkInMemoryLocationRepository();
        var missingAuthority = new MissingAuthorityReadGate();
        var missingDeadline =
                notice != null && notice.controlsDeadline() ? new MissingDeadline() : null;
        Duration sourceRetention =
                switch (scenario) {
                    case NORMAL -> Duration.ofMillis(100);
                    // #1882: the default Message Follow retention; ActorLeft never arrives.
                    case RELOCATE_BEFORE_SOURCE_LEAVE -> Duration.ofSeconds(30);
                    default -> Duration.ofSeconds(3);
                };
        var targetOptions =
                options(
                        TARGET_RID,
                        "inproc://canonical-direct-target",
                        locationStore,
                        sourceRetention);
        var sourceOptions =
                options(
                        SOURCE_RID,
                        "inproc://canonical-direct-source",
                        locationStore,
                        sourceRetention);

        var targetNow = new AtomicReference<>(latePrepare == null ? Instant.now() : Instant.EPOCH);
        var atArrival = new ThreadLocal<Runnable>();
        var raceAtArrival = new AtomicReference<Runnable>();
        var beginPrepareReached = new CompletableFuture<Void>();
        var releaseAssembly = new CompletableFuture<Void>();
        var targetConstruction =
                new ZLinkFrameworkRuntimeTestAccess.Construction().spotTimerExecutor(scheduler);
        if (latePrepare != null) {
            InstantSource clock =
                    () -> {
                        Instant arrivedAt = targetNow.get();
                        Runnable race = atArrival.get();
                        if (race != null) race.run();
                        return arrivedAt;
                    };
            targetConstruction.spotActivationClock(clock.withZone(ZoneOffset.UTC));
        }
        try (var diagnostics = new JoinFailureDiagnostics();
                ZLinkFrameworkRuntime targetHost =
                        scheduler == null
                                ? ZLinkFrameworkRuntimeTestAccess.start(targetOptions)
                                : ZLinkFrameworkRuntimeTestAccess.startHostWithConstruction(
                                        targetOptions,
                                        new ZLinkJavaBackendAdapterFactory(),
                                        ZLinkHandlerActivator.reflection(),
                                        null,
                                        targetConstruction);
                ZLinkFrameworkRuntime sourceHost =
                        ZLinkFrameworkRuntimeTestAccess.start(sourceOptions);
                AutoCloseable releaseGates =
                        () -> {
                            nextJoinRelease.complete(null);
                            LEAVE_GATE.get().complete(null);
                            LEAVE_SUBMISSION_GATE.get().complete(null);
                            RESTORE_GATE.get().complete(null);
                            releaseAssembly.complete(null);
                            releaseTargetLane.complete(null);
                            PUSH_TERMINAL.get().complete(null);
                            missingAuthority.release.complete(null);
                        }) {
            awaitInitialFixedRidRetry(targetHost);
            awaitInitialFixedRidRetry(sourceHost);
            ZLinkSpotRuntime targetSpots =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(
                            targetHost);
            ZLinkSpotRuntime sourceSpots =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(
                            sourceHost);
            ZLinkActorRuntime targetActors =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.actors(
                            targetHost);
            ZLinkActorRuntime sourceActors =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.actors(
                            sourceHost);
            targetHost
                    .spotManager()
                    .getOrCreate(TARGET_SPOT_ID, SPOT_TYPE)
                    .submit()
                    .toCompletableFuture()
                    .get();
            if (scenario == Scenario.NEXT_DEFERRED_JOIN)
                targetHost
                        .spotManager()
                        .getOrCreate(NEXT_SPOT_ID, SPOT_TYPE)
                        .submit()
                        .toCompletableFuture()
                        .get();
            Object targetSpot = targetSpots.spotFor(TARGET_SPOT_ID);
            assertInstanceOf(
                    ZLinkActorCreateResult.Created.class,
                    sourceHost
                            .actorManager()
                            .create(ACTOR_ID, ACTOR_TYPE)
                            .submit()
                            .toCompletableFuture()
                            .get());

            var repository = new ZLinkProviderLocationRepository(locationStore);
            AtomicInteger targetCommits = new AtomicInteger();
            AtomicLong firstCommitNanos = new AtomicLong();
            ZLinkLocationRepository observed =
                    observed(repository, targetCommits, firstCommitNanos);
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
            ZLinkAuthoritySnapshot sourceAuthority =
                    assertInstanceOf(
                            ZLinkAuthoritySnapshot.class,
                            repository
                                    .read(ZLinkAuthorityKeyCodec.actor(ACTOR_ID), OPEN)
                                    .toCompletableFuture()
                                    .get());
            // A prior allocation can advance this Actor's counter without changing current
            // authority.
            var ownerCounter =
                    new ZLinkStoreKey("zlink:v12:authority-owner-counter\0actor\0" + ACTOR_ID);
            var currentCounter =
                    assertInstanceOf(
                            ZLinkStoreReadFound.class,
                            locationStore
                                    .read(ownerCounter, () -> false)
                                    .toCompletableFuture()
                                    .get());
            long nextOwnerGeneration = sourceAuthority.authorityOwnerGeneration() + 4;
            assertInstanceOf(
                    ZLinkStoreWriteApplied.class,
                    locationStore
                            .write(
                                    new ZLinkStoreWriteRequest(
                                            List.of(
                                                    new ZLinkStoreVersionCondition(
                                                            ownerCounter,
                                                            currentCounter.value().version())),
                                            List.of(
                                                    new ZLinkStorePut(
                                                            ownerCounter,
                                                            Long.toString(nextOwnerGeneration)
                                                                    .getBytes(
                                                                            StandardCharsets
                                                                                    .US_ASCII),
                                                            null))),
                                    () -> false)
                            .toCompletableFuture()
                            .get());

            if (scenario == Scenario.RELOCATE_BEFORE_SOURCE_LEAVE) {
                for (int index = 0; index < 3; index++) {
                    assertInstanceOf(
                            ZLinkActorCreateResult.Created.class,
                            sourceHost
                                    .actorManager()
                                    .create("source-inventory-" + index, ACTOR_TYPE)
                                    .submit()
                                    .toCompletableFuture()
                                    .get());
                }
            }

            var sourceRegistration = sourceOptions.registration().meshNodes().getFirst();
            var targetRegistration = targetOptions.registration().meshNodes().getFirst();
            var sourceAdapters =
                    new ZLinkRelocationAdapterRegistry(
                            sourceOptions.registration(), ZLinkHandlerActivator.reflection());
            var targetAdapters =
                    new ZLinkRelocationAdapterRegistry(
                            targetOptions.registration(), ZLinkHandlerActivator.reflection());
            verifyReadyFailureDiscardsUserSpotTimers(
                    targetActors, targetSpots, targetAdapters, targetSpot);
            EVENTS.clear();

            var link =
                    new CanonicalLink(
                            sourceDescriptor,
                            targetDescriptor,
                            sourceSpots,
                            sourceAuthority,
                            scenario,
                            atArrival,
                            raceAtArrival);
            var sourceSessionClient = new ZLinkSessionRelocationPeerClient(link.sourceNode());
            var targetSessionClient = new ZLinkSessionRelocationPeerClient(link.targetNode());
            var sourceBuilder =
                    new ZLinkStandaloneActorRelocationSourceBuilder(
                            MESH,
                            SOURCE_RID,
                            sourceDescriptor.lifecycleGeneration(),
                            observed,
                            systems.zlink.framework.testing.ZLinkDescriptorLeaseTestFixture
                                    .resolver(observed),
                            coordinator,
                            sourceSpots.actorSessions(),
                            sourceAdapters,
                            sourceRegistration.relocatableActorFactories(),
                            sourceSpots,
                            sourceSessionClient,
                            TIMEOUT);
            var targetBuilder =
                    new ZLinkStandaloneActorRelocationSourceBuilder(
                            MESH,
                            TARGET_RID,
                            targetDescriptor.lifecycleGeneration(),
                            observed,
                            systems.zlink.framework.testing.ZLinkDescriptorLeaseTestFixture
                                    .resolver(observed),
                            coordinator,
                            targetSpots.actorSessions(),
                            targetAdapters,
                            targetRegistration.relocatableActorFactories(),
                            targetSpots,
                            targetSessionClient,
                            TIMEOUT);
            var sourceJoin = new ZLinkActorJoinCanonicalAdapter(sourceActors, sourceSpots);
            var targetJoin = new ZLinkActorJoinCanonicalAdapter(targetActors, targetSpots);

            var targetBackend =
                    new RecordingTargetBackend(
                            TARGET_RID,
                            targetSpots.actorSessions(),
                            targetActors,
                            targetAdapters,
                            targetSpots);
            var endpoint =
                    new ZLinkUserSpotRetireTargetEndpoint(
                            TARGET_RID,
                            targetDescriptor.lifecycleGeneration(),
                            coordinator,
                            unusedSpotStaging(),
                            (kind, stableType) -> null,
                            (lane, queued) -> {
                                assertEquals("actor:" + ACTOR_ID, lane);
                                assertTrue(
                                        targetBackend.open.get(),
                                        "regular replay must begin only after admission opens");
                                String packet =
                                        ZLinkActorAcceptedJournal.decode(queued.payload())
                                                .header()
                                                .packetName();
                                if (scenario == Scenario.NEXT_DEFERRED_JOIN)
                                    return targetBackend
                                            .replay(
                                                    targetBackend.prepared,
                                                    null,
                                                    ZLinkActorAcceptedJournal.decode(
                                                            queued.payload()))
                                            .thenApply(ignored -> null);
                                EVENTS.add("replay:" + packet);
                                return CompletableFuture.completedFuture(null);
                            },
                            targetSessionClient,
                            TIMEOUT,
                            (prepared, cancellation) -> {
                                EVENTS.add("target.normalize");
                                return coordinator.normalizePublished(prepared, cancellation);
                            },
                            null,
                            null,
                            observed,
                            new ZLinkStandaloneActorRelocationStagingOwner(targetBackend),
                            targetJoin,
                            request -> new ZLinkMovingSessions(null, request));
            link.endpoint.set(endpoint);

            var sourceRepository =
                    scenario == Scenario.TARGET_AUTHORITY_MISSING
                            ? missingAuthority.wrap(observed)
                            : observed;
            var sourceMachine =
                    missingDeadline == null
                            ? new ZLinkCanonicalRelocationStateMachine(
                                    link.sourceNode(),
                                    MESH,
                                    sourceRegistration.entrySpotId(),
                                    sourceRepository,
                                    coordinator,
                                    ZLinkSpotRuntimeTestAccess.unusedRelocationTarget())
                            : new ZLinkCanonicalRelocationStateMachine(
                                    link.sourceNode(),
                                    MESH,
                                    sourceRegistration.entrySpotId(),
                                    sourceRepository,
                                    coordinator,
                                    ZLinkSpotRuntimeTestAccess.unusedRelocationTarget(),
                                    sourceSpots::scheduleRelocationCleanup,
                                    ZLinkRelocationPayloadTransfer.Options.defaults(),
                                    System::nanoTime,
                                    missingDeadline::schedule,
                                    () -> false,
                                    null,
                                    missingDeadline);
            var holdFirstPrepare = new AtomicBoolean(Boolean.FALSE.equals(latePrepare));
            ZLinkSpotRetireControl.TargetEndpoint observedEndpoint =
                    new ZLinkSpotRetireControl.TargetEndpoint() {
                        @Override
                        public ZLinkActorJoinCanonicalAdapter actorJoin() {
                            return targetJoin;
                        }

                        @Override
                        public CompletionStage<Boolean> beginPrepare(
                                UUID id,
                                Instant arrivedAt,
                                CompletionStage<Void> terminal,
                                Runnable superseded) {
                            boolean holdAssembly = holdFirstPrepare.getAndSet(false);
                            var begun = endpoint.beginPrepare(id, arrivedAt, terminal, superseded);
                            if (!holdAssembly) {
                                return begun;
                            }
                            return begun.thenCompose(
                                    claimed -> {
                                        beginPrepareReached.complete(null);
                                        return releaseAssembly.thenApply(ignored -> claimed);
                                    });
                        }

                        @Override
                        public CompletionStage<Void> endPrepare(
                                UUID id, CompletionStage<Void> terminal) {
                            return endpoint.endPrepare(id, terminal);
                        }

                        @Override
                        public CompletionStage<ZLinkSpotRetireControl.TargetProfile>
                                applyTargetProfile(
                                        ZLinkSpotRetireControl.TargetProfile targetProfile,
                                        java.util.function.Supplier<CompletionStage<Void>>
                                                awaitShell) {
                            try {
                                return endpoint.applyTargetProfile(targetProfile, awaitShell)
                                        .whenComplete(
                                                (profile, failure) -> {
                                                    if (failure == null) {
                                                        EVENTS.add(
                                                                "target.profile:"
                                                                        + profile
                                                                                .actorSpotGeneration()
                                                                        + ":"
                                                                        + profile.actorSpotKind());
                                                    } else {
                                                        EVENTS.add(
                                                                "target.profile.failed:" + failure);
                                                    }
                                                });
                            } catch (RuntimeException failure) {
                                EVENTS.add("target.profile.failed:" + failure);
                                throw failure;
                            }
                        }

                        @Override
                        public CompletionStage<Void> stage(
                                ZLinkSpotRetireControl.StageRequest request) {
                            return stage(request, null);
                        }

                        @Override
                        public CompletionStage<Void> stage(
                                ZLinkSpotRetireControl.StageRequest request,
                                ZLinkAggregateRelocationCoordinator.TargetIngressAuthority
                                        authority) {
                            link.targetRequest.set(request);
                            EVENTS.add("target.stage.enter");
                            return endpoint.stage(request, authority)
                                    .whenComplete(
                                            (ignored, failure) ->
                                                    EVENTS.add(
                                                            failure == null
                                                                    ? "target.stage.done"
                                                                    : "target.stage.failed:"
                                                                            + failure.getClass()
                                                                                    .getSimpleName()));
                        }

                        @Override
                        public ZLinkTargetRelocationReplies prepareCompletions(
                                ZLinkSpotRetireControl.StageRequest request,
                                List<WireRecord> verifiedBatch,
                                java.util.function.Consumer<Runnable> resubmit) {
                            return endpoint.prepareCompletions(request, verifiedBatch, resubmit);
                        }

                        @Override
                        public CompletionStage<Void> publish(
                                ZLinkSpotRetireControl.StageRequest request,
                                ZLinkTargetRelocationReplies completions) {
                            return endpoint.publish(request, completions)
                                    .whenComplete(
                                            (ignored, failure) -> {
                                                if (failure == null) {
                                                    link.targetCompletion.complete(null);
                                                } else {
                                                    link.targetCompletion.completeExceptionally(
                                                            failure);
                                                }
                                            });
                        }

                        @Override
                        public void requireReplayable(
                                ZLinkCanonicalRelocationProtocol.ObjectFence unit,
                                WireRecord frozenRecord) {
                            endpoint.requireReplayable(unit, frozenRecord);
                        }

                        @Override
                        public CompletionStage<Void> stageRelayedRecord(
                                ZLinkSpotRetireControl.StageRequest request,
                                WireRecord frozenRecord) {
                            return endpoint.stageRelayedRecord(request, frozenRecord);
                        }

                        @Override
                        public CompletionStage<Void> abort(
                                ZLinkSpotRetireControl.StageRequest request) {
                            return endpoint.abort(request);
                        }
                    };
            var targetMachine =
                    new ZLinkCanonicalRelocationStateMachine(
                            link.targetNode(),
                            MESH,
                            targetRegistration.entrySpotId(),
                            observed,
                            coordinator,
                            observedEndpoint);
            link.sourceMachine.set(sourceMachine);
            link.targetMachine.set(targetMachine);
            sourceJoin.register(
                    sourceRegistration.meshName(),
                    link.sourceNode(),
                    sourceBuilder,
                    sourceMachine,
                    sourceMachine.sourceClock());
            targetJoin.register(
                    targetRegistration.meshName(),
                    link.targetNode(),
                    targetBuilder,
                    targetMachine,
                    targetMachine.sourceClock());

            ZLinkActor sourceActor = sourceActors.localActor(ACTOR_ID).orElseThrow();
            ZLinkBackendActorRef sourceRef = sourceActors.currentRef(sourceActor);
            sourceActors
                    .bindNativeSession(
                            sourceActor,
                            bindingRecordSpotNode(sourceRef),
                            sourceRef,
                            SOURCE_RID,
                            SESSION_RID)
                    .toCompletableFuture()
                    .join();

            CompletableFuture<Void> activeTurn = new CompletableFuture<>();
            ZLinkSerialExecutionQueue sourceQueue =
                    sourceSpots
                            .actorSessions()
                            .actorRelocationLaneAsync(ACTOR_ID)
                            .toCompletableFuture()
                            .join();
            CompletionStage<Void> blocker = sourceQueue.enqueueLifecycleBarrier(() -> activeTurn);
            link.sourceQueue = sourceQueue;
            AtomicInteger released = new AtomicInteger();
            CompletionStage<Void> b1Accepted =
                    ZLinkSpotCloseCallAccess.enqueueRelocatable(
                            sourceQueue,
                            actorRecord("B1"),
                            () -> {
                                if ((scheduler != null
                                                && (raceExpiry
                                                        || delayTargetLane
                                                        || !Boolean.FALSE.equals(latePrepare)))
                                        || scenario == Scenario.SHUTDOWN_DURING_RESTORE
                                        || scenario == Scenario.SESSION_SEAL_DISCONNECT) {
                                    EVENTS.add("source.replay:B1");
                                    return CompletableFuture.completedFuture(null);
                                }
                                return fail("B1 must transfer instead of executing at source");
                            },
                            released::incrementAndGet,
                            null);

            UUID relocationId = UUID.randomUUID();
            ZLinkActorJoinOperationId operationId = new ZLinkActorJoinOperationId(0x1111L, 0x2222L);
            assertNotEquals(relocationId, new UUID(operationId.high(), operationId.low()));
            var preparationTimeout = latePrepare == null ? TIMEOUT : Duration.ofMillis(100);
            var preparationDeadline = targetNow.get().plus(preparationTimeout);
            var admission =
                    new ZLinkActorJoinRelocationPort.CanonicalAdmission(
                            relocationId,
                            ACTOR_ID,
                            ACTOR_TYPE,
                            sourceRef.generation(),
                            SOURCE_RID,
                            sourceDescriptor.lifecycleGeneration(),
                            sourceAuthority.authorityOwnerGeneration(),
                            sourceAuthority.ownerLeaseGeneration(),
                            TARGET_SPOT_ID,
                            targetSpotAuthority.objectGeneration(),
                            TARGET_RID,
                            targetDescriptor.lifecycleGeneration(),
                            targetSpotAuthority.authorityOwnerGeneration(),
                            targetDescriptor.leaseGeneration(),
                            targetSpot,
                            actor -> targetSpots.notifySpotActorJoined(targetSpot, actor),
                            "application/json",
                            new byte[0],
                            preparationDeadline);
            var permit =
                    new systems.zlink.framework.runtime.mesh.ZLinkActivationAdmission(1)
                            .acquire("test");
            targetJoin.admitCanonical(admission, permit);
            permit.closeIfUntransferred();
            var expiry = scheduler == null ? null : scheduler.due.remove();
            var expiryRace = raceExpiry ? new FutureTask<Void>(expiry, null) : null;
            ZLinkStateLane prepareLane = targetJoin.preparationLane();
            if (raceExpiry) {
                targetNow.set(preparationDeadline.minusNanos(1));
                raceAtArrival.set(
                        () -> {
                            targetNow.set(preparationDeadline);
                            raceExpirySubmission(prepareLane, expiryRace);
                        });
            }
            var expired = new CompletableFuture<Void>();
            var captureStarted = new CompletableFuture<Void>();
            var finishCapture = new CompletableFuture<Void>();
            if (expiry != null && !Boolean.FALSE.equals(latePrepare)) {
                if (latePrepare == null) {
                    assertEquals(
                            ZLinkActorJoinPrewarmRegistry.IngressRoute.PARKED,
                            targetJoin.routeIngress(
                                    ACTOR_ID,
                                    sourceRef.generation(),
                                    () ->
                                            new ZLinkActorJoinPrewarmRegistry.ParkedMessage(
                                                    ZLinkCanonicalRelocationProtocolTest
                                                            .opaqueJournal(new byte[0]),
                                                    ignored -> fail("parked ingress replied"),
                                                    failure -> expired.complete(null))));
                }
                ((TrackingActor) sourceActor).captureGate =
                        () -> {
                            captureStarted.complete(null);
                            return finishCapture;
                        };
            }
            byte[] missingRecoveryRoot =
                    ZLinkCanonicalActorRelocationEnvelope.encode(
                            relocationId,
                            ACTOR_ID,
                            sourceRef.generation(),
                            sourceAuthority.authorityOwnerGeneration(),
                            true,
                            new byte[] {7, 2, 6},
                            List.of());
            var missingRecoveryRequest =
                    new ZLinkSpotRetireControl.StageRequest(
                            new ZLinkSpotRetireControl.Fence(relocationId, 1),
                            SOURCE_RID,
                            sourceDescriptor.lifecycleGeneration(),
                            sourceAuthority.ownerId(),
                            sourceAuthority.ownerLeaseGeneration(),
                            TARGET_RID,
                            targetDescriptor.lifecycleGeneration(),
                            targetDescriptor.ownerId(),
                            targetDescriptor.leaseGeneration(),
                            MESH,
                            TARGET_SPOT_ID,
                            ACTOR_TYPE,
                            false,
                            true,
                            ZLinkRelocationStreamFixture.receive(missingRecoveryRoot),
                            List.of(
                                    new ZLinkSpotRetireControl.ParticipantFence(
                                            ZLinkAuthorityKeyCodec.actor(ACTOR_ID),
                                            systems.zlink.framework.locations
                                                    .ZLinkPlacementObjectKind.ACTOR
                                                    .value(),
                                            ACTOR_ID,
                                            ACTOR_TYPE,
                                            true,
                                            sourceRef.generation(),
                                            sourceAuthority.authorityOwnerGeneration())),
                            List.of());
            var missing =
                    assertThrows(
                            systems.zlink.framework.errors.ZLinkFrameworkException.class,
                            () -> targetJoin.claimRecovery(missingRecoveryRequest));
            assertEquals(
                    systems.zlink.framework.errors.ZLinkFrameworkErrorKind.DATA_LOST,
                    missing.kind());
            assertTrue(missing.getMessage().contains("missing Join saved work"));
            assertFalse(
                    targetJoin.claimRecovery(
                            new ZLinkSpotRetireControl.StageRequest(
                                    new ZLinkSpotRetireControl.Fence(UUID.randomUUID(), 1),
                                    missingRecoveryRequest.sourceNodeRid(),
                                    missingRecoveryRequest.sourceNodeGeneration(),
                                    missingRecoveryRequest.sourceOwnerId(),
                                    missingRecoveryRequest.sourceOwnerLeaseGeneration(),
                                    missingRecoveryRequest.targetNodeRid(),
                                    missingRecoveryRequest.targetNodeGeneration(),
                                    missingRecoveryRequest.targetOwnerId(),
                                    missingRecoveryRequest.targetOwnerLeaseGeneration(),
                                    missingRecoveryRequest.meshName(),
                                    missingRecoveryRequest.spotId(),
                                    missingRecoveryRequest.stableType(),
                                    missingRecoveryRequest.instanceSpot(),
                                    missingRecoveryRequest.restoreSpotSnapshot(),
                                    ZLinkRelocationStreamFixture.receive(
                                            missingRecoveryRequest.relocationPayload()),
                                    missingRecoveryRequest.participants(),
                                    missingRecoveryRequest.sessionRoutes())),
                    "ordinary relocation without a command-28 admission must stay generic");
            var goal =
                    new ZLinkActorJoinRelocationPort.Goal(
                            relocationId,
                            operationId,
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

            link.readyHook.set(
                    () -> {
                        CompletionStage<Void> b2 =
                                ZLinkSpotCloseCallAccess.enqueueRelocatable(
                                        sourceQueue,
                                        actorRecord("B2"),
                                        () ->
                                                fail(
                                                        "B2 must transfer instead of executing at"
                                                                + " source"),
                                        released::incrementAndGet,
                                        null);
                        link.b2Accepted.set(b2);
                        injectD1(endpoint, sourceDescriptor, targetDescriptor, sourceAuthority);
                    });
            if (scenario == Scenario.SHUTDOWN_DURING_RESTORE) {
                RESTORE_ENTERED.set(new CompletableFuture<>());
                RESTORE_GATE.set(new CompletableFuture<>());
            }
            CompletableFuture<ZLinkActorJoinRelocationPort.Submission> moved =
                    sourceJoin
                            .relocate(
                                    goal,
                                    scenario == Scenario.TARGET_AUTHORITY_MISSING
                                            ? Duration.ofSeconds(3)
                                            : TIMEOUT)
                            .thenCompose(
                                    submission ->
                                            scenario == Scenario.TARGET_AUTHORITY_MISSING
                                                    ? CompletableFuture.completedFuture(submission)
                                                    : submission
                                                            .sourceCleanup()
                                                            .thenApply(ignored -> submission))
                            .toCompletableFuture();
            assertFalse(moved.isDone(), "the source turn boundary must own capture admission");
            if (delayTargetLane) {
                targetNow.set(preparationDeadline.minusNanos(1));
                var occupied = new CompletableFuture<Void>();
                assertTrue(
                        prepareLane.tryPost(
                                () -> {
                                    occupied.complete(null);
                                    return releaseTargetLane;
                                }));
                occupied.get(4, TimeUnit.SECONDS);
            }
            activeTurn.complete(null);
            blocker.toCompletableFuture().get(1, TimeUnit.SECONDS);
            if (scenario == Scenario.SESSION_SEAL_DISCONNECT) {
                SECOND_SESSION_SEAL_SENT.get().get(4, TimeUnit.SECONDS);
                var pendingSeal = SECOND_SESSION_SEAL.get();
                assertNotNull(pendingSeal);
                assertFalse(pendingSeal.isDone());
                long chunksBeforeFailure = EVENTS.stream().filter("canonical.data"::equals).count();
                pendingSeal.completeExceptionally(new IllegalStateException("peer disconnected"));
                assertThrows(
                        java.util.concurrent.ExecutionException.class,
                        () -> moved.get(4, TimeUnit.SECONDS));
                b1Accepted.toCompletableFuture().get(4, TimeUnit.SECONDS);
                assertEquals(
                        chunksBeforeFailure,
                        EVENTS.stream().filter("canonical.data"::equals).count());
                assertTrue(EVENTS.contains("source.replay:B1"));
                assertTrue(EVENTS.contains("source.queue.restored"));
                assertBefore("source.queue.restored", "command44.abort");
                assertFalse(EVENTS.contains("canonical.cutover"));
                assertFalse(EVENTS.contains("target.open"));
                assertEquals(0, targetCommits.get());
                return;
            }
            if (expiry != null && !Boolean.FALSE.equals(latePrepare)) {
                try {
                    captureStarted.get(4, TimeUnit.SECONDS);
                    if (Boolean.TRUE.equals(latePrepare)) {
                        targetNow.set(preparationDeadline.plusNanos(1));
                        assertTrue(targetJoin.findPrewarm(relocationId).isPresent());
                        PUSH_TERMINAL.get().complete(null);
                    } else {
                        expiry.run();
                        expired.get(4, TimeUnit.SECONDS);
                    }
                } finally {
                    finishCapture.complete(null);
                }
                var failure =
                        assertThrows(
                                java.util.concurrent.ExecutionException.class,
                                () -> moved.get(4, TimeUnit.SECONDS));
                b1Accepted.toCompletableFuture().get(4, TimeUnit.SECONDS);
                assertEquals(
                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                        assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
                assertEquals(1, EVENTS.stream().filter("source.replay:B1"::equals).count());
                assertEquals(0, targetCommits.get());
                assertFalse(EVENTS.contains("target.stage.enter"));
                assertEquals(0, EVENTS.stream().filter("target.restore"::equals).count());
                assertTrue(EVENTS.contains("canonical.prepare"));
                return;
            }
            if (delayTargetLane) {
                try {
                    long stop = System.nanoTime() + TimeUnit.SECONDS.toNanos(4);
                    while ((!EVENTS.contains("canonical.prepare")
                                    || ZLinkStateLaneTestAccess.queuedTurnCount(prepareLane) == 0)
                            && System.nanoTime() < stop) {
                        LockSupport.parkNanos(TimeUnit.MICROSECONDS.toNanos(100));
                    }
                    assertTrue(EVENTS.contains("canonical.prepare"));
                    assertTrue(ZLinkStateLaneTestAccess.queuedTurnCount(prepareLane) > 0);
                    targetNow.set(preparationDeadline);
                    expiry.run();
                } finally {
                    releaseTargetLane.complete(null);
                }
                CompletableFuture.anyOf(beginPrepareReached, moved).get(4, TimeUnit.SECONDS);
                assertTrue(beginPrepareReached.isDone(), "PREPARE must take over before expiry");
                if (targetJoin.findPrewarm(relocationId).isEmpty()) {
                    releaseAssembly.complete(null);
                    PUSH_TERMINAL.get().complete(null);
                    moved.get(4, TimeUnit.SECONDS);
                    fail("PREPARE completed after losing its preparation");
                }
                releaseAssembly.complete(null);
            }
            if (Boolean.FALSE.equals(latePrepare) && !delayTargetLane) {
                if (raceExpiry) {
                    CompletableFuture.anyOf(beginPrepareReached, moved).get(4, TimeUnit.SECONDS);
                    expiryRace.get(4, TimeUnit.SECONDS);
                    if (targetJoin.findPrewarm(relocationId).isEmpty()) {
                        // Let recovery report the lost preparation to the source.
                        releaseAssembly.complete(null);
                        PUSH_TERMINAL.get().complete(null);
                        moved.get(4, TimeUnit.SECONDS);
                        fail("PREPARE completed after losing its preparation");
                    }
                } else {
                    beginPrepareReached.get(4, TimeUnit.SECONDS);
                    targetNow.set(preparationDeadline.plusNanos(1));
                    expiry.run();
                    assertTrue(targetJoin.findPrewarm(relocationId).isPresent());
                    var lateResult = link.prepareLateAttempt().get(4, TimeUnit.SECONDS);
                    assertAll(
                            () ->
                                    assertEquals(
                                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                                            lateResult,
                                            "a PREPARE received after expiry must fail at"
                                                    + " admission"),
                            () ->
                                    assertTrue(
                                            targetJoin.findPrewarm(relocationId).isPresent(),
                                            "a rejected attempt must preserve the first"
                                                    + " preparation"));
                }
                assertTrue(targetJoin.findPrewarm(relocationId).isPresent());
                assertFalse(EVENTS.contains("target.stage.enter"));
                releaseAssembly.complete(null);
            }
            if (scenario == Scenario.SHUTDOWN_DURING_RESTORE) {
                RESTORE_ENTERED.get().get(4, TimeUnit.SECONDS);
                var terminal = targetMachine.sealAcceptedTargetRelocations().toCompletableFuture();
                assertFalse(
                        terminal.isDone(), "accepted Restore must finish before terminal cleanup");
                assertFalse(EVENTS.contains("target.discard"));
                RESTORE_GATE.get().complete(null);
                terminal.get(4, TimeUnit.SECONDS);
                assertEquals(1, EVENTS.stream().filter("target.discard"::equals).count());
                assertTrue(targetJoin.findPrewarm(relocationId).isEmpty());
                targetSpots.awaitDrainBarrier().toCompletableFuture().get(4, TimeUnit.SECONDS);
                moved.handle((ignored, failure) -> null).get(4, TimeUnit.SECONDS);
                b1Accepted.toCompletableFuture().get(4, TimeUnit.SECONDS);
                assertEquals(1, EVENTS.stream().filter("command44.abort"::equals).count());
                assertEquals(1, EVENTS.stream().filter("source.replay:B1"::equals).count());
                // Relocation flow section 4.4 requires queue restoration before abort.
                // Application handler execution has its own execution gate.
                assertBefore("source.queue.restored", "command44.abort");
                assertEquals(0, targetCommits.get());
                assertFalse(EVENTS.contains("target.open"));
                assertEquals(0, sourceJoin.sourceAttemptCountForTest());
                var targetShutdown = targetHost.shutdown(TIMEOUT).toCompletableFuture();
                var sourceShutdown = sourceHost.shutdown(TIMEOUT).toCompletableFuture();
                assertEquals(
                        systems.zlink.framework.runtime.host.ZLinkFrameworkTerminationOutcome
                                .STOPPED,
                        targetShutdown.get(7, TimeUnit.SECONDS).outcome());
                assertEquals(
                        systems.zlink.framework.runtime.host.ZLinkFrameworkTerminationOutcome
                                .STOPPED,
                        sourceShutdown.get(7, TimeUnit.SECONDS).outcome(),
                        "source events: " + EVENTS);
                return;
            }
            if (scenario == Scenario.TARGET_AUTHORITY_MISSING) {
                assertInstanceOf(
                        ZLinkActorJoinCompletion.Accepted.class,
                        COMPLETION.get().get(4, TimeUnit.SECONDS));
                PUSH_SUBMITTED.get().get(4, TimeUnit.SECONDS);
                PUSH_TERMINAL.get().complete(null);
                targetSpots.awaitDrainBarrier().toCompletableFuture().get(4, TimeUnit.SECONDS);
                try (var empty = Message.from(new byte[0])) {
                    targetActors
                            .joinLocalActor(
                                    targetActors.localActor(ACTOR_ID).orElseThrow(),
                                    targetRegistration.entrySpotId(),
                                    empty)
                            .toCompletableFuture()
                            .get(4, TimeUnit.SECONDS);
                }
                assertTrue(
                        targetHost
                                .actorManager()
                                .destroy(
                                        targetHost
                                                .actorDirectory()
                                                .find(ACTOR_ID)
                                                .toCompletableFuture()
                                                .get(4, TimeUnit.SECONDS)
                                                .orElseThrow())
                                .toCompletableFuture()
                                .get(4, TimeUnit.SECONDS));
                systems.zlink.framework.runtime.actors.ZLinkActorRuntimeTestAccess.awaitTeardown(
                                targetActors, ACTOR_ID)
                        .toCompletableFuture()
                        .get(4, TimeUnit.SECONDS);
                assertTrue(EVENTS.contains("client.unbound"));
                assertFalse(EVENTS.contains("client.closed"));
                assertInstanceOf(
                        ZLinkAuthorityMissing.class,
                        repository
                                .read(ZLinkAuthorityKeyCodec.actor(ACTOR_ID), OPEN)
                                .toCompletableFuture()
                                .get(4, TimeUnit.SECONDS));
                missingAuthority.started.get(4, TimeUnit.SECONDS);
                long senderGeneration = targetDescriptor.lifecycleGeneration();
                CompletionStage<Void> duplicateNotice = null;
                if (notice == MissingNotice.BEFORE_MISSING) {
                    duplicateNotice = link.submitMissingNotice(notice, senderGeneration);
                }
                if (notice == MissingNotice.NO_SOURCE_LIFECYCLE) {
                    sourceSpots.setLocationLifecycle(null);
                }
                missingAuthority.release.complete(null);
                var handoff = moved.get(4, TimeUnit.SECONDS);
                var sourceCleanup = handoff.sourceCleanup().toCompletableFuture();
                if (notice != null && notice.sendAfterMissing()) {
                    duplicateNotice = link.submitMissingNotice(notice, senderGeneration);
                }
                if (notice == MissingNotice.STOP) {
                    sourceMachine.stopAt(ZLinkDrainDeadline.after(Duration.ZERO));
                }
                if (missingDeadline != null) {
                    missingDeadline.expire(sourceCleanup);
                }
                if (notice == MissingNotice.BEFORE_MISSING
                        || notice == MissingNotice.AFTER_MISSING) {
                    sourceCleanup.get(4, TimeUnit.SECONDS);
                    LEAVE_ENTERED.get().get(4, TimeUnit.SECONDS);
                    assertNotNull(duplicateNotice);
                    assertFalse(
                            duplicateNotice.toCompletableFuture().isDone(),
                            "duplicate notice must observe the running leave");
                    LEAVE_GATE.get().complete(null);
                    duplicateNotice.toCompletableFuture().get(4, TimeUnit.SECONDS);
                    link.leftCompletion.get().toCompletableFuture().get(4, TimeUnit.SECONDS);
                    assertEquals(1, EVENTS.stream().filter("source.leave"::equals).count());
                    assertFalse(sourceActors.localActor(ACTOR_ID).isPresent());
                    assertFalse(sourceActors.hasMessageFollowSource(ACTOR_ID));
                } else {
                    var cleanupFailure =
                            assertThrows(
                                    java.util.concurrent.ExecutionException.class,
                                    () ->
                                            sourceCleanup.get(
                                                    notice == MissingNotice.NO_SOURCE_LIFECYCLE
                                                            ? 1
                                                            : 4,
                                                    TimeUnit.SECONDS));
                    if (notice == MissingNotice.STOP) {
                        assertInstanceOf(
                                ZLinkAuthorityUnsettledAtStopException.class,
                                cleanupFailure.getCause());
                    } else {
                        assertEquals(
                                ZLinkFrameworkErrorKind.UNAVAILABLE,
                                assertInstanceOf(
                                                ZLinkFrameworkException.class,
                                                cleanupFailure.getCause())
                                        .kind());
                    }
                    if (notice == MissingNotice.AFTER_DEADLINE
                            || notice == MissingNotice.STOP
                            || notice == MissingNotice.NO_SOURCE_LIFECYCLE) {
                        link.submitMissingNotice(notice, senderGeneration)
                                .toCompletableFuture()
                                .get(4, TimeUnit.SECONDS);
                    }
                    assertEquals(0, EVENTS.stream().filter("source.leave"::equals).count());
                }
                assertEquals(1, missingAuthority.reads.get(), "Missing must end authority reads");
                assertEquals(0, sourceJoin.sourceAttemptCountForTest());
                assertEquals(1, EVENTS.stream().filter("target.completion"::equals).count());
                assertEquals(1, targetCommits.get());
                return;
            }
            if (scenario == Scenario.BINDING_ABSENT) {
                //  Session-Actor binding §8.3: the Session owner reported that the binding
                //  is already gone, so the Actor moves without a Session binding.
                var submission = moved.get(5, TimeUnit.SECONDS);
                assertEquals(TARGET_RID, submission.targetActor().nodeRid());
                link.targetCompletion.get(4, TimeUnit.SECONDS);
                assertEquals(1, EVENTS.stream().filter("command42"::equals).count());
                assertBoundSessionOwnerSealed();
                assertTrue(
                        ZLinkRelocationStreamFixture.decode(
                                        link.targetRequest.get().relocationPayload())
                                .sessionBindings()
                                .isEmpty(),
                        "a bindingAbsent participant has no envelope Session binding");
                assertTrue(link.targetRequest.get().sessionRoutes().isEmpty());
                assertFalse(EVENTS.contains("command44"), "no command 44 for bindingAbsent");
                assertFalse(EVENTS.contains("command44.abort"));
                assertEquals(1, targetCommits.get());
                return;
            }
            if (scenario == Scenario.COMPLETION_FAILURE) {
                var accepted =
                        assertInstanceOf(
                                ZLinkActorJoinCompletion.Accepted.class,
                                COMPLETION.get().get(4, TimeUnit.SECONDS));
                assertEquals(operationId, accepted.operationId());
                PUSH_TERMINAL.get().complete(null);
                link.targetCompletion.get(4, TimeUnit.SECONDS);
                assertEquals(TARGET_RID, moved.get(4, TimeUnit.SECONDS).targetActor().nodeRid());
                assertEquals(1, targetCommits.get());
                assertEquals(1, EVENTS.stream().filter("target.completion"::equals).count());
                assertBefore("command44", "target.joined");
                assertBefore("command44", "target.completion");
                assertBefore("command44", "target.open");
                ZLinkTelemetryTestFence.awaitIdle();
                assertTrue(
                        diagnostics.errors.stream()
                                .anyMatch(
                                        message ->
                                                message.contains("packet=OnJoinCompleted")
                                                        && message.contains("action=drop")
                                                        && message.contains(
                                                                "injected completion callback"
                                                                        + " failure")),
                        diagnostics.errors.toString());
                return;
            }
            if (scenario.joinedFailure() != null) {
                var accepted =
                        assertInstanceOf(
                                ZLinkActorJoinCompletion.Accepted.class,
                                COMPLETION.get().get(4, TimeUnit.SECONDS));
                assertEquals(operationId, accepted.operationId());
                ZLinkTelemetryTestFence.awaitIdle();
                assertTrue(
                        diagnostics.errors.stream()
                                .anyMatch(
                                        message ->
                                                message.contains(
                                                                "injected target joined"
                                                                        + " failure")
                                                        && message.contains(
                                                                scenario.joinedFailure()
                                                                                instanceof
                                                                                ZLinkFrameworkException
                                                                        ? "ZLinkFrameworkException"
                                                                        : "IllegalStateException")),
                        diagnostics.errors.toString());
                PUSH_TERMINAL.get().complete(null);
                link.targetCompletion.get(4, TimeUnit.SECONDS);
                assertEquals(TARGET_RID, moved.get(4, TimeUnit.SECONDS).targetActor().nodeRid());
                assertEquals(1, targetCommits.get(), "postcommit failure must preserve authority");
                assertEquals(1, EVENTS.stream().filter("target.completion"::equals).count());
                assertBefore("command44", "target.joined");
                assertBefore("command44", "target.completion");
                assertBefore("command44", "target.open");
                return;
            }
            if (scenario.leaveMode() == LeaveMode.PENDING) {
                LEAVE_SUBMISSION_ENTERED.get().get(4, TimeUnit.SECONDS);
                assertTrue(EVENTS.contains("target.joined"));
                assertFalse(
                        LEAVE_SUBMISSION_GATE.get().isDone(),
                        "source leave acceptance must remain pending until after target Accepted");
                PUSH_TERMINAL.get().complete(null);
                var accepted =
                        assertInstanceOf(
                                ZLinkActorJoinCompletion.Accepted.class,
                                COMPLETION.get().get(4, TimeUnit.SECONDS));
                assertEquals(operationId, accepted.operationId());
                assertEquals(1, EVENTS.stream().filter("leave.submit"::equals).count());
                assertEquals(1, EVENTS.stream().filter("target.completion"::equals).count());
                if (scenario == Scenario.SOURCE_LEAVE_PENDING_FAILURE) {
                    assertTrue(
                            LEAVE_SUBMISSION_GATE
                                    .get()
                                    .completeExceptionally(
                                            new IllegalStateException(
                                                    "injected source leave connection failure")));
                    String warning = diagnostics.sourceLeaveWarning.get(4, TimeUnit.SECONDS);
                    assertTrue(warning.contains("injected source leave connection failure"));
                    assertEquals(1, diagnostics.sourceLeaveWarnings.size());
                } else {
                    assertTrue(LEAVE_SUBMISSION_GATE.get().complete(null));
                    assertEquals(0, diagnostics.sourceLeaveWarnings.size());
                }
            }

            PUSH_SUBMITTED.get().get(4, TimeUnit.SECONDS);
            if (scenario.leaveMode() != LeaveMode.PENDING) {
                assertFalse(
                        link.targetCompletion.isDone(),
                        "target publication must wait for the client push terminal");
                PUSH_TERMINAL.get().complete(null);
            }

            ZLinkActorJoinRelocationPort.Submission submission;
            try {
                submission = moved.get(5, TimeUnit.SECONDS);
            } catch (java.util.concurrent.TimeoutException timeout) {
                fail("canonical Join stalled: " + EVENTS, timeout);
                return;
            }
            assertEquals(TARGET_RID, submission.targetActor().nodeRid());
            assertBoundSessionOwnerSealed();
            if (scenario == Scenario.RELOCATE_BEFORE_SOURCE_LEAVE) {
                verifyCommittedActorLeftSourceInventory(sourceHost, sourceActors);
                verifyDuplicateLeftPreservesRefreshedFollow(sourceActors, sourceRef, link);
                return;
            }
            assertEquals(
                    nextOwnerGeneration,
                    link.lastLeft.currentAuthorityOwnerGeneration(),
                    "command 29 must preserve the Store-issued owner generation");
            var savedWork =
                    ZLinkRelocationStreamFixture.decode(
                                    link.targetRequest.get().relocationPayload())
                            .savedWork();
            assertEquals(
                    List.of(3L, 4L),
                    savedWork.stream().map(value -> value.sequence()).toList(),
                    "captured journal sequence must remain unshifted before the Join attachment");
            assertTrue(
                    savedWork.getLast().joinRecovery() != null,
                    "Join attachment must append after the captured journal");
            assertEquals(
                    List.of(3L),
                    ZLinkCanonicalActorRelocationEnvelope.decode(
                                    ZLinkRelocationStreamFixture.decode(
                                            link.targetRequest.get().relocationPayload()),
                                    relocationId,
                                    ACTOR_ID,
                                    true)
                            .journal()
                            .stream()
                            .map(ZLinkQueuedWireRecord::sequence)
                            .toList(),
                    "envelope decode must return the unshifted journal sequence");
            var recovery =
                    ZLinkActorJoinRecoveryCodec.decodeFromEnvelope(
                                    ZLinkRelocationStreamFixture.decode(
                                            link.targetRequest.get().relocationPayload()))
                            .orElseThrow();
            assertEquals(relocationId, recovery.relocationId());
            assertEquals(
                    new systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec()
                            .decode(sourceAuthority.payload())
                            .orElseThrow()
                            .currentSpotId(),
                    recovery.sourceSpotId(),
                    "Join saved work SourceSpotId must come from the Store authority snapshot");
            assertEquals(operationId, recovery.operationId());
            assertArrayEquals(new byte[] {9, 4}, recovery.reply());
            assertEquals(operationId, ACCEPTED_STAGE.get().get(4, TimeUnit.SECONDS));
            assertEquals(operationId, ACCEPTED.get());
            assertFalse(
                    LEAVE_GATE.get().isDone(),
                    "source OnLeave completion must not gate target Accepted");
            if (scenario.leaveMode() == LeaveMode.DELIVER) {
                assertNotNull(
                        link.leftCompletion.get(),
                        "command 29 must start the source handler without an ACK");
            } else {
                assertNull(
                        link.leftCompletion.get(),
                        "source handler execution must not be required for Accepted");
                assertFalse(EVENTS.contains("leave.handler"));
            }
            assertEquals(
                    1, targetCommits.get(), "only the target canonical owner may commit authority");
            link.targetCompletion.get(4, TimeUnit.SECONDS);
            if (Boolean.FALSE.equals(latePrepare)) {
                assertEquals(1, EVENTS.stream().filter("target.restore"::equals).count());
                assertEquals(
                        preparationTimeout.toNanos(),
                        assertInstanceOf(ScheduledFuture.class, expiry)
                                .getDelay(TimeUnit.NANOSECONDS));
            }
            assertBefore("target.normalize", "target.accepted");
            if (scenario.leaveMode() == LeaveMode.PENDING) {
                assertInstanceOf(
                        ZLinkActorJoinCompletion.Accepted.class, COMPLETION.get().getNow(null));
                assertEquals(1, EVENTS.stream().filter("target.completion"::equals).count());
                assertEquals(
                        scenario == Scenario.SOURCE_LEAVE_PENDING_FAILURE ? 1 : 0,
                        diagnostics.sourceLeaveWarnings.size());
            }
            if (scenario == Scenario.NEXT_DEFERRED_JOIN) {
                nextJoined.get(4, TimeUnit.SECONDS);
                assertNotNull(firstPrefixTerminal);
                assertTrue(
                        firstPrefixTerminal.isDone(), "Defer starts after the B1 handler terminal");
                assertFalse(EVENTS.contains("replay:B2"));
                assertFalse(EVENTS.contains("replay:D1"));
                assertTrue(
                        EVENTS.contains("command44"),
                        "previous move must finish while P1 waits for its new Join");
                nextJoinRelease.complete(null);
                nextCompleted.get(4, TimeUnit.SECONDS);
            }
            targetActors
                    .actorRelocationLaneAsync(ACTOR_ID)
                    .thenCompose(ZLinkSerialExecutionQueue::awaitQuiescence)
                    .toCompletableFuture()
                    .get(4, TimeUnit.SECONDS);
            assertEquals(
                    List.of("B1", "B2", "D1"),
                    EVENTS.stream()
                            .filter(value -> value.startsWith("replay:"))
                            .map(value -> value.substring("replay:".length()))
                            .toList());
            assertBefore("target.joined", "leave.submit");
            assertBefore("leave.submit", "target.accepted");
            assertBefore("target.accepted", "client.push.submitted");
            assertBefore("target.accepted", "target.open");
            assertBefore("target.open", "replay:B1");
            assertBefore("prefix.admitted", "target.joined");
            assertBefore("prefix.admitted", "target.open");
            assertBefore("prefix.admitted", "command44");
            assertBefore("command44", "target.joined");
            assertBefore("command44", "client.push.submitted");
            assertBefore("command44", "client.push.terminal");
            link.checkCanonicalBindingRetries().toCompletableFuture().get(1, TimeUnit.SECONDS);
            assertTrue(EVENTS.contains("route.duplicate.noop"));
            assertTrue(EVENTS.contains("route.changed.conflict"));
            assertEquals(2, released.get());
            b1Accepted.toCompletableFuture().get(1, TimeUnit.SECONDS);
            link.b2Accepted.get().toCompletableFuture().get(1, TimeUnit.SECONDS);

            byte[] cutover = link.cutover.get();
            assertNotNull(cutover);
            ZLinkCanonicalRelocationProtocolTest.applyControl(
                            targetMachine,
                            SOURCE_RID,
                            ServiceRecord.RELOCATION_CUTOVER_FIELD_NUMBER,
                            cutover)
                    .toCompletableFuture()
                    .get(1, TimeUnit.SECONDS);
            ZLinkCanonicalRelocationProtocolTest.applyControl(
                            targetMachine,
                            SOURCE_RID,
                            ServiceRecord.RELOCATION_CUTOVER_FIELD_NUMBER,
                            cutover)
                    .toCompletableFuture()
                    .get(1, TimeUnit.SECONDS);
            assertEquals(1, targetCommits.get(), "late and duplicate CUTOVER must mutate nothing");

            if (scenario.leaveMode() != LeaveMode.DELIVER) {
                link.submitDuplicateLeft();
            }
            link.submitDuplicateLeft();
            assertEquals(
                    2,
                    EVENTS.stream().filter("leave.handler"::equals).count(),
                    "the duplicate command 29 reaches the handler and is a no-op");
            LEAVE_ENTERED.get().get(4, TimeUnit.SECONDS);
            if (scenario == Scenario.NORMAL) {
                long deadline = System.nanoTime() + TIMEOUT.toNanos();
                while (sourceJoin.sourceAttemptCountForTest() != 0
                        && System.nanoTime() - deadline < 0) {
                    TimeUnit.MILLISECONDS.sleep(10);
                }
                assertEquals(
                        0,
                        sourceJoin.sourceAttemptCountForTest(),
                        "Message Follow retention must bound the source attempt even "
                                + "while OnLeave remains pending");
            }
            assertEquals(
                    1,
                    EVENTS.stream().filter("source.leave"::equals).count(),
                    "retention cleanup must not duplicate claimed OnLeave");
            LEAVE_GATE.get().complete(null);
            link.leftCompletion.get().toCompletableFuture().get(3, TimeUnit.SECONDS);
            assertEquals(1, EVENTS.stream().filter("source.leave"::equals).count());
            assertTrue(sourceActors.localActor(ACTOR_ID).isEmpty());
            assertEquals(0, sourceJoin.sourceAttemptCountForTest());
        }
    }

    private static void awaitInitialFixedRidRetry(ZLinkFrameworkRuntime runtime) throws Exception {
        ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime).toCompletableFuture().get();
        assertTrue(
                ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)
                        .toCompletableFuture()
                        .get());
    }

    private static final class JoinFailureDiagnostics extends java.util.logging.Handler
            implements AutoCloseable {
        private final java.util.logging.Logger logger =
                java.util.logging.Logger.getLogger(
                        "systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer");
        private final java.util.logging.Logger sourceLeaveLogger =
                java.util.logging.Logger.getLogger(ZLinkActorJoinCanonicalAdapter.class.getName());
        final List<String> errors = new CopyOnWriteArrayList<>();
        final List<String> sourceLeaveWarnings = new CopyOnWriteArrayList<>();
        final CompletableFuture<String> sourceLeaveWarning = new CompletableFuture<>();

        JoinFailureDiagnostics() {
            ZLinkTelemetryTestFence.awaitIdle();
            logger.addHandler(this);
            sourceLeaveLogger.addHandler(this);
        }

        @Override
        public void publish(java.util.logging.LogRecord record) {
            String message = record.getMessage();
            if (message.startsWith("Actor Join source leave submission failed: ")) {
                sourceLeaveWarnings.add(message);
                sourceLeaveWarning.complete(message);
            } else {
                errors.add(message);
            }
        }

        @Override
        public void flush() {}

        @Override
        public void close() {
            ZLinkTelemetryTestFence.awaitIdle();
            logger.removeHandler(this);
            sourceLeaveLogger.removeHandler(this);
        }
    }

    private static void verifyDuplicateLeftPreservesRefreshedFollow(
            ZLinkActorRuntime actors, ZLinkBackendActorRef sourceRef, CanonicalLink link)
            throws Exception {
        var source =
                systems.zlink.framework.runtime.actors.ZLinkActorRuntimeTestAccess
                        .messageFollowSourceRoute(actors, ACTOR_ID);
        link.submitDuplicateLeft();
        // The source callback is submitted asynchronously; observe its entry before counting.
        LEAVE_ENTERED.get().get(4, TimeUnit.SECONDS);
        assertFalse(LEAVE_GATE.get().isDone());
        var target =
                systems.zlink.framework.runtime.actors.ZLinkActorRuntimeTestAccess
                        .messageFollowTargetRoute(actors, ACTOR_ID);
        var refreshed =
                new ZLinkServiceM6BWireCodec.ActorRouteFence(
                        target.actor(),
                        target.targetNodeGeneration(),
                        target.authorityOwnerGeneration() + 1,
                        target.ownerLeaseGeneration());
        actors.refreshRelocationMessageFollow(
                new ZLinkServiceM6BWireCodec.ActorRouteFence(
                        sourceRef,
                        source.targetNodeGeneration(),
                        source.authorityOwnerGeneration(),
                        source.ownerLeaseGeneration()),
                refreshed);
        link.submitDuplicateLeft();
        assertEquals(
                refreshed,
                systems.zlink.framework.runtime.actors.ZLinkActorRuntimeTestAccess
                        .messageFollowTargetRoute(actors, ACTOR_ID),
                "duplicate ActorLeft must not refresh the already claimed callback's Message Follow"
                        + " route");
        assertEquals(1, EVENTS.stream().filter("source.leave"::equals).count());
    }

    /**
     * Host relocation §5.1/§7 (#1882): the confirmed target commit ends the source membership, so
     * neither ActorLeft nor the retention cleanup is needed before the source inventory drops the
     * Actor and a planned drain relocates what remains.
     */
    private static void verifyCommittedActorLeftSourceInventory(
            ZLinkFrameworkRuntime sourceHost, ZLinkActorRuntime sourceActors) throws Exception {
        assertFalse(EVENTS.contains("leave.handler"), "ActorLeft must not arrive");
        assertTrue(
                sourceActors.localActor(ACTOR_ID).isEmpty(),
                "the committed Actor must leave the source registry at the commit");
        assertFalse(sourceActors.activeActorIds().contains(ACTOR_ID));
        for (int index = 0; index < 3; index++) {
            assertTrue(
                    sourceHost
                            .actorManager()
                            .destroy(
                                    sourceHost
                                            .actorDirectory()
                                            .find("source-inventory-" + index)
                                            .toCompletableFuture()
                                            .get(4, TimeUnit.SECONDS)
                                            .orElseThrow())
                            .toCompletableFuture()
                            .get(4, TimeUnit.SECONDS));
            systems.zlink.framework.runtime.actors.ZLinkActorRuntimeTestAccess.awaitTeardown(
                            sourceActors, "source-inventory-" + index)
                    .toCompletableFuture()
                    .get(4, TimeUnit.SECONDS);
        }
        assertEquals(List.of(), sourceActors.activeActorIds());
        var result =
                sourceHost
                        .relocate(
                                new ZLinkFrameworkRelocationOptions(
                                        ZLinkFrameworkRelocationMode.PLANNED_MAINTENANCE,
                                        null,
                                        Duration.ofSeconds(3)))
                        .toCompletableFuture()
                        .get(10, TimeUnit.SECONDS);
        assertEquals(
                ZLinkFrameworkRelocationOutcome.RELOCATED, result.outcome(), result.toString());
        assertEquals(ZLinkFrameworkRelocationReason.NONE, result.reason());
        assertFalse(EVENTS.contains("source.leave"), "OnLeaveActor still waits for ActorLeft");
    }

    private static DefaultZLinkFrameworkOptions options(
            RoutingId rid,
            String endpoint,
            ZLinkInMemoryLocationRepository locations,
            Duration sourceRetention) {
        var options = new DefaultZLinkFrameworkOptions();
        if (currentScenario == Scenario.NEXT_DEFERRED_JOIN)
            options.configureInboundDispatch().setMaxQueuedApplicationJobs(1);
        options.addLocationStore(locations);
        setMessageFollowDuration(options, sourceRetention);
        var mesh = options.addRouteMesh(MESH).setRoutingId(rid).listen(endpoint);
        mesh.channelName(MESH).server();
        mesh.objects()
                .server()
                .addEntrySpot(TrackingEntrySpot.class)
                .addSpotFactory(
                        SPOT_TYPE, TrackingSpot.class, factory -> factory.disableRelocation())
                .addActorFactory(
                        ACTOR_TYPE,
                        TrackingActor.class,
                        TrackingActorFactory.class,
                        factory -> factory.preserveStateWith(SnapshotAdapter.class));
        options.validate();
        return options;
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

    private static ZLinkLocationRepository observed(
            ZLinkLocationRepository delegate, AtomicInteger commits, AtomicLong firstCommitNanos) {
        return (ZLinkLocationRepository)
                Proxy.newProxyInstance(
                        ZLinkLocationRepository.class.getClassLoader(),
                        new Class<?>[] {ZLinkLocationRepository.class},
                        (proxy, method, arguments) -> {
                            if (ZLinkAggregateRelocationCoordinatorTestAccess.isStandaloneCommit(
                                    method, arguments)) {
                                commits.incrementAndGet();
                                firstCommitNanos.compareAndSet(0L, System.nanoTime());
                            } else if (ZLinkAggregateRelocationCoordinatorTestAccess
                                    .isStandalonePrepare(method, arguments)) {
                                EVENTS.add("authority.prepare");
                            }
                            try {
                                return method.invoke(delegate, arguments);
                            } catch (InvocationTargetException failure) {
                                throw failure.getCause();
                            }
                        });
    }

    private static WireRecord actorRecord(String packetName) {
        return ZLinkAcceptedJournalTestRecords.actor(
                ACTOR_ID,
                0,
                packetName,
                Map.of(),
                currentScenario == Scenario.NEXT_DEFERRED_JOIN
                        ? "{}".getBytes(java.nio.charset.StandardCharsets.UTF_8)
                        : new byte[] {1});
    }

    private static void injectD1(
            ZLinkUserSpotRetireTargetEndpoint endpoint,
            ZLinkMeshNodeDescriptor source,
            ZLinkMeshNodeDescriptor target,
            ZLinkAuthoritySnapshot sourceAuthority) {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        assertTrue(
                endpoint.handleActor(
                        new ZLinkInternalMeshNode.PeerAuthorityFence(
                                source.rid(),
                                source.lifecycleGeneration(),
                                source.ownerId(),
                                source.leaseGeneration()),
                        new ZLinkServiceM6BWireCodec.ActorMessage(
                                false,
                                null,
                                0,
                                0,
                                1,
                                null,
                                new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                        new ZLinkBackendActorRef(
                                                target.rid(),
                                                ACTOR_ID,
                                                sourceAuthority.objectGeneration()),
                                        target.lifecycleGeneration(),
                                        sourceAuthority.authorityOwnerGeneration() + 1,
                                        target.leaseGeneration())),
                        () -> actorRecord("D1"),
                        List.of(Message.from("d1")),
                        null,
                        ignored -> fail("D1 send must not produce a reply"),
                        failure::set));
        assertNull(failure.get());
        EVENTS.add("target.d1.queued");
    }

    private static void verifyReadyFailureDiscardsUserSpotTimers(
            ZLinkActorRuntime targetActors,
            ZLinkSpotRuntime targetSpots,
            ZLinkRelocationAdapterRegistry targetAdapters,
            Object targetSpot)
            throws Exception {
        String actorId = "ready-failure-timer-probe";
        UUID relocationId = UUID.randomUUID();
        var request =
                new ZLinkStandaloneActorRelocationStagingOwner.Request(
                        relocationId, actorId, ACTOR_TYPE, 1, 1, true, TARGET_SPOT_ID);
        var owner =
                new ZLinkStandaloneActorRelocationStagingOwner(
                        targetSpots.primaryNode(),
                        targetSpots.actorSessions(),
                        targetAdapters,
                        targetSpots,
                        MESH);
        var staged =
                owner.stage(
                                request,
                                decode(
                                        ZLinkCanonicalActorRelocationEnvelope.encode(
                                                relocationId,
                                                actorId,
                                                1,
                                                1,
                                                true,
                                                new byte[] {7, 2, 6},
                                                List.of())))
                        .toCompletableFuture()
                        .get(1, TimeUnit.SECONDS);
        assertTrue(hasActorTimerOwner(targetSpot, actorId));

        owner.discard(staged).toCompletableFuture().get(1, TimeUnit.SECONDS);

        assertFalse(
                hasActorTimerOwner(targetSpot, actorId),
                "READY rollback must discard the staged User Spot timer owner");
        assertTrue(targetActors.localActor(actorId).isEmpty());
    }

    private static boolean hasActorTimerOwner(Object spot, String actorId) throws Exception {
        return ZLinkSpotRuntimeTestAccess.hasActorTimerOwner((ZLinkSpot<?>) spot, actorId);
    }

    private static ZLinkUserSpotAggregateStagingOwner unusedSpotStaging() {
        return new ZLinkUserSpotAggregateStagingOwner(
                new ZLinkUserSpotAggregateStagingOwner.StagingBackend() {
                    @Override
                    public CompletionStage<QueuedTurn> prepareIngress(Object actor) {
                        return CompletableFuture.failedFuture(
                                new AssertionError("unused aggregate Actor dispatch"));
                    }

                    @Override
                    public CompletionStage<Void> enqueueIngress(
                            PreparedSpot spot,
                            List<QueuedTurn> dispatches,
                            String lane,
                            java.util.function.Supplier<WireRecord> record,
                            long recordSizeHint,
                            java.util.function.Supplier<CompletionStage<Void>> turn,
                            CompletableFuture<Void> admission) {
                        var failure =
                                new AssertionError(
                                        "Actor-only fixture must not dispatch aggregate backlog");
                        admission.completeExceptionally(failure);
                        return CompletableFuture.failedFuture(failure);
                    }

                    private <T> CompletionStage<T> unused() {
                        return CompletableFuture.failedFuture(
                                new AssertionError("Spot aggregate path is unused"));
                    }

                    @Override
                    public CompletionStage<PreparedSpot> prepareSpot(
                            ZLinkUserSpotAggregateStagingOwner.Request request) {
                        return unused();
                    }

                    @Override
                    public CompletionStage<Void> restoreSpot(
                            PreparedSpot spot,
                            ZLinkUserSpotAggregateStagingOwner.Request request,
                            ZLinkRelocationCancellation cancellation) {
                        return unused();
                    }

                    @Override
                    public CompletionStage<Object> prepareActor(
                            ZLinkUserSpotAggregateStagingOwner.ActorParticipant actor,
                            ZLinkRelocationCancellation cancellation) {
                        return unused();
                    }

                    @Override
                    public CompletionStage<Void> publishSpot(PreparedSpot spot) {
                        fail();

                        return CompletableFuture.completedFuture(null);
                    }

                    @Override
                    public CompletionStage<Void> publishActor(
                            PreparedSpot preparedSpot,
                            Object actor,
                            String targetSpotId,
                            Long targetOwnerGeneration) {
                        fail();
                        return CompletableFuture.completedFuture(null);
                    }

                    @Override
                    public void completeActor(Object actor) {
                        fail();
                    }

                    @Override
                    public void publishTimers(PreparedSpot spot) {
                        fail();
                    }

                    @Override
                    public CompletionStage<Void> discardActor(Object actor) {
                        return unused();
                    }

                    @Override
                    public CompletionStage<Void> discardSpot(PreparedSpot spot) {
                        fail();

                        return CompletableFuture.completedFuture(null);
                    }
                });
    }

    // Session-Actor binding §4: the SpotNode binding record owns the Session owner identity taken
    // from the descriptor at bind. It differs from the live descriptor on purpose, so command 42
    // shows which of the two it carries.
    private static final String BOUND_SESSION_OWNER_ID = "bound-session-owner";
    private static final long BOUND_SESSION_OWNER_LEASE = 41;

    private static void assertBoundSessionOwnerSealed() {
        assertTrue(
                EVENTS.contains(
                        "command42.owner:"
                                + BOUND_SESSION_OWNER_ID
                                + "/"
                                + BOUND_SESSION_OWNER_LEASE),
                () -> "command 42 must carry the stored Session owner identity: " + EVENTS);
    }

    private static ZLinkInternalSpotNode bindingRecordSpotNode(ZLinkBackendActorRef actor) {
        var record =
                new ZLinkInternalSpotNode.BoundSessionRoute(
                        SOURCE_RID,
                        1L,
                        BOUND_SESSION_OWNER_ID,
                        BOUND_SESSION_OWNER_LEASE,
                        SESSION_RID,
                        7);
        return (ZLinkInternalSpotNode)
                Proxy.newProxyInstance(
                        ZLinkInternalSpotNode.class.getClassLoader(),
                        new Class<?>[] {ZLinkInternalSpotNode.class},
                        (proxy, method, arguments) ->
                                method.getName().equals("boundSessionRoute")
                                                && actor.equals(arguments[0])
                                        ? Optional.of(record)
                                        : defaultValue(method.getReturnType()));
    }

    private static void assertBefore(String first, String second) {
        int left = EVENTS.indexOf(first);
        int right = EVENTS.indexOf(second);
        assertTrue(left >= 0, () -> first + " missing: " + EVENTS);
        assertTrue(right >= 0, () -> second + " missing: " + EVENTS);
        assertTrue(left < right, () -> first + " must precede " + second + ": " + EVENTS);
    }

    private static void setMessageFollowDuration(
            DefaultZLinkFrameworkOptions options, Duration retention) {
        var locationOptions = options.registration().locations().options();
        locationOptions.setRouteCacheMaxAge(Duration.ZERO);
        locationOptions.setMessageFollowDuration(retention);
    }

    private static Object defaultValue(Class<?> type) {
        if (!type.isPrimitive()) return null;
        if (type == boolean.class) return false;
        if (type == byte.class) return (byte) 0;
        if (type == short.class) return (short) 0;
        if (type == int.class) return 0;
        if (type == long.class) return 0L;
        if (type == float.class) return 0F;
        if (type == double.class) return 0D;
        if (type == char.class) return '\0';
        return null;
    }

    private static byte[] rewriteSessionBinding(
            byte[] value, zlink.framework.service.v1.ServiceWireV1.RelocationSessionBinding binding)
            throws java.io.IOException {
        var input = com.google.protobuf.CodedInputStream.newInstance(value);
        var bytes = new java.io.ByteArrayOutputStream();
        var output = com.google.protobuf.CodedOutputStream.newInstance(bytes);
        while (!input.isAtEnd()) {
            var header =
                    zlink.framework.service.v1.ServiceWireV1.RelocationRecordHeader.parseFrom(
                            input.readByteArray());
            byte[] payload = input.readRawBytes((int) header.getPayloadLength());
            if (header.hasSessionBinding()
                    && header.getSessionBinding().getParticipantId()
                            == binding.getParticipantId()) {
                header =
                        header.toBuilder()
                                .setSessionBinding(
                                        header.getSessionBinding().toBuilder()
                                                .setBindingGeneration(
                                                        binding.getBindingGeneration()))
                                .build();
            }
            output.writeMessageNoTag(header);
            output.writeRawBytes(payload);
        }
        output.flush();
        return bytes.toByteArray();
    }

    private enum Scenario {
        NORMAL(LeaveMode.DELIVER),
        JOINED_YIELD(LeaveMode.DELIVER),
        ASYNC_PREFIX_ADMISSION(LeaveMode.DELIVER),
        TARGET_AUTHORITY_MISSING(LeaveMode.DROP),
        NEXT_DEFERRED_JOIN(LeaveMode.DELIVER),
        LEAVE_FAILED_FUTURE(LeaveMode.FAILED_FUTURE),
        SOURCE_LEAVE_PENDING_ACCEPTANCE(LeaveMode.PENDING),
        SOURCE_LEAVE_PENDING_FAILURE(LeaveMode.PENDING),
        RELOCATE_BEFORE_SOURCE_LEAVE(LeaveMode.FAILED_FUTURE),
        LEAVE_THROW(LeaveMode.THROW),
        JOINED_TYPED_FAILURE(LeaveMode.DELIVER),
        JOINED_NOT_FOUND(LeaveMode.DELIVER),
        JOINED_UNAVAILABLE(LeaveMode.DELIVER),
        JOINED_GENERIC_FAILURE(LeaveMode.DELIVER),
        COMPLETION_FAILURE(LeaveMode.DELIVER),
        SHUTDOWN_DURING_RESTORE(LeaveMode.DELIVER),
        SESSION_SEAL_DISCONNECT(LeaveMode.DELIVER),
        BINDING_ABSENT(LeaveMode.DELIVER);

        private final LeaveMode leaveMode;

        Scenario(LeaveMode leaveMode) {
            this.leaveMode = leaveMode;
        }

        RuntimeException joinedFailure() {
            return switch (this) {
                case JOINED_TYPED_FAILURE ->
                        new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.DATA_LOST,
                                "injected target joined failure");
                case JOINED_NOT_FOUND ->
                        new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.NOT_FOUND,
                                "injected target joined failure");
                case JOINED_UNAVAILABLE ->
                        new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.UNAVAILABLE,
                                "injected target joined failure");
                case JOINED_GENERIC_FAILURE ->
                        new IllegalStateException("injected target joined failure");
                default -> null;
            };
        }

        LeaveMode leaveMode() {
            return leaveMode;
        }
    }

    private enum MissingNotice {
        BEFORE_MISSING,
        AFTER_MISSING,
        WRONG_SENDER,
        WRONG_LIFECYCLE,
        WRONG_OBJECT_GENERATION,
        WRONG_OWNER_GENERATION,
        AFTER_DEADLINE,
        NO_SOURCE_LIFECYCLE,
        STOP;

        boolean controlsDeadline() {
            return switch (this) {
                case WRONG_SENDER,
                        WRONG_LIFECYCLE,
                        WRONG_OBJECT_GENERATION,
                        WRONG_OWNER_GENERATION,
                        AFTER_DEADLINE ->
                        true;
                default -> false;
            };
        }

        boolean sendAfterMissing() {
            return switch (this) {
                case AFTER_MISSING,
                        WRONG_SENDER,
                        WRONG_LIFECYCLE,
                        WRONG_OBJECT_GENERATION,
                        WRONG_OWNER_GENERATION ->
                        true;
                default -> false;
            };
        }
    }

    private enum LeaveMode {
        DELIVER,
        DROP,
        FAILED_FUTURE,
        THROW,
        PENDING
    }

    /** Advances the source clock only after settlement has armed the existing deadline wait. */
    private static final class MissingDeadline implements InstantSource {
        private final AtomicReference<Instant> advanced = new AtomicReference<>();
        private final CompletableFuture<Runnable> scheduled = new CompletableFuture<>();

        @Override
        public Instant instant() {
            Instant value = advanced.get();
            return value == null ? Instant.now() : value;
        }

        void schedule(Duration delay, Runnable wake) {
            Instant deadline = instant().plus(delay);
            assertTrue(
                    scheduled.complete(
                            () -> {
                                advanced.set(deadline);
                                wake.run();
                            }),
                    "the source should arm one wait up to the restore deadline");
        }

        void expire(CompletableFuture<Void> cleanup) throws Exception {
            Runnable wake = scheduled.get(4, TimeUnit.SECONDS);
            assertFalse(cleanup.isDone(), "source settled without matching evidence before expiry");
            wake.run();
        }
    }

    /** Holds only the source settlement read so target commit and destroy can both finish. */
    private static final class MissingAuthorityReadGate {
        private final CompletableFuture<Void> started = new CompletableFuture<>();
        private final CompletableFuture<Void> release = new CompletableFuture<>();
        private final AtomicInteger reads = new AtomicInteger();

        ZLinkLocationRepository wrap(ZLinkLocationRepository repository) {
            String key = ZLinkAuthorityKeyCodec.actor(ACTOR_ID);
            return (ZLinkLocationRepository)
                    Proxy.newProxyInstance(
                            ZLinkLocationRepository.class.getClassLoader(),
                            new Class<?>[] {ZLinkLocationRepository.class},
                            (proxy, method, arguments) -> {
                                if (method.getName().equals("read")
                                        && key.equals(arguments[0])
                                        && EVENTS.contains("canonical.ready")) {
                                    reads.incrementAndGet();
                                    var delayed =
                                            release.thenCompose(
                                                    ignored -> repository.read(key, OPEN));
                                    started.complete(null);
                                    return delayed;
                                }
                                try {
                                    return method.invoke(repository, arguments);
                                } catch (InvocationTargetException failure) {
                                    throw failure.getCause();
                                }
                            });
        }
    }

    private static final class CanonicalLink {
        private ZLinkSerialExecutionQueue sourceQueue;
        private final AtomicReference<ZLinkCanonicalRelocationStateMachine> sourceMachine =
                new AtomicReference<>();
        private final AtomicReference<ZLinkCanonicalRelocationStateMachine> targetMachine =
                new AtomicReference<>();
        private final AtomicReference<ZLinkUserSpotRetireTargetEndpoint> endpoint =
                new AtomicReference<>();
        private final ThreadLocal<Runnable> atArrival;
        private final AtomicReference<Runnable> raceAtArrival;
        private final AtomicReference<Runnable> readyHook = new AtomicReference<>();
        private final AtomicReference<CompletionStage<Void>> b2Accepted = new AtomicReference<>();
        private final AtomicReference<ZLinkInternalMeshNode.ActorLeftHandler> sourceLeftHandler =
                new AtomicReference<>();
        private final AtomicReference<CompletionStage<Void>> leftCompletion =
                new AtomicReference<>();
        private final AtomicReference<byte[]> cutover = new AtomicReference<>();

        private CompletableFuture<ZLinkFrameworkErrorKind> prepareLateAttempt() {
            var first = ZLinkCanonicalRelocationProtocolTest.decodePrepare(canonicalPrepare.get());
            var late =
                    new ZLinkCanonicalRelocationProtocol.Prepare(
                            first.id(),
                            first.targetAttemptGeneration() + 1,
                            first.coordinator(),
                            first.target(),
                            first.initiatorRole(),
                            first.object(),
                            first.sourceNodeRid(),
                            first.sourceNodeGeneration(),
                            first.manifest(),
                            first.applicationVersion(),
                            first.deadlineUnixMs());
            var target = targetMachine.get();
            var reply =
                    ZLinkCanonicalRelocationProtocolTest.applyControl(
                            target,
                            SOURCE_RID,
                            2L,
                            ServiceRecord.RELOCATION_PREPARE_FIELD_NUMBER,
                            ZLinkCanonicalRelocationProtocolTest.encodePrepare(late));
            // If a late attempt reaches assembly, terminate it with an out-of-range chunk.
            var chunk =
                    new ZLinkCanonicalRelocationProtocol.State(
                            late.id(),
                            late.targetAttemptGeneration(),
                            late.coordinator(),
                            late.initiatorRole(),
                            late.object(),
                            late.manifest().chunkCount(),
                            new byte[] {1});
            return ZLinkCanonicalRelocationProtocolTest.applyControl(
                            target,
                            SOURCE_RID,
                            ServiceRecord.RELOCATION_STATE_FIELD_NUMBER,
                            ZLinkCanonicalRelocationProtocolTest.encodeState(chunk))
                    .thenCompose(ignored -> reply)
                    .thenApply(
                            encoded ->
                                    ZLinkCanonicalRelocationStateMachine.wireFailureKind(
                                            ZLinkCanonicalRelocationProtocolTest.decodeFailed(
                                                            encoded)
                                                    .failureCode()))
                    .toCompletableFuture();
        }

        private CompletionStage<Void> checkCanonicalBindingRetries() {
            var original = targetRequest.get();
            byte[] prepareBytes = canonicalPrepare.get();
            var prepare = ZLinkCanonicalRelocationProtocolTest.decodePrepare(prepareBytes);
            var binding =
                    ZLinkRelocationStreamFixture.decode(original.relocationPayload())
                            .sessionBindings()
                            .getFirst();
            var changedBinding =
                    binding.toBuilder()
                            .setBindingGeneration(binding.getBindingGeneration() + 1)
                            .build();
            byte[] changedPayload =
                    org.junit.jupiter.api.Assertions.assertDoesNotThrow(
                            () ->
                                    rewriteSessionBinding(
                                            original.relocationPayload(), changedBinding));
            var checksum = new java.util.zip.CRC32C();
            checksum.update(changedPayload);
            var changedPrepare =
                    new ZLinkCanonicalRelocationProtocol.Prepare(
                            prepare.id(),
                            prepare.targetAttemptGeneration(),
                            prepare.coordinator(),
                            prepare.target(),
                            prepare.initiatorRole(),
                            prepare.object(),
                            prepare.sourceNodeRid(),
                            prepare.sourceNodeGeneration(),
                            new ZLinkCanonicalRelocationProtocol.Manifest(
                                    changedPayload.length,
                                    prepare.manifest().chunkCount(),
                                    checksum.getValue()),
                            prepare.applicationVersion(),
                            prepare.deadlineUnixMs());
            return ZLinkCanonicalRelocationProtocolTest.applyControl(
                            targetMachine.get(),
                            SOURCE_RID,
                            1L,
                            ServiceRecord.RELOCATION_PREPARE_FIELD_NUMBER,
                            prepareBytes)
                    .thenCompose(
                            reply -> {
                                ZLinkCanonicalRelocationProtocolTest.decodeReady(reply);
                                EVENTS.add("route.duplicate.noop");
                                return ZLinkCanonicalRelocationProtocolTest.applyControl(
                                        targetMachine.get(),
                                        SOURCE_RID,
                                        2L,
                                        ServiceRecord.RELOCATION_PREPARE_FIELD_NUMBER,
                                        ZLinkCanonicalRelocationProtocolTest.encodePrepare(
                                                changedPrepare));
                            })
                    .thenAccept(
                            reply -> {
                                ZLinkCanonicalRelocationProtocolTest.decodeFailed(reply);
                                EVENTS.add("route.changed.conflict");
                            });
        }

        private final AtomicReference<ZLinkSpotRetireControl.StageRequest> targetRequest =
                new AtomicReference<>();
        private final AtomicLong readyTransportSuccessNanos = new AtomicLong();
        private final CompletableFuture<Void> targetCompletion = new CompletableFuture<>();
        private final AtomicBoolean readyInjected = new AtomicBoolean();
        private final AtomicReference<byte[]> canonicalPrepare = new AtomicReference<>();
        private final ZLinkServiceM6BWireCodec codec = new ZLinkServiceM6BWireCodec();
        private final ZLinkInternalMeshNode source;
        private final ZLinkInternalMeshNode target;
        private final ZLinkMeshNodeDescriptor sourceDescriptor;
        private final ZLinkAuthoritySnapshot sourceAuthority;
        private final Scenario scenario;
        private volatile ZLinkServiceM6BWireCodec.ActorLeft lastLeft;

        private CanonicalLink(
                ZLinkMeshNodeDescriptor sourceDescriptor,
                ZLinkMeshNodeDescriptor targetDescriptor,
                ZLinkSpotRuntime sourceSpots,
                ZLinkAuthoritySnapshot sourceAuthority,
                Scenario scenario,
                ThreadLocal<Runnable> atArrival,
                AtomicReference<Runnable> raceAtArrival) {
            this.atArrival = atArrival;
            this.raceAtArrival = raceAtArrival;
            this.sourceDescriptor = sourceDescriptor;
            this.sourceAuthority = sourceAuthority;
            this.scenario = scenario;
            source = node(sourceDescriptor, targetMachine, true);
            target = node(targetDescriptor, sourceMachine, false);
        }

        private ZLinkInternalMeshNode sourceNode() {
            return source;
        }

        private ZLinkInternalMeshNode targetNode() {
            return target;
        }

        private ZLinkInternalMeshNode node(
                ZLinkMeshNodeDescriptor descriptor,
                AtomicReference<ZLinkCanonicalRelocationStateMachine> peer,
                boolean sourceSide) {
            var status =
                    new systems.zlink.framework.runtime.internal.binding.spot.MeshNodeStatus(
                            systems.zlink.framework.runtime.internal.binding.spot.MeshNodeState
                                    .READY,
                            descriptor.rid(),
                            MESH,
                            "",
                            descriptor.lifecycleGeneration(),
                            1,
                            0,
                            1,
                            1,
                            0,
                            0,
                            0,
                            0,
                            0,
                            0);
            return (ZLinkInternalMeshNode)
                    Proxy.newProxyInstance(
                            ZLinkInternalMeshNode.class.getClassLoader(),
                            new Class<?>[] {ZLinkInternalMeshNode.class},
                            (proxy, method, arguments) ->
                                    switch (method.getName()) {
                                        case "observePeerRoute" ->
                                                new ZLinkInternalMeshNode.PeerRouteObservation(
                                                        1, true);
                                        case "targetLifecycleEnded" -> false;
                                        // The linked peers model an admitted Session owner route.
                                        case "secureSessionOwnerRoute",
                                                "awaitPendingCanonicalPrepareReplies" ->
                                                CompletableFuture.completedFuture(null);
                                        case "onStateChanged", "onPeerStateChanged" -> {
                                            ((Runnable)
                                                            arguments[
                                                                    method.getName()
                                                                                    .equals(
                                                                                            "onStateChanged")
                                                                            ? 0
                                                                            : 1])
                                                    .run();
                                            yield (AutoCloseable) () -> {};
                                        }
                                        case "status" -> status;
                                        case "setActorLeftHandler" -> {
                                            if (sourceSide) {
                                                sourceLeftHandler.set(
                                                        (ZLinkInternalMeshNode.ActorLeftHandler)
                                                                arguments[0]);
                                            }
                                            yield null;
                                        }
                                        case "requestCanonicalRelocationPrepare" -> {
                                            byte[] command =
                                                    ZLinkCanonicalRelocationProtocolTest
                                                            .prepareHead(arguments[1]);
                                            EVENTS.add("canonical.prepare");
                                            canonicalPrepare.set(command.clone());
                                            CompletionStage<byte[]> reply;
                                            atArrival.set(raceAtArrival.getAndSet(null));
                                            try {
                                                reply =
                                                        ZLinkCanonicalRelocationProtocolTest
                                                                .applyControl(
                                                                        peer.get(),
                                                                        descriptor.rid(),
                                                                        1L,
                                                                        ZLinkCanonicalRelocationProtocolTest
                                                                                .command(command),
                                                                        command);
                                            } finally {
                                                atArrival.remove();
                                            }
                                            ((CompletableFuture<Void>) arguments[3]).complete(null);
                                            yield reply.thenApply(
                                                    encoded -> {
                                                        if (ZLinkCanonicalRelocationProtocolTest
                                                                        .command(encoded)
                                                                == ServiceRecord
                                                                        .RELOCATION_READY_FIELD_NUMBER) {
                                                            if (readyInjected.compareAndSet(
                                                                    false, true)) {
                                                                EVENTS.add("canonical.ready");
                                                                readyHook.get().run();
                                                            }
                                                            readyTransportSuccessNanos
                                                                    .compareAndSet(
                                                                            0L, System.nanoTime());
                                                        }
                                                        return ZLinkCanonicalRelocationProtocolTest
                                                                .replyRecord(encoded);
                                                    });
                                        }
                                        case "sendCanonicalRelocationControl" -> {
                                            var frames =
                                                    ZLinkCanonicalRelocationProtocolTest.wireFrames(
                                                            arguments);
                                            byte[] command = frames.getFirst();
                                            int code =
                                                    ZLinkCanonicalRelocationProtocolTest.command(
                                                            command);
                                            if (!sourceSide
                                                    && code
                                                            == ServiceRecord
                                                                    .RELOCATION_READY_FIELD_NUMBER
                                                    && readyInjected.compareAndSet(false, true)) {
                                                EVENTS.add("canonical.ready");
                                                readyHook.get().run();
                                            }
                                            if (sourceSide
                                                    && code
                                                            == ServiceRecord
                                                                    .RELOCATION_PREPARE_FIELD_NUMBER) {
                                                EVENTS.add("canonical.prepare");
                                                canonicalPrepare.set(command.clone());
                                            } else if (sourceSide
                                                    && code
                                                            == ServiceRecord
                                                                    .RELOCATION_DATA_FIELD_NUMBER) {
                                                EVENTS.add("canonical.data");
                                            } else if (sourceSide
                                                    && code
                                                            == ServiceRecord
                                                                    .RELOCATION_CUTOVER_FIELD_NUMBER) {
                                                EVENTS.add("canonical.cutover");
                                                cutover.set(command.clone());
                                            }
                                            CompletionStage<Void> delivered;
                                            delivered =
                                                    ZLinkCanonicalRelocationProtocolTest
                                                            .deliverControl(
                                                                    peer.get(),
                                                                    descriptor.rid(),
                                                                    frames);
                                            if (!sourceSide
                                                    && code
                                                            == ServiceRecord
                                                                    .RELOCATION_READY_FIELD_NUMBER) {
                                                delivered =
                                                        delivered.whenComplete(
                                                                (ignored, failure) -> {
                                                                    if (failure == null) {
                                                                        readyTransportSuccessNanos
                                                                                .compareAndSet(
                                                                                        0L,
                                                                                        System
                                                                                                .nanoTime());
                                                                    }
                                                                });
                                            }
                                            yield delivered;
                                        }
                                        case "sealSessionRelocation" -> {
                                            var seal =
                                                    (ZLinkServiceM6BWireCodec.SessionRelocationSeal)
                                                            arguments[1];
                                            SESSION_SEAL.set(seal);
                                            assertEquals(TARGET_RID, seal.targetNodeRid());
                                            assertEquals(
                                                    target.status().lifecycleGeneration(),
                                                    seal.targetNodeGeneration());
                                            EVENTS.add(
                                                    "command42.owner:"
                                                            + seal.session().ownerId()
                                                            + "/"
                                                            + seal.session()
                                                                    .ownerLeaseGeneration());
                                            EVENTS.add("command42");
                                            if (scenario == Scenario.SESSION_SEAL_DISCONNECT
                                                    && SESSION_SEAL_COUNT.incrementAndGet() == 2) {
                                                var pending =
                                                        new CompletableFuture<
                                                                ZLinkServiceM6BWireCodec
                                                                        .SessionRelocationSealed>();
                                                SECOND_SESSION_SEAL.set(pending);
                                                SECOND_SESSION_SEAL_SENT.get().complete(null);
                                                yield pending;
                                            }
                                            yield CompletableFuture.completedFuture(
                                                    new ZLinkServiceM6BWireCodec
                                                            .SessionRelocationSealed(
                                                            seal.relocation(),
                                                            seal.coordinator(),
                                                            seal.actor(),
                                                            seal.session(),
                                                            scenario == Scenario.BINDING_ABSENT
                                                                    ? ServiceWireV1
                                                                            .SessionSealResult
                                                                            .SESSION_SEAL_RESULT_BINDING_ABSENT
                                                                    : ServiceWireV1
                                                                            .SessionSealResult
                                                                            .SESSION_SEAL_RESULT_SEALED));
                                        }
                                        case "sendSessionRelocationRoute" -> {
                                            var route =
                                                    (ZLinkServiceM6BWireCodec
                                                                    .SessionRelocationRoute)
                                                            arguments[1];
                                            if (scenario == Scenario.SHUTDOWN_DURING_RESTORE
                                                    || scenario
                                                            == Scenario.SESSION_SEAL_DISCONNECT) {
                                                assertEquals(
                                                        ZLinkServiceM6BWireCodec
                                                                .SessionRelocationRouteAction.ABORT,
                                                        route.action());
                                                var seal = SESSION_SEAL.get();
                                                assertNotNull(seal);
                                                assertEquals(seal.relocation(), route.relocation());
                                                assertEquals(
                                                        seal.coordinator(), route.coordinator());
                                                assertEquals(
                                                        seal.actor().actor().actorId(),
                                                        route.actor().actorId());
                                                assertEquals(
                                                        seal.actor().actor().generation(),
                                                        route.actor().generation());
                                                assertEquals(seal.session(), route.session());
                                                assertNull(
                                                        systems.zlink.framework.execution
                                                                .ZLinkSerialExecutionQueueTestAccess
                                                                .relocationState(sourceQueue),
                                                        "source queue must leave its relocation cut"
                                                                + " before abort");
                                                EVENTS.add("source.queue.restored");
                                                EVENTS.add("command44.abort");
                                                yield CompletableFuture.completedFuture(null);
                                            }
                                            assertEquals(
                                                    ZLinkServiceM6BWireCodec
                                                            .SessionRelocationRouteAction.COMMIT,
                                                    route.action());
                                            EVENTS.add("command44");
                                            yield CompletableFuture.completedFuture(null);
                                        }
                                        case "sendActorLeft" -> {
                                            EVENTS.add("leave.submit");
                                            lastLeft =
                                                    (ZLinkServiceM6BWireCodec.ActorLeft)
                                                            arguments[1];
                                            yield switch (scenario.leaveMode()) {
                                                case DELIVER -> {
                                                    invokeSourceLeft(lastLeft);
                                                    yield CompletableFuture.completedFuture(null);
                                                }
                                                case DROP ->
                                                        CompletableFuture.completedFuture(null);
                                                case FAILED_FUTURE ->
                                                        CompletableFuture.failedFuture(
                                                                new IllegalStateException(
                                                                        "injected source leave"
                                                                                + " failure"));
                                                case THROW ->
                                                        throw new IllegalStateException(
                                                                "injected synchronous source leave"
                                                                        + " failure");
                                                case PENDING -> {
                                                    LEAVE_SUBMISSION_ENTERED.get().complete(null);
                                                    yield LEAVE_SUBMISSION_GATE.get();
                                                }
                                            };
                                        }
                                        case "toString" -> descriptor.rid().toString();
                                        default -> defaultValue(method.getReturnType());
                                    });
        }

        private void submitDuplicateLeft() throws Exception {
            invokeSourceLeft(lastLeft);
        }

        private CompletionStage<Void> submitMissingNotice(
                MissingNotice notice, long senderGeneration) throws Exception {
            assertNotNull(lastLeft);
            var left = lastLeft;
            var actor = left.actor();
            if (notice == MissingNotice.WRONG_OBJECT_GENERATION) {
                actor =
                        new ZLinkServiceM6BWireCodec.ActorIdentity(
                                actor.actorId(), actor.generation() + 1);
            }
            var received =
                    new ZLinkServiceM6BWireCodec.ActorLeft(
                            actor,
                            left.previousSpotId(),
                            left.previousSpotGeneration(),
                            notice == MissingNotice.WRONG_OWNER_GENERATION
                                    ? sourceAuthority.authorityOwnerGeneration()
                                    : left.currentAuthorityOwnerGeneration());
            var sender = notice == MissingNotice.WRONG_SENDER ? SOURCE_RID : TARGET_RID;
            long generation =
                    notice == MissingNotice.WRONG_LIFECYCLE
                            ? senderGeneration + 1
                            : senderGeneration;
            invokeSourceLeft(sender, generation, received);
            return invokeSourceLeft(sender, generation, received);
        }

        private void invokeSourceLeft(ZLinkServiceM6BWireCodec.ActorLeft left) throws Exception {
            invokeSourceLeft(TARGET_RID, target.status().lifecycleGeneration(), left);
        }

        private CompletionStage<Void> invokeSourceLeft(
                RoutingId sender, long senderGeneration, ZLinkServiceM6BWireCodec.ActorLeft left)
                throws Exception {
            var handler = sourceLeftHandler.get();
            assertNotNull(handler);
            EVENTS.add("leave.handler");
            CompletionStage<Void> completion = handler.handle(sender, senderGeneration, left);
            leftCompletion.compareAndSet(null, completion);
            return completion;
        }
    }

    private static final class RecordingTargetBackend
            implements ZLinkStandaloneActorRelocationStagingOwner.Backend {
        @Override
        public CompletionStage<List<CompletableFuture<Void>>> admitBacklogPrefix(
                Object actor,
                ZLinkStandaloneActorRelocationStagingOwner.Request request,
                List<ZLinkQueuedWireRecord> records,
                java.util.function.BiFunction<
                                ZLinkQueuedWireRecord,
                                CompletableFuture<Void>,
                                java.util.function.Supplier<CompletionStage<Void>>>
                        replay) {
            java.util.function.Supplier<CompletionStage<List<CompletableFuture<Void>>>> admission =
                    () ->
                            spots.admitActorRelocationPrefix(
                                    actors,
                                    (ZLinkActorRuntime.PreparedTransferredActor) actor,
                                    request.targetSpotId(),
                                    records,
                                    replay);
            return (currentScenario == Scenario.ASYNC_PREFIX_ADMISSION
                            ? CompletableFuture.completedFuture((Void) null)
                                    .thenComposeAsync(ignored -> admission.get())
                            : admission.get())
                    .thenApplyAsync(
                            accepted -> {
                                EVENTS.add("prefix.admitted");
                                if (currentScenario == Scenario.NEXT_DEFERRED_JOIN
                                        && !accepted.isEmpty()) {
                                    firstPrefixTerminal = accepted.getFirst();
                                }
                                return accepted;
                            });
        }

        private final RoutingId targetRid;
        private final ZLinkActorSessionCoordinator actors;
        private final ZLinkActorRuntime actorRuntime;
        private final ZLinkRelocationAdapterRegistry adapters;
        private final ZLinkSpotRuntime spots;
        private final AtomicBoolean open = new AtomicBoolean();
        private ZLinkActorRuntime.PreparedTransferredActor prepared;

        private RecordingTargetBackend(
                RoutingId targetRid,
                ZLinkActorSessionCoordinator actors,
                ZLinkActorRuntime actorRuntime,
                ZLinkRelocationAdapterRegistry adapters,
                ZLinkSpotRuntime spots) {
            this.targetRid = targetRid;
            this.actors = actors;
            this.actorRuntime = actorRuntime;
            this.adapters = adapters;
            this.spots = spots;
        }

        @Override
        public CompletionStage<Object> prepare(
                ZLinkStandaloneActorRelocationStagingOwner.Request request,
                byte[] state,
                ZLinkRelocationCancellation cancellation) {
            EVENTS.add("target.prepare");
            return actors.prepareRelocatedActor(
                            MESH,
                            request.actorId(),
                            request.stableType(),
                            state,
                            request.restoreSnapshot(),
                            adapters,
                            cancellation,
                            new ZLinkBackendActorRef(
                                    targetRid, request.actorId(), request.objectGeneration()))
                    .thenApply(
                            value -> {
                                prepared = value;
                                return value;
                            });
        }

        @Override
        public CompletionStage<Optional<LocalActorReply>> replay(
                Object actor,
                ZLinkStandaloneActorRelocationStagingOwner.Request request,
                ZLinkActorAcceptedJournal.Record record) {
            assertTrue(open.get(), "D1 regular dispatch must stay closed until target open");
            if (currentScenario == Scenario.NEXT_DEFERRED_JOIN) {
                var transferred = (ZLinkActorRuntime.PreparedTransferredActor) actor;
                return spots.replayPreparedActorAtSpot(
                        transferred.actor().context().spotId().orElse(TARGET_SPOT_ID),
                        transferred,
                        record);
            }
            EVENTS.add("replay:" + record.header().packetName());
            return CompletableFuture.completedFuture(Optional.empty());
        }

        @Override
        public CompletionStage<Void> stageTimers(
                ZLinkStandaloneActorRelocationStagingOwner.Request request, byte[] timerEnvelope) {
            EVENTS.add("target.timers.start");
            spots.stageEntryActorTimerRelocationEnvelope(
                    request.targetSpotId(), request.actorId(), timerEnvelope);
            EVENTS.add("target.timers.done");
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> publish(
                Object actor, ZLinkStandaloneActorRelocationStagingOwner.Request request) {
            fail("direct Join requires the committed owner generation");
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void setCommittedAuthority(Object actor, ZLinkAuthoritySnapshot snapshot) {
            ((ZLinkActorRuntime.PreparedTransferredActor) actor).setCommittedAuthority(snapshot);
        }

        @Override
        public CompletionStage<Void> publish(
                Object actor,
                ZLinkStandaloneActorRelocationStagingOwner.Request request,
                long targetOwnerGeneration) {
            EVENTS.add("target.publish");
            return actors.publishRelocatedActor(
                    (ZLinkActorRuntime.PreparedTransferredActor) actor,
                    request.targetSpotId(),
                    targetOwnerGeneration,
                    null);
        }

        @Override
        public CompletionStage<Void> prepareBoundSession(
                Object actor,
                ZLinkStandaloneActorRelocationStagingOwner.Request request,
                ZLinkServiceM6BWireCodec.ActorRouteFence actorRoute,
                ZLinkServiceM6BWireCodec.SessionOwnerFence session,
                ZLinkBoundSessionSequence sequence) {
            var prepared = (ZLinkActorRuntime.PreparedTransferredActor) actor;
            return actorRuntime
                    .bindNativeSession(
                            prepared.actor(),
                            pushSpotNode(session),
                            actorRoute.actor(),
                            session.nodeRid(),
                            session.sessionRid())
                    .thenApply(ignored -> null);
        }

        @Override
        public void openAdmission(Object actor) {
            EVENTS.add("target.open");
            open.set(true);
            actors.openRelocatedActorAdmission((ZLinkActorRuntime.PreparedTransferredActor) actor);
        }

        @Override
        public void publishTimers(ZLinkStandaloneActorRelocationStagingOwner.Request request) {
            spots.publishEntryActorTimerRelocation(request.targetSpotId(), request.actorId());
        }

        @Override
        public CompletionStage<Void> discard(
                Object actor, ZLinkStandaloneActorRelocationStagingOwner.Request request) {
            EVENTS.add("target.discard");
            var prepared = (ZLinkActorRuntime.PreparedTransferredActor) actor;
            return actors.discardRelocatedActor(prepared)
                    .thenRun(
                            () ->
                                    spots.discardEntryActorTimerRelocation(
                                            request.targetSpotId(), prepared.actorId()));
        }

        private static ZLinkInternalSpotNode pushSpotNode(
                ZLinkServiceM6BWireCodec.SessionOwnerFence session) {
            var binding =
                    new ZLinkInternalSpotNode.BoundSessionRoute(
                            session.nodeRid(),
                            session.nodeGeneration(),
                            session.ownerId(),
                            session.ownerLeaseGeneration(),
                            session.sessionRid(),
                            session.bindingGeneration());
            return (ZLinkInternalSpotNode)
                    Proxy.newProxyInstance(
                            ZLinkInternalSpotNode.class.getClassLoader(),
                            new Class<?>[] {ZLinkInternalSpotNode.class},
                            (proxy, method, arguments) ->
                                    switch (method.getName()) {
                                        case "boundSessionRoute" -> Optional.of(binding);
                                        case "hasRemoteActorBoundSessionRoute" -> true;
                                        case "sendActorBoundSessionUnboundAsync" -> {
                                            EVENTS.add("client.unbound");
                                            yield CompletableFuture.completedFuture(null);
                                        }
                                        case "closeActorBoundSessionAsync" -> {
                                            EVENTS.add("client.closed");
                                            yield CompletableFuture.completedFuture(null);
                                        }
                                        case "sendRemoteActorBoundSession" -> {
                                            @SuppressWarnings("unchecked")
                                            List<Message> frames = (List<Message>) arguments[1];
                                            assertFalse(frames.isEmpty());
                                            assertTrue(
                                                    frames.stream()
                                                            .allMatch(frame -> frame.size() > 0));
                                            EVENTS.add("client.push.submitted");
                                            PUSH_SUBMITTED.get().complete(null);
                                            yield PUSH_TERMINAL
                                                    .get()
                                                    .thenRun(
                                                            () ->
                                                                    EVENTS.add(
                                                                            "client.push.terminal"));
                                        }
                                        case "toString" -> "push-spot-node";
                                        default -> defaultValue(method.getReturnType());
                                    });
        }
    }

    public static final class TrackingEntrySpot implements ZLinkEntrySpot<ZLinkActor> {
        private final ZLinkEntrySpotContext context;

        public TrackingEntrySpot(ZLinkEntrySpotContext context) {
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
            EVENTS.add("source.leave");
            LEAVE_ENTERED.get().complete(null);
            return LEAVE_GATE.get();
        }
    }

    public static final class TrackingSpot implements ZLinkSpot<ZLinkActor> {
        private final ZLinkSpotContext context;

        public TrackingSpot(ZLinkSpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            if (currentScenario == Scenario.NEXT_DEFERRED_JOIN)
                context.handlers().addHandler(DeferredPrefixHandler.class);
        }

        @Override
        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            return CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.accept());
        }

        @Override
        public CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
            if (currentScenario == Scenario.NEXT_DEFERRED_JOIN
                    && actor.context().spotId().orElse("").equals(NEXT_SPOT_ID)) {
                EVENTS.add("next.joined");
                nextJoined.complete(null);
                return nextJoinRelease;
            }
            EVENTS.add("target.joined");
            if (currentScenario == Scenario.JOINED_YIELD) {
                return context.runIoWorker(
                                cancellation -> CompletableFuture.completedFuture("joined"))
                        .yield()
                        .thenAccept(value -> assertEquals("joined", value));
            }
            RuntimeException failure = currentScenario.joinedFailure();
            return failure == null
                    ? CompletableFuture.completedFuture(null)
                    : CompletableFuture.failedFuture(new CompletionException(failure));
        }

        @Override
        public CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public record PrefixProbe() {}

    public static final class DeferredPrefixHandler {
        @systems.zlink.framework.handlers.ZLinkSpotActorSend(packetName = "B1")
        public CompletionStage<Void> first(
                TrackingSpot spot,
                TrackingActor actor,
                systems.zlink.framework.ZLinkMessageContext context,
                PrefixProbe message) {
            EVENTS.add("replay:B1");
            actor.context().joinSpot(NEXT_SPOT_ID, "next").timeout(TIMEOUT).defer();
            EVENTS.add("next.deferred");
            return CompletableFuture.completedFuture(null);
        }

        @systems.zlink.framework.handlers.ZLinkSpotActorSend(packetName = "B2")
        public CompletionStage<Void> second(
                TrackingSpot spot,
                TrackingActor actor,
                systems.zlink.framework.ZLinkMessageContext context,
                PrefixProbe message) {
            assertEquals(NEXT_SPOT_ID, actor.context().spotId().orElseThrow());
            assertEquals(NEXT_SPOT_ID, spot.context().spotId());
            EVENTS.add("replay:B2");
            return CompletableFuture.completedFuture(null);
        }

        @systems.zlink.framework.handlers.ZLinkSpotActorSend(packetName = "D1")
        public CompletionStage<Void> third(
                TrackingSpot spot,
                TrackingActor actor,
                systems.zlink.framework.ZLinkMessageContext context,
                PrefixProbe message) {
            assertEquals(NEXT_SPOT_ID, actor.context().spotId().orElseThrow());
            assertEquals(NEXT_SPOT_ID, spot.context().spotId());
            EVENTS.add("replay:D1");
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class TrackingActor implements ZLinkActor {
        private java.util.function.Supplier<CompletionStage<Void>> captureGate;

        private final ZLinkActorContext context;

        public TrackingActor(ZLinkActorContext context) {
            this.context = context;
        }

        @Override
        public ZLinkActorContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onJoinCompleted(ZLinkActorJoinCompletion completion) {
            if (currentScenario == Scenario.NEXT_DEFERRED_JOIN
                    && context.spotId().orElse("").equals(NEXT_SPOT_ID)) {
                assertInstanceOf(ZLinkActorJoinCompletion.Accepted.class, completion);
                EVENTS.add("next.completed");
                nextCompleted.complete(null);
                return CompletableFuture.completedFuture(null);
            }
            EVENTS.add("target.completion");
            COMPLETION.get().complete(completion);
            if (completion instanceof ZLinkActorJoinCompletion.Failed) {
                return CompletableFuture.completedFuture(null);
            }
            if (currentScenario == Scenario.COMPLETION_FAILURE) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException("injected completion callback failure"));
            }
            var accepted = assertInstanceOf(ZLinkActorJoinCompletion.Accepted.class, completion);
            ACCEPTED.set(accepted.operationId());
            ACCEPTED_STAGE.get().complete(accepted.operationId());
            EVENTS.add("target.accepted");
            if (currentScenario == Scenario.BINDING_ABSENT) {
                return CompletableFuture.completedFuture(null);
            }
            return context.boundSession().send(new JoinGameStatePush("WaitingForPlayers")).submit();
        }
    }

    private record JoinGameStatePush(String status) {}

    public static final class TrackingActorFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new TrackingActor(context));
        }
    }

    public static final class SnapshotAdapter
            implements ZLinkActorRelocationAdapter<TrackingActor> {
        @Override
        public CompletionStage<byte[]> capture(
                TrackingActor actor, ZLinkRelocationCancellation cancellation) {
            EVENTS.add("source.capture");
            return actor.captureGate == null
                    ? CompletableFuture.completedFuture(new byte[] {7, 2, 6})
                    : actor.captureGate.get().thenApply(ignored -> new byte[] {7, 2, 6});
        }

        @Override
        public CompletionStage<Void> restore(
                TrackingActor actor, byte[] state, ZLinkRelocationCancellation cancellation) {
            assertArrayEquals(new byte[] {7, 2, 6}, state);
            EVENTS.add("target.restore");
            if (currentScenario == Scenario.SHUTDOWN_DURING_RESTORE) {
                RESTORE_ENTERED.get().complete(null);
                return RESTORE_GATE.get();
            }
            return CompletableFuture.completedFuture(null);
        }
    }
}
