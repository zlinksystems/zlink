/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locationprovider.ZLinkStoreDelete;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteApplied;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.locations.ZLinkPageRequest;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkElapsedTime;
import systems.zlink.framework.runtime.internal.locations.ZLinkExecutionRight;
import systems.zlink.framework.runtime.internal.locations.ZLinkExecutionRightTestAccess;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkManualElapsedTime;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotContext;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

final class ZLinkAcceptedCreationWaitTest {
    private static final Duration TTL = Duration.ofSeconds(30);
    private static final Duration INTERVAL = Duration.ofSeconds(5);
    private static final Duration RENEW_TIMEOUT = Duration.ofSeconds(3);
    private static final Duration ISOLATION = Duration.ofSeconds(60);
    private static final String MESH = "accepted-create";
    private static final AtomicInteger ACTOR_FACTORIES = new AtomicInteger();
    private static final AtomicInteger SPOT_FACTORIES = new AtomicInteger();

    private static final class CheckClock implements ZLinkElapsedTime {
        long millis;
        final java.util.concurrent.atomic.AtomicReference<Runnable> onCheck =
                new java.util.concurrent.atomic.AtomicReference<>();

        @Override
        public long monotonicNanos() {
            return TimeUnit.MILLISECONDS.toNanos(millis);
        }

        @Override
        public long wallMillis() {
            return millis;
        }

        @Override
        public boolean hasReached(Point deadline) {
            var action = onCheck.getAndSet(null);
            if (action != null) action.run();
            return ZLinkElapsedTime.super.hasReached(deadline);
        }
    }

    @Test
    void restartDoesNotAdoptTheWaiterBetweenSignalAndRecheck() throws Exception {
        var clock = new CheckClock();
        var right =
                new ZLinkExecutionRight(clock, INTERVAL, RENEW_TIMEOUT, ISOLATION, true, () -> {});
        var pending = right.waitForOpen(0, Long.MAX_VALUE);
        // Hold the same monitor until restart, so the worker cannot claim the signaled waiter.
        ZLinkExecutionRightTestAccess.underLock(
                right,
                () -> {
                    right.startAttempt();
                    right.stopWaiters();
                    right.startWaiters();
                    right.storeReplaced();
                });
        assertEquals(ZLinkExecutionRight.WaitResult.STOPPED, pending.get(5, TimeUnit.SECONDS));
    }

    @Test
    void anOpenTermCompletesInlineUntilStopWins() {
        var clock = new CheckClock();
        var right =
                new ZLinkExecutionRight(clock, INTERVAL, RENEW_TIMEOUT, ISOLATION, true, () -> {});
        var owner = new ZLinkLocationOwnerToken("open-owner", 1);
        right.leaseClaimed(right.startAttempt(), owner, Instant.EPOCH.plus(TTL), Instant.EPOCH);
        right.descriptorPublished(owner);
        long term = right.decision().term();
        var open = right.waitForOpen(term, Long.MAX_VALUE);
        assertEquals(ZLinkExecutionRight.WaitResult.OPEN, open.getNow(null));
        assertEquals(0, ZLinkExecutionRightTestAccess.pendingAdmissions(right));
        assertEquals(
                ZLinkExecutionRight.WaitResult.DISCARDED,
                right.waitForOpen(term - 1, Long.MAX_VALUE).getNow(null));
        right.stopWaiters();
        assertEquals(
                ZLinkExecutionRight.WaitResult.STOPPED,
                right.waitForOpen(term, Long.MAX_VALUE).getNow(null));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void scheduledCompletionObservesStopOrAPauseWithItsOriginalDeadline(boolean stop)
            throws Exception {
        var clock = new CheckClock();
        var right =
                new ZLinkExecutionRight(clock, INTERVAL, RENEW_TIMEOUT, ISOLATION, true, () -> {});
        var owner = new ZLinkLocationOwnerToken("wait-owner", 1);
        var attempt = right.startAttempt();
        var pending =
                right.waitForOpen(0, stop ? Long.MAX_VALUE : System.currentTimeMillis() + 500);
        var rechecking = new CompletableFuture<Void>();
        ZLinkExecutionRightTestAccess.underLock(
                right,
                () -> {
                    clock.onCheck.set(
                            () -> {
                                if (stop) right.stopWaiters();
                                else
                                    clock.millis =
                                            INTERVAL.plus(RENEW_TIMEOUT).plusSeconds(1).toMillis();
                                rechecking.complete(null);
                            });
                    right.leaseClaimed(attempt, owner, Instant.EPOCH.plus(TTL), Instant.EPOCH);
                    right.descriptorPublished(owner);
                });
        await(rechecking);
        if (stop) {
            assertEquals(ZLinkExecutionRight.WaitResult.STOPPED, pending.get(5, TimeUnit.SECONDS));
        } else {
            var failure =
                    org.junit.jupiter.api.Assertions.assertThrows(
                            ExecutionException.class, () -> pending.get(5, TimeUnit.SECONDS));
            assertEquals(
                    ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aWaiterSeesTheTermChangeWhileRecheckingThePausedDecision(boolean discarded)
            throws Exception {
        var checking = new CompletableFuture<Void>();
        var clock =
                new ZLinkElapsedTime() {
                    @Override
                    public long monotonicNanos() {
                        return 0;
                    }

                    @Override
                    public long wallMillis() {
                        return 0;
                    }

                    @Override
                    public boolean hasReached(Point deadline) {
                        // check has read its decision. Change it before that same check returns
                        // PAUSED.
                        checking.complete(null);
                        return false;
                    }
                };
        var right =
                new ZLinkExecutionRight(clock, INTERVAL, RENEW_TIMEOUT, ISOLATION, true, () -> {});
        var pending = right.waitForOpen(0, Long.MAX_VALUE);
        var transition =
                checking.thenRun(
                        () -> {
                            if (discarded) {
                                right.storeReplaced();
                            } else {
                                var owner = new ZLinkLocationOwnerToken("owner", 1);
                                right.leaseClaimed(
                                        right.startAttempt(),
                                        owner,
                                        Instant.EPOCH.plus(TTL),
                                        Instant.EPOCH);
                                right.descriptorPublished(owner);
                            }
                        });
        // The first renewal attempt adds a deadline while the term is still paused.
        right.startAttempt();
        await(transition);
        assertEquals(
                discarded
                        ? ZLinkExecutionRight.WaitResult.DISCARDED
                        : ZLinkExecutionRight.WaitResult.OPEN,
                pending.get(5, TimeUnit.SECONDS));
    }

    @Test
    void ownerWaitersStopAndPreserveCallerCancellationAndDeadline() throws Exception {
        var clock = new ZLinkManualElapsedTime();
        var right =
                new ZLinkExecutionRight(clock, INTERVAL, RENEW_TIMEOUT, ISOLATION, true, () -> {});
        right.startWaiters();
        var accepted = right.waitForOpen(0, Long.MAX_VALUE);
        assertFalse(accepted.isDone());
        right.stopWaiters();
        assertEquals(ZLinkExecutionRight.WaitResult.STOPPED, accepted.get(5, TimeUnit.SECONDS));
        assertEquals(
                ZLinkExecutionRight.WaitResult.STOPPED,
                right.waitForOpen(0, Long.MAX_VALUE).get(5, TimeUnit.SECONDS));

        right.startWaiters();
        var canceled = right.waitForOpen(0, Long.MAX_VALUE);
        assertTrue(canceled.cancel(false));
        var expired = right.waitForOpen(0, System.currentTimeMillis() - 1);
        var failure =
                assertInstanceOf(
                        ExecutionException.class,
                        org.junit.jupiter.api.Assertions.assertThrows(
                                ExecutionException.class, () -> expired.get(5, TimeUnit.SECONDS)));
        assertEquals(
                ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
    }

    @Test
    void stoppedOwnerEndsAnAcceptedCreationAsShuttingDown() throws Exception {
        var time = new ZLinkManualElapsedTime(0);
        var store = new CreationStore();
        var repository = new ZLinkProviderLocationRepository(store);
        time.advance(INTERVAL);
        var scheduler = new ZLinkLocationFirstHeartbeatTest.RecordingScheduler();
        try (var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(repository),
                        "stopped-creation-owner",
                        TTL,
                        INTERVAL,
                        RENEW_TIMEOUT,
                        ISOLATION,
                        true,
                        time,
                        scheduler,
                        new ZLinkStateLane(Runnable::run))) {
            await(runtime.start(RoutingId.from("stopped-owner")));
            assertTrue(await(runtime.renewOwnerLeaseOnce()));
            var accepted = runtime.startCreation();
            store.available = false;
            assertFalse(await(runtime.renewOwnerLeaseOnce()));
            time.advance(INTERVAL.plus(RENEW_TIMEOUT).plusNanos(1));
            assertFalse(runtime.isOwnerAdmissionOpen());
            var newRequest =
                    org.junit.jupiter.api.Assertions.assertThrows(
                            ZLinkFrameworkException.class, () -> runtime.startCreation());
            assertEquals(ZLinkFrameworkErrorKind.SHUTTING_DOWN, newRequest.kind());
            var canceled = accepted.awaitOpen(Long.MAX_VALUE).toCompletableFuture();
            assertTrue(canceled.cancel(false));
            var waiting = accepted.awaitOpen(Long.MAX_VALUE).toCompletableFuture();
            var stopped = runtime.stop();
            store.available = true;
            var failure =
                    assertInstanceOf(
                            ExecutionException.class,
                            org.junit.jupiter.api.Assertions.assertThrows(
                                    ExecutionException.class,
                                    () -> waiting.get(5, TimeUnit.SECONDS)));
            assertEquals(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            await(stopped);
        }
    }

    @Test
    void reopeningOwnerResumesEveryAcceptedCreationInTheSameTerm() throws Exception {
        var time = new ZLinkManualElapsedTime(0);
        var store = new CreationStore();
        var repository = new ZLinkProviderLocationRepository(store);
        time.advance(INTERVAL);
        try (var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(repository),
                        "resumed-creation-owner",
                        TTL,
                        INTERVAL,
                        RENEW_TIMEOUT,
                        ISOLATION,
                        true,
                        time,
                        new ZLinkLocationFirstHeartbeatTest.RecordingScheduler(),
                        new ZLinkStateLane(Runnable::run))) {
            await(runtime.start(RoutingId.from("resumed-owner")));
            assertTrue(await(runtime.renewOwnerLeaseOnce()));
            var owner = runtime.currentOwnerToken();
            var first = runtime.startCreation();
            var second = runtime.startCreation();

            store.available = false;
            assertFalse(await(runtime.renewOwnerLeaseOnce()));
            time.advance(INTERVAL.plus(RENEW_TIMEOUT).plusNanos(1));
            assertFalse(runtime.isOwnerAdmissionOpen());
            var firstWait = first.awaitOpen(Long.MAX_VALUE).toCompletableFuture();
            var secondWait = second.awaitOpen(Long.MAX_VALUE).toCompletableFuture();
            assertFalse(firstWait.isDone());
            assertFalse(secondWait.isDone());

            store.available = true;
            assertTrue(await(runtime.renewOwnerLeaseOnce()));
            firstWait.get(5, TimeUnit.SECONDS);
            secondWait.get(5, TimeUnit.SECONDS);
            assertEquals(owner, runtime.currentOwnerToken());
        }
    }

    @Test
    void acceptedActorAndUserSpotCreationResumeOnce() throws Exception {
        ACTOR_FACTORIES.set(0);
        SPOT_FACTORIES.set(0);
        var time = new ZLinkManualElapsedTime(0);
        var store = new CreationStore();
        var repository = new ZLinkProviderLocationRepository(store);
        time.advance(INTERVAL);
        var locationRuntime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(repository),
                        "accepted-creation-owner",
                        TTL,
                        INTERVAL,
                        RENEW_TIMEOUT,
                        ISOLATION,
                        true,
                        time,
                        new ZLinkLocationFirstHeartbeatTest.RecordingScheduler(),
                        new ZLinkStateLane(Runnable::run));
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        options.configureLocations().setOwnerLeaseTtl(TTL);
        options.configureLocations().setOwnerLeaseRenewInterval(INTERVAL);
        options.configureLocations().setOwnerLeaseRenewTimeout(RENEW_TIMEOUT);
        options.configureLocations().setOwnerIsolationTimeout(ISOLATION);
        options.addRouteMesh(MESH)
                .listen("inproc://" + MESH)
                .setRoutingIdPrefix("accepted-node")
                .setSpotCapacity(100)
                .objects()
                .server()
                .addEntrySpot(ActorCreationEntry.class)
                .addActorFactory(
                        "member",
                        TestActor.class,
                        TestActorFactory.class,
                        factory -> factory.disableRelocation())
                .addSpotFactory(
                        "user-spot", TestUserSpot.class, factory -> factory.disableRelocation());

        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                        options,
                        new ZLinkJavaBackendAdapterFactory(),
                        systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator
                                .reflection(),
                        null,
                        new ZLinkFrameworkRuntimeTestAccess.Construction()
                                .hostLocationStore(repository)
                                .locationRuntime(locationRuntime))) {
            await(ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime));
            assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)));
            var owner = locationRuntime.currentOwnerToken();
            holdAcceptedCreate(
                    runtime,
                    locationRuntime,
                    time,
                    store,
                    ZLinkAuthorityKeyCodec.storeKey(ZLinkAuthorityKeyCodec.actor("held-actor"))
                            .value(),
                    () -> runtime.actorManager().create("held-actor", "member").submit(),
                    ACTOR_FACTORIES,
                    owner);
            holdAcceptedCreate(
                    runtime,
                    locationRuntime,
                    time,
                    store,
                    ZLinkAuthorityKeyCodec.storeKey(ZLinkAuthorityKeyCodec.spot("held-spot"))
                            .value(),
                    () -> runtime.spotManager().getOrCreate("held-spot", "user-spot").submit(),
                    SPOT_FACTORIES,
                    owner);

            int factoryCallsBeforeDeadline = ACTOR_FACTORIES.get();
            var deadlineGate =
                    store.hold(
                            ZLinkAuthorityKeyCodec.storeKey(
                                            ZLinkAuthorityKeyCodec.actor("deadline-actor"))
                                    .value());
            var deadlineCreation =
                    runtime.actorManager()
                            .getOrCreate("deadline-actor", "member")
                            .timeout(Duration.ofSeconds(2))
                            .submit()
                            .toCompletableFuture();
            deadlineGate.entered().get(5, TimeUnit.SECONDS);
            store.available = false;
            assertFalse(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)));
            time.advance(INTERVAL.plus(RENEW_TIMEOUT).plusNanos(1));
            assertFalse(locationRuntime.isOwnerAdmissionOpen());
            store.available = true;
            deadlineGate.release().complete(null);
            var deadlineFailure =
                    assertInstanceOf(
                            ExecutionException.class,
                            org.junit.jupiter.api.Assertions.assertThrows(
                                    ExecutionException.class,
                                    () -> deadlineCreation.get(5, TimeUnit.SECONDS)));
            assertEquals(
                    ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                    assertInstanceOf(ZLinkFrameworkException.class, deadlineFailure.getCause())
                            .kind());
            assertEquals(factoryCallsBeforeDeadline, ACTOR_FACTORIES.get());
            assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)));
            await(runtime.actorManager().create("deadline-actor", "member").submit());
            assertEquals(factoryCallsBeforeDeadline + 1, ACTOR_FACTORIES.get());
        }
    }

    @Test
    void aLocalActorWaitingForAdmissionObservesLossBeforeAbortReplies() throws Exception {
        try (var fixture = startRuntime("waiting-actor-term")) {
            String id = "unsent-paused-actor";
            var key = ZLinkAuthorityKeyCodec.storeKey(ZLinkAuthorityKeyCodec.actor(id)).value();
            var gate = fixture.store().hold(key);
            var abortReply = new CompletableFuture<Void>();
            gate.abortReply = abortReply;
            var call =
                    fixture.runtime()
                            .actorManager()
                            .create(id, "member")
                            .timeout(Duration.ofSeconds(30))
                            .submit()
                            .toCompletableFuture();
            try {
                await(gate.entered());
                fixture.store().available = false;
                assertFalse(
                        await(
                                ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(
                                        fixture.runtime())));
                fixture.time().advance(INTERVAL.plus(RENEW_TIMEOUT).plusNanos(1));
                assertFalse(fixture.locationRuntime().isOwnerAdmissionOpen());
                fixture.store().available = true;
                gate.release().complete(null);
                ZLinkLocationRuntimeTestAccess.replaceStore(fixture.locationRuntime());
                await(gate.abortEntered);
                var error =
                        org.junit.jupiter.api.Assertions.assertThrows(
                                ExecutionException.class, () -> call.get(5, TimeUnit.SECONDS));
                assertEquals(
                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                        assertInstanceOf(ZLinkFrameworkException.class, error.getCause()).kind());
                assertFalse(abortReply.isDone());
            } finally {
                gate.release().complete(null);
                abortReply.complete(null);
            }
            await(gate.aborted);
        }
    }

    @Test
    void acceptedActorDeadlineAbortsAReservationHeldUntilAdmissionCloses() throws Exception {
        ACTOR_FACTORIES.set(0);
        try (var fixture = startRuntime("accepted-creation-deadline-owner")) {
            String actorId = "held-deadline-actor";
            String key =
                    ZLinkAuthorityKeyCodec.storeKey(ZLinkAuthorityKeyCodec.actor(actorId)).value();
            var gate = fixture.store().hold(key);
            var creation =
                    fixture.runtime()
                            .actorManager()
                            .getOrCreate(actorId, "member")
                            .timeout(Duration.ofSeconds(2))
                            .submit()
                            .toCompletableFuture();
            gate.entered().get(5, TimeUnit.SECONDS);
            fixture.store().available = false;
            assertFalse(
                    await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(fixture.runtime())));
            fixture.time().advance(INTERVAL.plus(RENEW_TIMEOUT).plusNanos(1));
            assertFalse(fixture.locationRuntime().isOwnerAdmissionOpen());
            gate.release().complete(null);
            fixture.store().available = true;

            var failure =
                    assertInstanceOf(
                            ExecutionException.class,
                            org.junit.jupiter.api.Assertions.assertThrows(
                                    ExecutionException.class,
                                    () -> creation.get(5, TimeUnit.SECONDS)));
            assertEquals(
                    ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            assertEquals(0, ACTOR_FACTORIES.get());
            assertTrue(
                    await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(fixture.runtime())));
            await(fixture.runtime().actorManager().create(actorId, "member").submit());
            assertEquals(1, ACTOR_FACTORIES.get());
        }
    }

    @Test
    void acceptedUserSpotEndsWithOwnerLossAfterAbortingItsHeldReservation() throws Exception {
        SPOT_FACTORIES.set(0);
        try (var fixture = startRuntime("accepted-creation-lost-owner")) {
            var currentNode =
                    fixture.locations()
                            .listMeshNodes(MESH, ZLinkPageRequest.firstPage())
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS)
                            .items()
                            .getFirst();
            fixture.locationRuntime()
                    .meshNodesListed(
                            MESH,
                            List.of(
                                    new ZLinkMeshNodeDescriptor(
                                            currentNode.meshName(),
                                            RoutingId.from("accepted-other-owner-node"),
                                            currentNode.lifecycleGeneration(),
                                            currentNode.descriptorRevision(),
                                            currentNode.endpoint(),
                                            currentNode.channelWeights(),
                                            currentNode.applicationVersion(),
                                            currentNode.objectCapabilities(),
                                            currentNode.objectRole(),
                                            currentNode.entrySpotId(),
                                            currentNode.placementWeight(),
                                            currentNode.capacity(),
                                            currentNode.activationConcurrency(),
                                            currentNode.maintenanceWave(),
                                            currentNode.state(),
                                            currentNode.securityIdentity(),
                                            "accepted-other-owner",
                                            currentNode.leaseGeneration(),
                                            currentNode.updatedAt())));
            ZLinkLocationRuntimeTestAccess.runOnStateLane(fixture.locationRuntime(), () -> {});
            String spotId = "held-lost-spot";
            String key =
                    ZLinkAuthorityKeyCodec.storeKey(ZLinkAuthorityKeyCodec.spot(spotId)).value();
            var ownerCreation = fixture.locationRuntime().startCreation();
            var gate = fixture.store().hold(key);
            var creation =
                    fixture.runtime()
                            .spotManager()
                            .getOrCreate(spotId, "user-spot")
                            .timeout(Duration.ofSeconds(10))
                            .submit()
                            .toCompletableFuture();
            gate.entered().get(5, TimeUnit.SECONDS);
            fixture.store().available = false;
            assertFalse(
                    await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(fixture.runtime())));
            fixture.time().advance(INTERVAL.plus(RENEW_TIMEOUT).plus(ISOLATION));
            assertFalse(fixture.locationRuntime().isOwnerAdmissionOpen());
            var ownerWait = ownerCreation.awaitOpen(Long.MAX_VALUE);
            // A closed lease is discarded after its separate confirmation delay.
            fixture.time().advance(Duration.ofSeconds(15));
            assertFalse(fixture.locationRuntime().isOwnerAdmissionOpen());
            var ownerFailure =
                    assertInstanceOf(
                            ExecutionException.class,
                            org.junit.jupiter.api.Assertions.assertThrows(
                                    ExecutionException.class,
                                    () ->
                                            ownerWait
                                                    .toCompletableFuture()
                                                    .get(5, TimeUnit.SECONDS)));
            assertEquals(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    assertInstanceOf(ZLinkFrameworkException.class, ownerFailure.getCause())
                            .kind());
            fixture.store().available = true;
            gate.release().complete(null);

            var failure =
                    assertInstanceOf(
                            ExecutionException.class,
                            org.junit.jupiter.api.Assertions.assertThrows(
                                    ExecutionException.class,
                                    () -> creation.get(5, TimeUnit.SECONDS)));
            assertEquals(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            assertEquals(0, SPOT_FACTORIES.get());
            await(gate.aborted);
            assertTrue(
                    await(
                                    fixture.locations()
                                            .read(ZLinkAuthorityKeyCodec.spot(spotId), () -> false))
                            instanceof ZLinkAuthorityMissing);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aRenewalCleansUpAnUnansweredAbortWithoutChangingTheCallerFailure(boolean actor)
            throws Exception {
        try (var fixture = startRuntime("pending-reservation-owner")) {
            String id = "unanswered-abort";
            String key = actor ? ZLinkAuthorityKeyCodec.actor(id) : ZLinkAuthorityKeyCodec.spot(id);
            var gate = fixture.store().hold(ZLinkAuthorityKeyCodec.storeKey(key).value());
            var runtime = fixture.runtime();
            var host = fixture.locationRuntime();
            var owner = host.currentOwnerToken();
            CompletionStage<?> call =
                    actor
                            ? runtime.actorManager().create(id, "member").submit()
                            : runtime.spotManager().getOrCreate(id, "user-spot").submit();
            await(gate.entered());
            fixture.store().available = false;
            assertFalse(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)));
            fixture.time().advance(INTERVAL.plus(RENEW_TIMEOUT).plusNanos(1));
            assertFalse(host.isOwnerAdmissionOpen());
            fixture.store().available = true;
            gate.failFirstAbort = true;
            gate.release().complete(null);
            var caller = call.toCompletableFuture();
            assertTrue(caller.cancel(false));
            await(gate.failedAbort);
            assertEquals(1, gate.abortAttempts.get());
            assertTrue(caller.isCancelled());
            assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)));
            assertEquals(owner, host.currentOwnerToken());
            assertEquals(2, gate.abortAttempts.get());
            assertInstanceOf(
                    ZLinkAuthorityMissing.class, await(fixture.locations().read(key, () -> false)));
            if (actor) await(runtime.actorManager().create(id, "member").submit());
            else await(runtime.spotManager().getOrCreate(id, "user-spot").submit());
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
        "true,true",
        "false,true",
        "true,false",
        "false,false"
    })
    void aLateConflictCannotRegisterAFinishedCreation(boolean actor, boolean cancel)
            throws Exception {
        try (var fixture = startRuntime("late-conflict")) {
            String id = "late-conflict";
            var store = fixture.store();
            store.conflictKey =
                    ZLinkAuthorityKeyCodec.storeKey(
                                    actor
                                            ? ZLinkAuthorityKeyCodec.actor(id)
                                            : ZLinkAuthorityKeyCodec.spot(id))
                            .value();
            var runtime = fixture.runtime();
            Duration timeout = Duration.ofSeconds(2);
            CompletableFuture<?> request =
                    actor
                            ? runtime.actorManager()
                                    .create(id, "member")
                                    .timeout(timeout)
                                    .submit()
                                    .toCompletableFuture()
                            : runtime.spotManager()
                                    .getOrCreate(id, "user-spot")
                                    .timeout(timeout)
                                    .submit()
                                    .toCompletableFuture();
            store.conflicting.get(5, TimeUnit.SECONDS);
            if (cancel) assertTrue(request.cancel(false));
            else {
                var failure =
                        org.junit.jupiter.api.Assertions.assertThrows(
                                ExecutionException.class, () -> await(request));
                assertEquals(
                        ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                        assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            }
            assertEquals(
                    0, ZLinkLocationRuntimeTestAccess.pendingCreations(fixture.locationRuntime()));
            store.conflict.complete(
                    new systems.zlink.framework.locationprovider.ZLinkStoreWriteConflict(
                            java.time.Instant.now()));
            if (cancel) {
                try {
                    store.conflictResolutionRead.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
                    store.retriedReserve.get(5, TimeUnit.SECONDS);
                } catch (java.util.concurrent.TimeoutException expectedNoRetry) {
                    // The canceled operation's deadline closes the observation window.
                }
            }
            assertEquals(
                    0, ZLinkLocationRuntimeTestAccess.pendingCreations(fixture.locationRuntime()));
            assertEquals(1, store.reserves.get());
        }
    }

    @Test
    void cancellationAfterReserveRetryStartsCannotWriteAnotherReservation() throws Exception {
        try (var fixture = startRuntime("late-conflict-retry-read")) {
            String id = "late-conflict-retry-read";
            var store = fixture.store();
            store.conflictKey =
                    ZLinkAuthorityKeyCodec.storeKey(ZLinkAuthorityKeyCodec.spot(id)).value();
            var request =
                    fixture.runtime()
                            .spotManager()
                            .getOrCreate(id, "user-spot")
                            .timeout(Duration.ofSeconds(30))
                            .submit()
                            .toCompletableFuture();
            store.conflicting.get(5, TimeUnit.SECONDS);
            store.conflict.complete(
                    new systems.zlink.framework.locationprovider.ZLinkStoreWriteConflict(
                            java.time.Instant.now()));
            store.retryReadEntered.get(5, TimeUnit.SECONDS);

            assertTrue(request.cancel(false));
            store.retryReadRelease.complete(null);
            store.retryReadFinished.get(5, TimeUnit.SECONDS);

            assertEquals(
                    0, ZLinkLocationRuntimeTestAccess.pendingCreations(fixture.locationRuntime()));
            assertEquals(1, store.reserves.get());
        }
    }

    @Test
    void actorCancellationAfterReserveRetryStartsCannotWriteAnotherReservation() throws Exception {
        try (var fixture = startRuntime("late-actor-conflict-retry-read")) {
            String id = "late-actor-conflict-retry-read";
            var store = fixture.store();
            store.conflictKey =
                    ZLinkAuthorityKeyCodec.storeKey(ZLinkAuthorityKeyCodec.actor(id)).value();
            var request =
                    fixture.runtime()
                            .actorManager()
                            .create(id, "member")
                            .timeout(Duration.ofSeconds(30))
                            .submit()
                            .toCompletableFuture();
            store.conflicting.get(5, TimeUnit.SECONDS);
            store.conflict.complete(
                    new systems.zlink.framework.locationprovider.ZLinkStoreWriteConflict(
                            java.time.Instant.now()));
            store.retryReadEntered.get(5, TimeUnit.SECONDS);

            assertTrue(request.cancel(false));
            store.retryReadRelease.complete(null);
            store.retryReadFinished.get(5, TimeUnit.SECONDS);

            assertEquals(
                    0, ZLinkLocationRuntimeTestAccess.pendingCreations(fixture.locationRuntime()));
            assertEquals(1, store.reserves.get());
        }
    }

    @Test
    void rejectedLargeUserSpotRequestReleasesCreationTracking() throws Exception {
        try (var fixture = startRuntime("unsubmitted-spot-owner")) {
            var submission =
                    fixture.runtime()
                            .spotManager()
                            .create("user-spot")
                            .request("x".repeat(1024 * 1024))
                            .submit();
            var failure =
                    org.junit.jupiter.api.Assertions.assertThrows(
                            ExecutionException.class, () -> await(submission));
            assertInstanceOf(IllegalArgumentException.class, failure.getCause());
            assertEquals(
                    0, ZLinkLocationRuntimeTestAccess.pendingCreations(fixture.locationRuntime()));
        }
    }

    @Test
    void getOrCreateReleasesRequesterTrackingForExistingActors() throws Exception {
        try (var fixture = startRuntime("existing-actor-owner")) {
            var manager = fixture.runtime().actorManager();
            await(manager.create("existing-actor", "member").submit());
            for (int i = 0; i < 3; i++) {
                assertInstanceOf(
                        systems.zlink.framework.actors.ZLinkActorCreateResult.Existing.class,
                        await(manager.getOrCreate("existing-actor", "member").submit()));
                assertEquals(
                        0,
                        ZLinkLocationRuntimeTestAccess.pendingCreations(fixture.locationRuntime()));
            }
        }
    }

    @Test
    void cancelingAPublicActorCreationReleasesItsPausedReservation() throws Exception {
        ACTOR_FACTORIES.set(0);
        try (var fixture = startRuntime("accepted-canceled-owner")) {
            var actorId = "canceled-actor";
            var gate =
                    fixture.store()
                            .hold(
                                    ZLinkAuthorityKeyCodec.storeKey(
                                                    ZLinkAuthorityKeyCodec.actor(actorId))
                                            .value());
            var operation =
                    fixture.runtime()
                            .actorManager()
                            .create(actorId, "member")
                            .submit()
                            .toCompletableFuture();
            gate.entered().get(5, TimeUnit.SECONDS);
            fixture.store().available = false;
            assertFalse(
                    await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(fixture.runtime())));
            fixture.time().advance(INTERVAL.plus(RENEW_TIMEOUT).plusNanos(1));
            assertFalse(fixture.locationRuntime().isOwnerAdmissionOpen());
            fixture.store().available = true;
            gate.release().complete(null);
            assertFalse(operation.isDone());
            assertTrue(operation.cancel(false));
            gate.aborted.get(5, TimeUnit.SECONDS);
            assertTrue(operation.isCancelled());
            assertEquals(
                    0, ZLinkLocationRuntimeTestAccess.pendingCreations(fixture.locationRuntime()));
            assertTrue(
                    await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(fixture.runtime())));
            await(fixture.runtime().actorManager().create(actorId, "member").submit());
            assertEquals(1, ACTOR_FACTORIES.get());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aFinishedCreationCanBeRegisteredAgain(boolean actor) throws Exception {
        try (var fixture = startRuntime("canceled-store-reply")) {
            String id = "canceled-store-reply";
            String key =
                    ZLinkAuthorityKeyCodec.storeKey(
                                    actor
                                            ? ZLinkAuthorityKeyCodec.actor(id)
                                            : ZLinkAuthorityKeyCodec.spot(id))
                            .value();
            var gate = fixture.store().hold(key);
            gate.checkCancellationOnReturn = true;
            var runtime = fixture.runtime();
            var request =
                    (actor
                                    ? runtime.actorManager().create(id, "member").submit()
                                    : runtime.spotManager().getOrCreate(id, "user-spot").submit())
                            .toCompletableFuture();

            gate.entered().get(5, TimeUnit.SECONDS);
            assertTrue(request.cancel(false));
            gate.release().complete(null);
            gate.aborted.get(5, TimeUnit.SECONDS);

            assertInstanceOf(
                    ZLinkAuthorityMissing.class,
                    await(
                            fixture.locations()
                                    .read(
                                            actor
                                                    ? ZLinkAuthorityKeyCodec.actor(id)
                                                    : ZLinkAuthorityKeyCodec.spot(id),
                                            () -> false)));
            if (actor) await(runtime.actorManager().create(id, "member").submit());
            else await(runtime.spotManager().getOrCreate(id, "user-spot").submit());
        }
    }

    private static RuntimeFixture startRuntime(String owner) throws Exception {
        var time = new ZLinkManualElapsedTime(0);
        var store = new CreationStore();
        var repository = new ZLinkProviderLocationRepository(store);
        time.advance(INTERVAL);
        var locationRuntime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(repository),
                        owner,
                        TTL,
                        INTERVAL,
                        RENEW_TIMEOUT,
                        ISOLATION,
                        true,
                        time,
                        new ZLinkLocationFirstHeartbeatTest.RecordingScheduler(),
                        new ZLinkStateLane(Runnable::run));
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        options.configureLocations().setOwnerLeaseTtl(TTL);
        options.configureLocations().setOwnerLeaseRenewInterval(INTERVAL);
        options.configureLocations().setOwnerLeaseRenewTimeout(RENEW_TIMEOUT);
        options.configureLocations().setOwnerIsolationTimeout(ISOLATION);
        options.addRouteMesh(MESH)
                .listen("inproc://" + MESH)
                .setRoutingIdPrefix("accepted-node")
                .setSpotCapacity(100)
                .objects()
                .server()
                .addEntrySpot(ActorCreationEntry.class)
                .addActorFactory(
                        "member",
                        TestActor.class,
                        TestActorFactory.class,
                        factory -> factory.disableRelocation())
                .addSpotFactory(
                        "user-spot", TestUserSpot.class, factory -> factory.disableRelocation());
        var runtime =
                ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                        options,
                        new ZLinkJavaBackendAdapterFactory(),
                        systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator
                                .reflection(),
                        null,
                        new ZLinkFrameworkRuntimeTestAccess.Construction()
                                .hostLocationStore(repository)
                                .locationRuntime(locationRuntime));
        await(ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime));
        assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)));
        return new RuntimeFixture(runtime, locationRuntime, time, store, repository);
    }

    private record RuntimeFixture(
            ZLinkFrameworkRuntime runtime,
            ZLinkLocationRuntime locationRuntime,
            ZLinkManualElapsedTime time,
            CreationStore store,
            ZLinkProviderLocationRepository locations)
            implements AutoCloseable {
        @Override
        public void close() {
            runtime.close();
        }
    }

    private static void holdAcceptedCreate(
            ZLinkFrameworkRuntime runtime,
            ZLinkLocationRuntime locationRuntime,
            ZLinkManualElapsedTime time,
            CreationStore store,
            String authorityKey,
            java.util.function.Supplier<CompletionStage<?>> start,
            AtomicInteger factoryCalls,
            systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken owner)
            throws Exception {
        var gate = store.hold(authorityKey);
        var creation = start.get().toCompletableFuture();
        gate.entered().get(5, TimeUnit.SECONDS);
        store.available = false;
        assertFalse(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)));
        time.advance(INTERVAL.plus(RENEW_TIMEOUT).plusNanos(1));
        assertFalse(locationRuntime.isOwnerAdmissionOpen());
        gate.release().complete(null);
        assertFalse(creation.isDone());
        assertEquals(0, factoryCalls.get());

        store.available = true;
        assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)));
        creation.get(10, TimeUnit.SECONDS);
        assertEquals(1, factoryCalls.get());
        assertEquals(owner, locationRuntime.currentOwnerToken());
    }

    public static final class ActorCreationEntry implements ZLinkEntrySpot<ZLinkActor> {
        private final ZLinkEntrySpotContext context;

        public ActorCreationEntry(ZLinkEntrySpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkEntrySpotContext context() {
            return context;
        }

        @Override
        public java.util.concurrent.CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
            return java.util.concurrent.CompletableFuture.completedFuture(null);
        }

        @Override
        public java.util.concurrent.CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
            return java.util.concurrent.CompletableFuture.completedFuture(null);
        }
    }

    public static final class TestActor implements ZLinkActor {
        private final ZLinkActorContext context;

        TestActor(ZLinkActorContext context) {
            this.context = context;
        }

        @Override
        public ZLinkActorContext context() {
            return context;
        }
    }

    public static final class TestActorFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            ACTOR_FACTORIES.incrementAndGet();
            return CompletableFuture.completedFuture(new TestActor(context));
        }
    }

    public static final class TestUserSpot implements ZLinkSpot<ZLinkActor> {
        private final ZLinkSpotContext context;

        public TestUserSpot(ZLinkSpotContext context) {
            this.context = context;
            SPOT_FACTORIES.incrementAndGet();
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
        public CompletionStage<systems.zlink.framework.spots.ZLinkSpotCreateResponse> onCreate(
                ZLinkMessage request) {
            return CompletableFuture.completedFuture(
                    systems.zlink.framework.spots.ZLinkSpotCreateResponse.accept());
        }
    }

    private static final class CreationStore implements ZLinkLocationStore {
        private final ZLinkLocationStore inner = new ZLinkInMemoryProviderLocationStore();
        private volatile boolean available = true;
        private volatile Hold hold;
        private String conflictKey;
        final AtomicInteger reserves = new AtomicInteger();
        private final java.util.concurrent.atomic.AtomicBoolean conflictReturned =
                new java.util.concurrent.atomic.AtomicBoolean();
        private final AtomicInteger conflictKeyReads = new AtomicInteger();
        final CompletableFuture<Void> retryReadEntered = new CompletableFuture<>();
        final CompletableFuture<Void> retryReadRelease = new CompletableFuture<>();
        final CompletableFuture<Void> retryReadFinished = new CompletableFuture<>();
        final CompletableFuture<Void> conflicting = new CompletableFuture<>();
        final CompletableFuture<Void> conflictResolutionRead = new CompletableFuture<>();
        final CompletableFuture<Void> retriedReserve = new CompletableFuture<>();
        final CompletableFuture<ZLinkStoreWriteResult> conflict = new CompletableFuture<>();

        Hold hold(String key) {
            var next = new Hold(key);
            hold = next;
            return next;
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            if (key.value().equals(conflictKey) && conflictReturned.get()) {
                conflictResolutionRead.complete(null);
                if (conflictKeyReads.incrementAndGet() == 2) {
                    retryReadEntered.complete(null);
                    return retryReadRelease
                            .thenCompose(
                                    ignored ->
                                            available
                                                    ? inner.read(key, cancellation)
                                                    : CompletableFuture.failedFuture(
                                                            new IllegalStateException(
                                                                    "Store paused")))
                            .whenComplete((ignored, failure) -> retryReadFinished.complete(null));
                }
            }
            return available
                    ? inner.read(key, cancellation)
                    : CompletableFuture.failedFuture(new IllegalStateException("Store paused"));
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            if (!available)
                return CompletableFuture.failedFuture(new IllegalStateException("Store paused"));
            if (conflictKey != null
                    && request.mutations().stream()
                            .anyMatch(
                                    m ->
                                            m instanceof ZLinkStorePut put
                                                    && put.key().value().equals(conflictKey))) {
                if (reserves.incrementAndGet() > 1) retriedReserve.complete(null);
                if (conflictReturned.compareAndSet(false, true)) {
                    conflicting.complete(null);
                    return conflict;
                }
            }
            Hold current = hold;
            boolean aborting =
                    current != null
                            && request.mutations().stream()
                                    .anyMatch(
                                            m ->
                                                    m instanceof ZLinkStoreDelete delete
                                                            && delete.key()
                                                                    .value()
                                                                    .equals(current.key()));
            if (aborting && current.abortReply != null) {
                current.abortEntered.complete(null);
                return current.abortReply
                        .thenCompose(ignored -> inner.write(request, cancellation))
                        .whenComplete(
                                (result, failure) -> {
                                    if (result instanceof ZLinkStoreWriteApplied)
                                        current.aborted.complete(null);
                                });
            }
            if (aborting
                    && current.abortAttempts.incrementAndGet() == 1
                    && current.failFirstAbort) {
                current.failedAbort.complete(null);
                return CompletableFuture.failedFuture(
                        new IllegalStateException("Abort was unanswered"));
            }
            return inner.write(request, cancellation)
                    .thenCompose(
                            result -> {
                                if (aborting && result instanceof ZLinkStoreWriteApplied)
                                    current.aborted.complete(null);
                                boolean matches =
                                        result instanceof ZLinkStoreWriteApplied
                                                && current != null
                                                && request.mutations().stream()
                                                        .filter(ZLinkStorePut.class::isInstance)
                                                        .map(ZLinkStorePut.class::cast)
                                                        .anyMatch(
                                                                put ->
                                                                        put.key()
                                                                                .value()
                                                                                .equals(
                                                                                        current
                                                                                                .key()));
                                if (!matches || !current.claim())
                                    return CompletableFuture.completedFuture(result);
                                current.entered().complete(null);
                                return current.release()
                                        .thenApply(
                                                ignored -> {
                                                    if (current.checkCancellationOnReturn
                                                            && cancellation
                                                                    .isCancellationRequested())
                                                        throw new java.util.concurrent
                                                                .CancellationException(
                                                                "Store operation canceled");
                                                    return result;
                                                });
                            });
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return available
                    ? inner.scan(request, cancellation)
                    : CompletableFuture.failedFuture(new IllegalStateException("Store paused"));
        }
    }

    private static final class Hold {
        private final String key;
        private final AtomicInteger claimed = new AtomicInteger();
        private final CompletableFuture<Void> entered = new CompletableFuture<>();
        private final CompletableFuture<Void> aborted = new CompletableFuture<>();
        private volatile CompletableFuture<Void> abortReply;
        private final CompletableFuture<Void> abortEntered = new CompletableFuture<>();
        private volatile boolean failFirstAbort;
        private volatile boolean checkCancellationOnReturn;
        private final AtomicInteger abortAttempts = new AtomicInteger();
        private final CompletableFuture<Void> failedAbort = new CompletableFuture<>();
        private final CompletableFuture<Void> release = new CompletableFuture<>();

        Hold(String key) {
            this.key = key;
        }

        String key() {
            return key;
        }

        boolean claim() {
            return claimed.compareAndSet(0, 1);
        }

        CompletableFuture<Void> entered() {
            return entered;
        }

        CompletableFuture<Void> release() {
            return release;
        }
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(10, TimeUnit.SECONDS);
    }
}
