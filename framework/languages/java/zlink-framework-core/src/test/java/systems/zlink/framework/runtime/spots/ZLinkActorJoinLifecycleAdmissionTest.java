package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.*;

import static systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshotFixture.authoritySnapshot;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.*;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntime;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.locations.*;
import systems.zlink.framework.runtime.internal.relocation.ZLinkActorJoinRelocationPort;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;
import systems.zlink.framework.spots.*;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.function.Function;

final class ZLinkActorJoinLifecycleAdmissionTest {
    private static final RoutingId NODE = RoutingId.from("admission-node");
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(1);
    static final long COMPLETION_SECONDS = 5;

    @Test
    void discardedExecutionRejectsTheSuspendedCanonicalRegistrationInBothModes() throws Exception {
        for (var mode : systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode.values()) {
            try (var fixture = new Fixture<>(Room.class, mode)) {
                var entered = new CompletableFuture<Void>();
                var response = new CompletableFuture<ZLinkSpotActorJoinResult>();
                fixture.room.callback =
                        id -> {
                            entered.complete(null);
                            return response;
                        };
                var admitted = fixture.canonical(1);
                entered.get(COMPLETION_SECONDS, TimeUnit.SECONDS);
                var discarded = fixture.activation.context.execution.discardAsync();
                try {
                    assertFalse(discarded.toCompletableFuture().isDone());
                    response.complete(ZLinkSpotActorJoinResult.accept());
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    admitted.toCompletableFuture()
                                            .get(COMPLETION_SECONDS, TimeUnit.SECONDS));
                    discarded.toCompletableFuture().get(COMPLETION_SECONDS, TimeUnit.SECONDS);
                    assertEquals(0, fixture.registrations.get());
                } finally {
                    response.complete(ZLinkSpotActorJoinResult.accept());
                }
            }
        }
    }

    @Test
    void canonicalRegistrationBelongsToItsAcceptedLifecycleTurn() throws Exception {
        try (var fixture = new Fixture<>(Room.class)) {
            assertTrue(
                    fixture.canonical(1)
                            .toCompletableFuture()
                            .get(COMPLETION_SECONDS, TimeUnit.SECONDS)
                            .accepted());
            assertEquals(1, fixture.registrations.get());
            assertTrue(
                    fixture.registrationInTurn,
                    "canonical registration belongs to the accepted lifecycle turn");
        }
    }

    @Test
    void admissionReadsCommittedCloseAtExecution() throws Exception {
        try (var fixture = new Fixture<>(Room.class)) {
            var entered = new CompletableFuture<Void>();
            var release = new CompletableFuture<Void>();
            var coordinator =
                    fixture.activation.closeCoordinator(
                            () ->
                                    new ZLinkSpotCloseCoordinator(
                                            () -> CompletableFuture.completedFuture(true),
                                            List.of(),
                                            failure -> fail(failure)));
            var predecessor =
                    fixture.activation.context.enqueueLifecycle(
                            () -> {
                                entered.complete(null);
                                return systems.zlink.framework.execution.ZLinkSerialExecutionQueue
                                        .manageCurrentInTurn(release)
                                        .thenRun(coordinator::markCommitted);
                            });
            entered.get(COMPLETION_SECONDS, TimeUnit.SECONDS);
            var admission =
                    fixture.activation
                            .context
                            .enqueueJoinLifecycle(
                                    () -> {
                                        fail("Join ran after committed Close");
                                        return CompletableFuture.completedFuture(null);
                                    })
                            .toCompletableFuture();
            try {
                assertFalse(admission.isDone());
                release.complete(null);
                predecessor.toCompletableFuture().get(COMPLETION_SECONDS, TimeUnit.SECONDS);
                var failure =
                        assertThrows(
                                ExecutionException.class,
                                () -> admission.get(COMPLETION_SECONDS, TimeUnit.SECONDS));
                assertEquals(
                        systems.zlink.framework.errors.ZLinkFrameworkErrorKind.NOT_FOUND,
                        assertInstanceOf(
                                        systems.zlink.framework.errors.ZLinkFrameworkException
                                                .class,
                                        failure.getCause())
                                .kind());
            } finally {
                release.complete(null);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void localAndCanonicalCallbacksShareTheWholeLifecycleTurn(boolean canonicalFirst)
            throws Exception {
        try (var fixture = new Fixture<>(Room.class)) {
            var entered = new CompletableFuture<Void>();
            var release = new CompletableFuture<ZLinkSpotActorJoinResult>();
            fixture.room.callback =
                    id -> {
                        entered.complete(null);
                        return fixture.room.calls.size() == 1
                                ? release
                                : CompletableFuture.completedFuture(
                                        ZLinkSpotActorJoinResult.accept());
                    };
            try {
                var first = canonicalFirst ? fixture.canonical(1) : fixture.local();
                entered.get(COMPLETION_SECONDS, TimeUnit.SECONDS);
                var second = canonicalFirst ? fixture.local() : fixture.canonical(2);
                fixture.drainInfrastructure();
                assertEquals(1, fixture.room.calls.size(), "second callback entered a held turn");
                assertFalse(first.toCompletableFuture().isDone());
                assertFalse(second.toCompletableFuture().isDone());
                release.complete(ZLinkSpotActorJoinResult.accept());
                assertTrue(
                        first.toCompletableFuture()
                                .get(COMPLETION_SECONDS, TimeUnit.SECONDS)
                                .accepted());
                assertTrue(
                        second.toCompletableFuture()
                                .get(COMPLETION_SECONDS, TimeUnit.SECONDS)
                                .accepted());
                assertEquals(
                        canonicalFirst
                                ? List.of("remote-1", "local")
                                : List.of("local", "remote-2"),
                        fixture.room.calls);
            } finally {
                release.complete(ZLinkSpotActorJoinResult.accept());
            }
        }
    }

    @Test
    void canonicalCallbackPropagatesRejectionAndFailure() throws Exception {
        try (var fixture = new Fixture<>(Room.class)) {
            fixture.room.callback =
                    id -> CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.reject());
            assertFalse(
                    fixture.canonical(1)
                            .toCompletableFuture()
                            .get(COMPLETION_SECONDS, TimeUnit.SECONDS)
                            .accepted());
            var failure = new IllegalStateException("callback failure");
            fixture.room.callback = id -> CompletableFuture.failedFuture(failure);
            var result = fixture.canonical(2).toCompletableFuture();
            assertSame(
                    failure,
                    assertThrows(
                                    ExecutionException.class,
                                    () -> result.get(COMPLETION_SECONDS, TimeUnit.SECONDS))
                            .getCause());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void joinReturnsCapacityBeforeCallbackAndResultPublication(boolean canonical) throws Exception {
        try (var fixture = new Fixture<>(Room.class)) {
            var entered = new CompletableFuture<Long>();
            var release = new CompletableFuture<ZLinkSpotActorJoinResult>();
            var published = new CountDownLatch(1);
            var finishPublication = new CountDownLatch(1);
            fixture.room.callback =
                    id -> {
                        entered.complete(fixture.jobs.snapshot().queuedApplicationJobs());
                        return release;
                    };
            var result = (canonical ? fixture.canonical(1) : fixture.local()).toCompletableFuture();
            var observation =
                    result.thenRun(
                            () -> {
                                // Hold the result publisher before its lifecycle cleanup can run.
                                published.countDown();
                                try {
                                    assertTrue(
                                            finishPublication.await(
                                                    COMPLETION_SECONDS, TimeUnit.SECONDS));
                                } catch (InterruptedException interrupted) {
                                    Thread.currentThread().interrupt();
                                    throw new CompletionException(interrupted);
                                }
                            });
            try {
                entered.get(COMPLETION_SECONDS, TimeUnit.SECONDS);
                CompletableFuture.runAsync(
                        () -> release.complete(ZLinkSpotActorJoinResult.accept()));
                assertTrue(published.await(COMPLETION_SECONDS, TimeUnit.SECONDS));
                assertTrue(result.get(COMPLETION_SECONDS, TimeUnit.SECONDS).accepted());
                assertEquals(0, fixture.jobs.snapshot().reservedSupplyPermits());
                assertEquals(
                        0,
                        fixture.jobs.snapshot().queuedApplicationJobs(),
                        "a published Join result must not retain a queued application job");
                assertEquals(0L, entered.join(), "capacity must return before callback entry");
            } finally {
                finishPublication.countDown();
                release.complete(ZLinkSpotActorJoinResult.accept());
                observation.get(COMPLETION_SECONDS, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    void canonicalCapacityWaitDoesNotBlockInfrastructureAndPublishesInOrder() throws Exception {
        try (var fixture = new Fixture<>(Room.class)) {
            var permits = fixture.exhaustCapacity();
            var release = new CompletableFuture<ZLinkSpotActorJoinResult>();
            var entered = new CompletableFuture<Void>();
            fixture.room.callback =
                    id -> {
                        entered.complete(null);
                        return fixture.room.calls.size() == 1
                                ? release
                                : CompletableFuture.completedFuture(
                                        ZLinkSpotActorJoinResult.accept());
                    };
            try {
                // Run both submissions on the existing infrastructure queue. Its sentinel must
                // complete while all capacity is still held by this fixture.
                var submitted = new ArrayList<CompletionStage<ZLinkSpotActorJoinResult>>();
                fixture.activation
                        .context
                        .enqueueInfrastructureDispatch(
                                () -> {
                                    submitted.add(fixture.canonical(1));
                                    submitted.add(fixture.canonical(2));
                                    return CompletableFuture.completedFuture(null);
                                })
                        .toCompletableFuture()
                        .get(COMPLETION_SECONDS, TimeUnit.SECONDS);
                fixture.drainInfrastructure();
                assertEquals(
                        0, fixture.room.calls.size(), "capacity must precede user callback entry");
                assertEquals(2, fixture.jobs.snapshot().capacityWaiters());
                permits.removeFirst().close();
                permits.removeFirst().close();
                fixture.drainInfrastructure();
                entered.get(COMPLETION_SECONDS, TimeUnit.SECONDS);
                assertEquals(1, fixture.room.calls.size());
                assertFalse(submitted.get(1).toCompletableFuture().isDone());
                release.complete(ZLinkSpotActorJoinResult.accept());
                for (var result : submitted)
                    assertTrue(
                            result.toCompletableFuture()
                                    .get(COMPLETION_SECONDS, TimeUnit.SECONDS)
                                    .accepted());
                assertEquals(List.of("remote-1", "remote-2"), fixture.room.calls);
            } finally {
                release.complete(ZLinkSpotActorJoinResult.accept());
                permits.forEach(ZLinkApplicationJobQueue.Permit::close);
            }
            assertEquals(0, fixture.jobs.snapshot().reservedSupplyPermits());
            assertEquals(0, fixture.jobs.snapshot().queuedApplicationJobs());
        }
    }

    @Test
    void cancelledCapacityWaitAndHostDrainReturnEveryUnpublishedPermit() throws Exception {
        try (var fixture = new Fixture<>(Room.class)) {
            var permits = fixture.exhaustCapacity();
            try {
                var cancelled = fixture.local().toCompletableFuture();
                assertEquals(1, fixture.jobs.snapshot().capacityWaiters());
                assertTrue(cancelled.cancel(false));
                assertInstanceOf(
                        CancellationException.class,
                        assertThrows(CompletionException.class, cancelled::join).getCause());
                assertEquals(0, fixture.jobs.snapshot().capacityWaiters());
                var waiting = fixture.canonical(1).toCompletableFuture();
                assertEquals(1, fixture.jobs.snapshot().capacityWaiters());
                fixture.host
                        .beginDrain()
                        .toCompletableFuture()
                        .get(COMPLETION_SECONDS, TimeUnit.SECONDS);
                permits.forEach(ZLinkApplicationJobQueue.Permit::close);
                permits.clear();
                fixture.drainInfrastructure();
                var failure =
                        assertThrows(
                                ExecutionException.class,
                                () -> waiting.get(COMPLETION_SECONDS, TimeUnit.SECONDS));
                assertEquals(
                        systems.zlink.framework.errors.ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                        assertInstanceOf(
                                        systems.zlink.framework.errors.ZLinkFrameworkException
                                                .class,
                                        failure.getCause())
                                .kind());
                assertTrue(fixture.room.calls.isEmpty());
                assertEquals(0, fixture.jobs.snapshot().capacityWaiters());
                assertEquals(0, fixture.jobs.snapshot().permitsInUse());
            } finally {
                permits.forEach(ZLinkApplicationJobQueue.Permit::close);
            }
        }
    }

    static final class Fixture<T extends ZLinkSpot<ZLinkActor>> implements AutoCloseable {
        final ZLinkFrameworkRuntime framework;
        final ZLinkSpotRuntime host;
        final SpotActivation activation;
        final T room;
        final ZLinkApplicationJobQueue jobs;
        final java.util.concurrent.atomic.AtomicInteger registrations =
                new java.util.concurrent.atomic.AtomicInteger();
        volatile boolean registrationInTurn;

        Fixture(Class<T> roomType) throws Exception {
            this(
                    roomType,
                    systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode.SPOT_WIDE);
        }

        Fixture(
                Class<T> roomType,
                systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode mode)
                throws Exception {
            var options = new DefaultZLinkFrameworkOptions();
            options.addLocationStore(new ZLinkInMemoryLocationRepository());
            var node = options.addRouteMesh("join-admission");
            node.listen("inproc://join-admission-" + UUID.randomUUID()).setRoutingId(NODE);
            node.objects()
                    .server()
                    .addSpotFactory(
                            "room",
                            roomType,
                            factory -> {
                                if (mode
                                        == systems.zlink.framework.configuration
                                                .ZLinkUserSpotExecutionMode.PER_ACTOR)
                                    factory.recreateOnRelocation();
                                else factory.disableRelocation();
                                factory.executionMode(mode);
                            });
            framework = ZLinkFrameworkRuntimeTestAccess.start(options);
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(framework)
                    .toCompletableFuture()
                    .get(COMPLETION_SECONDS, TimeUnit.SECONDS);
            assertTrue(
                    ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(framework)
                            .toCompletableFuture()
                            .get(COMPLETION_SECONDS, TimeUnit.SECONDS));
            framework
                    .spotManager()
                    .getOrCreate("room-a", "room")
                    .submit()
                    .toCompletableFuture()
                    .get(COMPLETION_SECONDS, TimeUnit.SECONDS);
            host =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(
                            framework);
            activation = host.spotLifecycle().spotActivationFor("room-a");
            room = roomType.cast(activation.spot());
            jobs = options.registration().applicationJobQueue();
            var backend =
                    (ZLinkInternalSpotNode)
                            Proxy.newProxyInstance(
                                    ZLinkInternalSpotNode.class.getClassLoader(),
                                    new Class<?>[] {ZLinkInternalSpotNode.class},
                                    (proxy, method, args) ->
                                            "routingId".equals(method.getName()) ? NODE : null);
            var actors =
                    new ZLinkActorRuntime(
                            backend,
                            Map.of("player", Factory.class),
                            REQUEST_TIMEOUT,
                            new ZLinkJsonMessageSerializer());
            var authority =
                    authoritySnapshot(
                            "v1",
                            new byte[0],
                            7L,
                            2L,
                            "owner",
                            3L,
                            new ZLinkPlacementAllocation(
                                    ZLinkPlacementAllocationState.ACTIVE,
                                    ZLinkPlacementObjectKind.ACTOR,
                                    "player",
                                    new ZLinkMeshNodeDescriptorKey("join-admission", NODE),
                                    9L,
                                    ZLinkPlacementCapacityBundle.actor(1)),
                            Instant.now());
            actors.setActorJoinAuthorityStore(
                    (ZLinkLocationRepository)
                            Proxy.newProxyInstance(
                                    ZLinkLocationRepository.class.getClassLoader(),
                                    new Class<?>[] {ZLinkLocationRepository.class},
                                    (proxy, method, args) ->
                                            "read".equals(method.getName())
                                                    ? CompletableFuture.completedFuture(authority)
                                                    : null));
            actors.setActorJoinRelocationPort(
                    new ZLinkActorJoinRelocationPort() {
                        @Override
                        public CompletionStage<Void> discardTargetJoins(Object targetSpot) {
                            return CompletableFuture.completedFuture(null);
                        }

                        @Override
                        public CompletionStage<Submission> relocate(Goal goal, Duration timeout) {
                            return CompletableFuture.failedFuture(
                                    new AssertionError("not relocating"));
                        }

                        @Override
                        public void admit(Admission admission) {
                            throw new AssertionError("not legacy admission");
                        }

                        @Override
                        public void admitCanonical(
                                CanonicalAdmission admission,
                                systems.zlink.framework.runtime.mesh.ZLinkActivationAdmission.Permit
                                        admissionPermit) {
                            registrationInTurn = activation.context.serials.spotQueue.isCurrent();
                            registrations.incrementAndGet();
                            admissionPermit.close();
                        }
                    });
            host.actorAdmissions().attach(actors, host::isDraining);
        }

        CompletionStage<ZLinkSpotActorJoinResult> local() {
            return activation.admitActorJoin(() -> room.onActorJoin("local", ZLinkMessage.empty()));
        }

        CompletionStage<ZLinkSpotActorJoinResult> canonical(long sequence) {
            var actor =
                    ZLinkActorJoinStoreAdmissionTest.actorFence(
                            "remote-" + sequence, 7L, NODE, 9L, 2L, 3L);
            var target = ZLinkActorJoinStoreAdmissionTest.spotFence("room-a", 1L, NODE, 9L, 2L, 3L);
            var join =
                    ZLinkActorJoinStoreAdmissionTest.canonicalJoin(sequence, actor, false, target);
            var permit =
                    new systems.zlink.framework.runtime.mesh.ZLinkActivationAdmission(1)
                            .acquire("test");
            return activation
                    .admitCanonicalActorJoin(
                            ZLinkSpotRuntime.canonicalActorJoinRequest(join, NODE, REQUEST_TIMEOUT),
                            join,
                            new byte[0],
                            permit)
                    .whenComplete((ignored, failure) -> permit.closeIfUntransferred());
        }

        void drainInfrastructure() throws Exception {
            activation
                    .context
                    .enqueueInfrastructureDispatch(() -> CompletableFuture.completedFuture(null))
                    .toCompletableFuture()
                    .get(COMPLETION_SECONDS, TimeUnit.SECONDS);
        }

        List<ZLinkApplicationJobQueue.Permit> exhaustCapacity() {
            // Spec §3: pausable sources (REMOTE/LOCAL) wait only when job memory >= limit.
            // Acquire two permits before queueing them at the memory limit so both closes release
            // the test fixture's held backlog without allocating real payload buffers.
            long limit = jobs.jobMemoryLimitBytes();
            var first =
                    jobs.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .join();
            var second =
                    jobs.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .join();
            first.setPayloadBytes(limit);
            second.setPayloadBytes(limit);
            first.queued();
            second.queued();
            return new ArrayList<>(List.of(first, second));
        }

        @Override
        public void close() {
            framework.close();
        }
    }

    public static final class Room implements ZLinkSpot<ZLinkActor> {
        final ZLinkSpotContext context;
        final List<String> calls = new CopyOnWriteArrayList<>();
        volatile Function<String, CompletionStage<ZLinkSpotActorJoinResult>> callback =
                id -> CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.accept());

        public Room(ZLinkSpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
        }

        @Override
        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            calls.add(actorId);
            return callback.apply(actorId);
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

    public static final class Factory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.failedFuture(new AssertionError("not instantiated"));
        }
    }
}
