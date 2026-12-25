package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.*;

import static systems.zlink.framework.runtime.spots.ZLinkRemoteSpotRequestFixture.intercept;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.eventing.PollEventFlags;
import systems.zlink.contracts.eventing.PollEvents;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.sockets.RecvFlags;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.ActorRef;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.actors.ZLinkActorJoinCompletion;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.ZLinkLocationPage;
import systems.zlink.framework.locations.ZLinkPageRequest;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.InMemoryRelocationStore;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntime;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.binding.ZLinkJavaRawMeshNodeTesting;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterProvider;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityDelete;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityExpectation;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMutation;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityPut;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkCreationOperationTerminal;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReservation;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReservationRequest;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseReleaseResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation;
import systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.runtime.locations.ZLinkRegisteredLocationStores;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotActorRequestHandler;
import systems.zlink.framework.spots.ZLinkEntrySpotActorSendHandler;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotActorJoinResult;
import systems.zlink.framework.spots.ZLinkSpotActorRequestHandler;
import systems.zlink.framework.spots.ZLinkSpotContext;

import zlink.framework.service.v1.ServiceWireV1.ServiceRecord;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

final class ZLinkActorDestroyContractTest {
    static final String ACTOR_ID = "destroy-player";
    private static final String ACTOR_TYPE = "player";
    static final String MESH = "destroy-mesh";
    private static final String ROOM = "destroy-room";
    private static volatile CompletableFuture<ZLinkActorJoinCompletion> roomJoin;
    private static CompletableFuture<Void> accepted;
    private static CompletableFuture<Void> release;

    @Test
    void getOrCreateWaitsForNextIncarnation() throws Exception {
        withClosingActor(
                (runtime, actor, locations) -> {
                    var next = runtime.actorManager().getOrCreate(ACTOR_ID, ACTOR_TYPE).submit();
                    assertThrows(
                            TimeoutException.class,
                            () -> next.toCompletableFuture().get(100, TimeUnit.MILLISECONDS));
                    release.complete(null);
                    assertTrue(
                            assertInstanceOf(ZLinkActorCreateResult.Created.class, await(next))
                                            .actor()
                                            .objectGeneration()
                                    > actor.objectGeneration());
                });
    }

    @Test
    void findOmitsClosingIncarnation() throws Exception {
        withClosingActor(
                (runtime, actor, locations) ->
                        assertTrue(await(runtime.actorManager().find(ACTOR_ID)).isEmpty()));
    }

    @Test
    void exclusiveCreateReportsAlreadyExistsUntilTheDestroyEnds() throws Exception {
        var locations = new ZLinkInMemoryLocationStore();
        var repository = new ZLinkProviderLocationRepository(locations);
        String key = ZLinkAuthorityKeyCodec.actor(ACTOR_ID);
        var deleteReached = new CompletableFuture<Void>();
        var releaseDelete = new CompletableFuture<Void>();
        var gated =
                intercept(
                        repository,
                        "compareExchange",
                        args -> {
                            if (!key.equals(args[0])
                                    || !(args[2] instanceof ZLinkAuthorityDelete delete))
                                return null;
                            deleteReached.complete(null);
                            return releaseDelete.thenCompose(
                                    ignored ->
                                            repository.compareExchange(
                                                    key,
                                                    (ZLinkAuthorityExpectation) args[1],
                                                    delete,
                                                    (ZLinkStoreCancellation) args[3]));
                        });
        var construction =
                new ZLinkFrameworkRuntimeTestAccess.Construction()
                        .locationStores(ZLinkRegisteredLocationStores.fromUnified(gated));
        try (var runtime = start(locations, "destroy-owner", null, construction)) {
            var manager = runtime.actorManager();
            var previous = create(runtime);
            assertAlreadyExists(manager.create(ACTOR_ID, ACTOR_TYPE).submit());
            var destroy = manager.destroy(previous).toCompletableFuture();
            try {
                await(deleteReached);
                var closing =
                        assertInstanceOf(
                                ZLinkAuthoritySnapshot.class,
                                await(repository.read(key, () -> false)));
                assertTrue(closing.actorClosing());
                assertAlreadyExists(manager.create(ACTOR_ID, ACTOR_TYPE).submit());
                assertTrue(await(destroy), "destroy returns before the record is deleted");
                releaseDelete.complete(null);
                var created = recreate(runtime);
                assertTrue(created.objectGeneration() > previous.objectGeneration());
                assertEquals(created, await(manager.find(ACTOR_ID)).orElseThrow());
            } finally {
                releaseDelete.complete(null);
            }
        }
    }

    @Test
    void exclusiveCreateWaitsForCreatingActorThenReportsAlreadyExists() throws Exception {
        var locations = new ZLinkInMemoryLocationStore();
        var repository = new ZLinkProviderLocationRepository(locations);
        var commitReached = new CompletableFuture<Void>();
        var releaseCommit = new CompletableFuture<Void>();
        var reread = new CompletableFuture<Void>();
        var gated =
                intercept(
                        repository,
                        "commit",
                        args -> {
                            commitReached.complete(null);
                            return releaseCommit.thenCompose(
                                    ignored ->
                                            args[3] instanceof Long deadline
                                                    ? repository.commit(
                                                            (ZLinkObjectReservation) args[0],
                                                            (byte[]) args[1],
                                                            (ZLinkCreationOperationTerminal)
                                                                    args[2],
                                                            deadline)
                                                    : repository.commit(
                                                            (ZLinkObjectReservation) args[0],
                                                            (byte[]) args[1],
                                                            (ZLinkCreationOperationTerminal)
                                                                    args[2],
                                                            (ZLinkStoreCancellation) args[3]));
                        });
        var construction =
                new ZLinkFrameworkRuntimeTestAccess.Construction()
                        .locationStores(
                                ZLinkRegisteredLocationStores.fromUnified(
                                        observeReservationReread(gated, commitReached, reread)));
        try (var runtime = start(locations, "destroy-owner", null, construction)) {
            var manager = runtime.actorManager();
            try {
                var first = manager.create(ACTOR_ID, ACTOR_TYPE).submit();
                await(commitReached);
                var duplicate = manager.create(ACTOR_ID, ACTOR_TYPE).submit().toCompletableFuture();
                await(CompletableFuture.anyOf(reread, duplicate));
                assertFalse(duplicate.isDone());
                releaseCommit.complete(null);
                var created = assertInstanceOf(ZLinkActorCreateResult.Created.class, await(first));
                assertAlreadyExists(duplicate);
                assertEquals(created.actor(), await(manager.find(ACTOR_ID)).orElseThrow());
            } finally {
                releaseCommit.complete(null);
            }
        }
    }

    @Test
    void followingDestroyReturnsWhileTheRestWaitsForTheOwnTurn() throws Exception {
        withClosingActor(
                (runtime, actor, locations) -> {
                    assertTrue(await(runtime.actorManager().destroy(actor)));
                    assertFalse(release.isDone());
                });
    }

    @Test
    void ownTurnReturnsAfterPublishingClosing() throws Exception {
        withClosingActor(
                (runtime, actor, locations) -> {
                    var snapshot =
                            assertInstanceOf(
                                    ZLinkAuthoritySnapshot.class,
                                    await(
                                            new ZLinkProviderLocationRepository(locations)
                                                    .read(
                                                            ZLinkAuthorityKeyCodec.actor(ACTOR_ID),
                                                            () -> false)));
                    var payload =
                            new ZLinkActorAuthorityPayloadCodec()
                                    .decode(snapshot.payload())
                                    .orElseThrow();
                    assertEquals("CLOSING", payload.state().name());
                    assertEquals(actor.objectGeneration(), snapshot.objectGeneration());
                    assertEquals(actor.nodeRid(), payload.nodeRid());
                    assertFalse(release.isDone());
                });
    }

    @Test
    void remoteDestroyObservesOwnerAndRejectsPreviousGeneration() throws Exception {
        var locations = new ZLinkInMemoryLocationStore();
        try (var owner = start(locations)) {
            var previous = create(owner);
            var endpoint = owner.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH).endpoint();
            try (var remote = start(locations, "destroy-caller", endpoint)) {
                awaitAdmittedPeers(owner, remote);
                var manager = remote.actorManager();
                assertTrue(await(manager.destroy(previous)));
                var current = recreate(owner);
                var failure =
                        assertThrows(
                                CompletionException.class,
                                () -> manager.destroy(previous).toCompletableFuture().join());
                assertEquals(
                        ZLinkFrameworkErrorKind.INVALID_OPERATION,
                        assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
                assertEquals(current, await(owner.actorManager().find(ACTOR_ID)).orElseThrow());
            }
        }
    }

    @Test
    void remoteDestroyReleasesClosingAfterOwnerLeaseEnds() throws Exception {
        var locations = new ZLinkInMemoryLocationStore();
        var repository = new ZLinkProviderLocationRepository(locations);
        String key = ZLinkAuthorityKeyCodec.actor(ACTOR_ID);
        var deleteReached = new CompletableFuture<Void>();
        var deleteProceed = new CompletableFuture<Void>();
        var deleteFailure = new IllegalStateException("injected Actor destroy Delete failure");
        var ownerRepository =
                rejectActorMutation(
                        repository,
                        mutation -> mutation instanceof ZLinkAuthorityDelete,
                        deleteFailure,
                        deleteReached,
                        deleteProceed);
        var ownerConstruction =
                new ZLinkFrameworkRuntimeTestAccess.Construction()
                        .locationStores(ZLinkRegisteredLocationStores.fromUnified(ownerRepository));
        var owner = start(locations, "destroy-owner", null, ownerConstruction);
        try {
            var actor = create(owner);
            var endpoint = owner.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH).endpoint();
            try (var caller = start(locations, "destroy-caller", endpoint)) {
                awaitAdmittedPeers(owner, caller);
                var manager = caller.actorManager();
                assertTrue(await(manager.destroy(actor)), "the owner has not deleted the record");
                await(deleteReached);
                var closing =
                        assertInstanceOf(
                                ZLinkAuthoritySnapshot.class,
                                await(repository.read(key, () -> false)));
                assertTrue(closing.actorClosing());
                var ownerToken =
                        new ZLinkLocationOwnerToken(
                                closing.ownerId(), closing.ownerLeaseGeneration());
                assertEquals(
                        ZLinkOwnerLeaseReleaseResult.RELEASED,
                        await(repository.releaseOwnerLease(ownerToken)));
                assertInstanceOf(
                        ZLinkOwnerLeaseMissing.class,
                        await(repository.readOwnerLease(closing.ownerId())));
                assertTrue(await(manager.destroy(actor)));
                assertInstanceOf(
                        ZLinkAuthorityMissing.class, await(repository.read(key, () -> false)));
            }
        } finally {
            deleteProceed.complete(null);
            if (deleteReached.isDone()) {
                var shutdown = assertThrows(RuntimeException.class, owner::close);
                assertSame(deleteFailure, shutdown.getCause());
            } else {
                owner.close();
            }
        }
    }

    /** A Closing record is an accepted destroy, whatever happens to its release (§6.8). */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void destroyOfAClosingRecordSucceedsWhenItsReleaseFails(boolean atDeadline) throws Exception {
        var locations = new ZLinkInMemoryLocationStore();
        var releaseFailure =
                atDeadline
                        ? new CancellationException("release cancelled")
                        : new IllegalStateException("injected release failure");
        var callerRepository =
                failRelease(
                        new ZLinkProviderLocationRepository(locations), atDeadline, releaseFailure);
        var callerOptions = new DefaultZLinkFrameworkOptions();
        if (atDeadline) callerOptions.setDefaultRequestTimeout(Duration.ofSeconds(1));
        var warnings = new CopyOnWriteArrayList<LogRecord>();
        var logger = Logger.getLogger(ZLinkActorRuntime.class.getPackageName());
        var handler =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        if (record.getMessage().contains("Closing record release failed"))
                            warnings.add(record);
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        logger.addHandler(handler);
        var ownerTurn = new CompletableFuture<Void>();
        try (var owner = start(locations)) {
            try {
                var actor = create(owner);
                // The owner keeps the Closing record while this turn of the Actor runs.
                ZLinkFrameworkRuntimeTestAccess.spots(owner)
                        .actorSessions()
                        .runtime()
                        .submitActorDispatch(ACTOR_ID, () -> ownerTurn);
                assertTrue(await(owner.actorManager().destroy(actor)));
                var endpoint = owner.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH).endpoint();
                try (var caller =
                        start(
                                locations,
                                "destroy-caller",
                                endpoint,
                                new ZLinkFrameworkRuntimeTestAccess.Construction()
                                        .locationStores(
                                                ZLinkRegisteredLocationStores.fromUnified(
                                                        callerRepository)),
                                new ZLinkJavaBackendAdapterFactory(),
                                callerOptions)) {
                    assertTrue(await(caller.actorManager().destroy(actor)));
                }
            } finally {
                ownerTurn.complete(null);
            }
            ZLinkTelemetryTestFence.awaitIdle();
            assertEquals(1, warnings.size());
            assertEquals(Level.WARNING, warnings.getFirst().getLevel());
            assertSame(releaseFailure, warnings.getFirst().getThrown());
        } finally {
            logger.removeHandler(handler);
        }
    }

    /** Fails each release of an ended record, at once or when the call's deadline has passed. */
    private static ZLinkLocationRepository failRelease(
            ZLinkLocationRepository delegate, boolean atDeadline, RuntimeException failure) {
        return (ZLinkLocationRepository)
                Proxy.newProxyInstance(
                        ZLinkLocationRepository.class.getClassLoader(),
                        new Class<?>[] {ZLinkLocationRepository.class},
                        (proxy, method, arguments) -> {
                            if (method.getName().equals("releaseEndedReservation")) {
                                var cancellation = (ZLinkStoreCancellation) arguments[2];
                                if (!atDeadline) throw failure;
                                while (!cancellation.isCancellationRequested()) {
                                    Thread.sleep(10);
                                }
                                return CompletableFuture.failedFuture(failure);
                            }
                            try {
                                return method.invoke(delegate, arguments);
                            } catch (InvocationTargetException invocationFailure) {
                                throw invocationFailure.getCause();
                            }
                        });
    }

    @Test
    void remoteDestroyWithoutAdmittedOwnerIsUnavailable() throws Exception {
        long testDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        var locations = new ZLinkInMemoryLocationStore();
        var repository = new ZLinkProviderLocationRepository(locations);
        String ownerRid = "destroy-owner";
        String callerRid = "destroy-caller";
        var key = ZLinkAuthorityKeyCodec.actor(ACTOR_ID);
        var deadline = new DefaultZLinkFrameworkOptions().defaultRequestTimeout();
        try (var owner =
                        start(locations, ownerRid, null, localMeshDiscovery(repository, ownerRid));
                var context = Zlink.createContext();
                var unadmittedPeer = context.createRouterSocket();
                var poller = Zlink.createPoller();
                var inbound = new Received()) {
            var actor = create(owner);
            var before =
                    assertInstanceOf(
                            ZLinkAuthoritySnapshot.class, await(repository.read(key, () -> false)));
            assertTrue(before.steadyReady());
            // The peer uses the authority's RID and leaves each HELLO unanswered.
            unadmittedPeer.setRoutingId(actor.nodeRid());
            unadmittedPeer.bind("tcp://127.0.0.1:0");
            poller.add(unadmittedPeer, 0, PollEventFlags.POLLIN);
            var events = new PollEvents(1);
            try (var caller =
                    start(
                            locations,
                            callerRid,
                            unadmittedPeer.options().lastEndpoint(),
                            localMeshDiscovery(repository, callerRid))) {
                do {
                    var remaining = Duration.ofNanos(testDeadline - System.nanoTime());
                    assertTrue(
                            remaining.isPositive() && poller.wait(events, remaining) > 0,
                            "expected caller HELLO");
                    assertTrue(unadmittedPeer.recv(inbound, RecvFlags.DONT_WAIT));
                } while (inbound.parts().getFirst().isEmpty());
                assertEquals(
                        ServiceRecord.HELLO_FIELD_NUMBER,
                        ZLinkJavaRawMeshNodeTesting.observedCommand(
                                inbound.parts().getFirst().toByteArray()));
                assertEquals(0, caller.routeMeshRuntime().snapshot(MESH).readyPeerCount());

                long started = System.nanoTime();
                var destroy = caller.actorManager().destroy(actor).toCompletableFuture();
                var failure =
                        assertThrows(
                                ExecutionException.class,
                                () ->
                                        destroy.get(
                                                testDeadline - System.nanoTime(),
                                                TimeUnit.NANOSECONDS));
                var elapsed = Duration.ofNanos(System.nanoTime() - started);

                int sent = 0;
                while (poller.wait(events, Duration.ofMillis(100)) > 0) {
                    assertTrue(unadmittedPeer.recv(inbound, RecvFlags.DONT_WAIT));
                    var header = inbound.parts().getFirst();
                    if (!header.isEmpty()
                            && ZLinkJavaRawMeshNodeTesting.observedCommand(header.toByteArray())
                                    == ServiceRecord.ACTOR_DESTROY_FIELD_NUMBER) {
                        sent++;
                    }
                }
                var after =
                        assertInstanceOf(
                                ZLinkAuthoritySnapshot.class,
                                await(repository.read(key, () -> false)));
                int commandsSent = sent;
                assertAll(
                        () ->
                                assertEquals(
                                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                                        assertInstanceOf(
                                                        ZLinkFrameworkException.class,
                                                        failure.getCause())
                                                .kind()),
                        () ->
                                assertTrue(
                                        elapsed.compareTo(deadline) < 0,
                                        () -> "destroy took " + elapsed),
                        () -> assertEquals(0, commandsSent, "command 27 count"),
                        () -> assertEquals(before.storeVersion(), after.storeVersion()),
                        () -> assertTrue(after.steadyReady()),
                        () ->
                                assertEquals(
                                        actor.objectGeneration(),
                                        await(
                                                owner.actorClient()
                                                        .requestToActor(
                                                                ACTOR_ID, new ReadGeneration())
                                                        .submit(Long.class))));
            }
        }
    }

    @Test
    void destroyRejectedInUserSpotAllowsRequestsAndDestroyAfterLeave() throws Exception {
        var joined = new CompletableFuture<ZLinkActorJoinCompletion>();
        roomJoin = joined;
        try (var runtime = start(new ZLinkInMemoryLocationStore())) {
            await(runtime.spotManager().getOrCreate(ROOM, "room").submit());
            var actor = create(runtime);
            var client = runtime.actorClient();
            var manager = runtime.actorManager();
            await(client.sendToActor(ACTOR_ID, new JoinRoom()).submit());
            assertInstanceOf(ZLinkActorJoinCompletion.Accepted.class, await(joined));

            var failure =
                    assertThrows(ExecutionException.class, () -> await(manager.destroy(actor)));
            assertEquals(
                    ZLinkFrameworkErrorKind.INVALID_OPERATION,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            assertEquals(
                    actor.objectGeneration(),
                    await(
                            client.requestToActor(ACTOR_ID, new ReadRoomGeneration())
                                    .submit(Long.class)));
            assertTrue(
                    await(client.requestToActor(ACTOR_ID, new LeaveRoom()).submit(Boolean.class)));
            assertEquals(
                    actor.objectGeneration(),
                    await(
                            client.requestToActor(ACTOR_ID, new ReadGeneration())
                                    .submit(Long.class)));
            assertTrue(await(manager.destroy(actor)));
        } finally {
            roomJoin = null;
        }
    }

    @Test
    void closingCasFailureRestoresAdmissionAndAllowsNewDestroy() throws Exception {
        var locations = new ZLinkInMemoryLocationStore();
        var delegate = new ZLinkProviderLocationRepository(locations);
        String key = ZLinkAuthorityKeyCodec.actor(ACTOR_ID);
        var rejectClosing = new AtomicBoolean(true);
        var closingFailure = new IllegalStateException("injected Actor Closing CAS failure");
        var repository =
                rejectActorMutation(
                        delegate,
                        mutation -> rejectClosing.get() && isClosingPut(mutation),
                        closingFailure);
        var construction =
                new ZLinkFrameworkRuntimeTestAccess.Construction()
                        .locationStores(ZLinkRegisteredLocationStores.fromUnified(repository));
        try (var runtime = start(locations, "destroy-owner", null, construction)) {
            var actor = create(runtime);
            var manager = runtime.actorManager();
            var first = manager.destroy(actor).toCompletableFuture();
            var failure = assertThrows(CompletionException.class, first::join);
            assertSame(closingFailure, failure.getCause());
            var snapshot =
                    assertInstanceOf(
                            ZLinkAuthoritySnapshot.class, await(delegate.read(key, () -> false)));
            assertTrue(snapshot.steadyReady());
            assertEquals(actor.objectGeneration(), snapshot.objectGeneration());
            assertEquals(
                    actor.objectGeneration(),
                    await(
                            runtime.actorClient()
                                    .requestToActor(ACTOR_ID, new ReadGeneration())
                                    .submit(Long.class)));

            rejectClosing.set(false);
            var following = manager.destroy(actor).toCompletableFuture();
            assertNotSame(first, following);
            assertTrue(await(following));
        }
    }

    @Test
    void requestDuringClosingCasIsUnavailableAndServedAfterCasFailure() throws Exception {
        var locations = new ZLinkInMemoryLocationStore();
        var delegate = new ZLinkProviderLocationRepository(locations);
        var closingFailure = new IllegalStateException("injected Actor Closing CAS failure");
        var closingReached = new CompletableFuture<Void>();
        var closingProceed = new CompletableFuture<Void>();
        var repository =
                rejectActorMutation(
                        delegate,
                        ZLinkActorDestroyContractTest::isClosingPut,
                        closingFailure,
                        closingReached,
                        closingProceed);
        var construction =
                new ZLinkFrameworkRuntimeTestAccess.Construction()
                        .locationStores(ZLinkRegisteredLocationStores.fromUnified(repository));
        try (var runtime = start(locations, "destroy-owner", null, construction)) {
            var actor = create(runtime);
            var destroying = runtime.actorManager().destroy(actor).toCompletableFuture();
            await(closingReached);

            var during =
                    runtime.actorClient()
                            .requestToActor(ACTOR_ID, new ReadGeneration())
                            .submit(Long.class)
                            .toCompletableFuture();
            Throwable rejected = null;
            try {
                during.get(10, TimeUnit.SECONDS);
            } catch (ExecutionException | TimeoutException failure) {
                rejected = failure;
            } finally {
                // Release the Closing CAS before any assertion so runtime close cannot wait on it.
                closingProceed.complete(null);
            }
            assertInstanceOf(ExecutionException.class, rejected);
            assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, frameworkFailure(rejected).kind());

            var failure = assertThrows(CompletionException.class, destroying::join);
            assertSame(closingFailure, failure.getCause());
            assertEquals(
                    actor.objectGeneration(),
                    await(
                            runtime.actorClient()
                                    .requestToActor(ACTOR_ID, new ReadGeneration())
                                    .submit(Long.class)));
        }
    }

    @Test
    void previousRefCannotDestroyReplacement() throws Exception {
        try (var runtime = start(new ZLinkInMemoryLocationStore())) {
            var manager = runtime.actorManager();
            var previous = create(runtime);
            assertTrue(await(manager.destroy(previous)));
            var current = recreate(runtime);
            var failure =
                    assertThrows(
                            CompletionException.class,
                            () -> manager.destroy(previous).toCompletableFuture().join());
            assertEquals(
                    ZLinkFrameworkErrorKind.INVALID_OPERATION,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            assertEquals(current, await(manager.find(ACTOR_ID)).orElseThrow());
        }
    }

    private static ZLinkFrameworkRuntimeTestAccess.Construction localMeshDiscovery(
            ZLinkLocationRepository repository, String localRid) {
        // Each runtime can validate its own descriptor and shares the same actor authority.
        var rid = RoutingId.from(localRid);
        var isolated =
                intercept(
                        repository,
                        "listMeshNodes",
                        args -> {
                            var listed =
                                    repository.listMeshNodes(
                                            (String) args[0], (ZLinkPageRequest) args[1]);
                            return listed.thenApply(
                                    page -> {
                                        var local =
                                                page.items().stream()
                                                        .filter(node -> node.rid().equals(rid))
                                                        .toList();
                                        return new ZLinkLocationPage<>(
                                                local, page.continuationToken());
                                    });
                        });
        return new ZLinkFrameworkRuntimeTestAccess.Construction()
                .locationStores(ZLinkRegisteredLocationStores.fromUnified(isolated));
    }

    private static ZLinkLocationRepository observeReservationReread(
            ZLinkLocationRepository repository,
            CompletableFuture<Void> gateReached,
            CompletableFuture<Void> reread) {
        var reads = new AtomicInteger();
        String key = ZLinkAuthorityKeyCodec.actor(ACTOR_ID);
        return intercept(
                repository,
                "read",
                args -> {
                    String readKey = (String) args[0];
                    if (!gateReached.isDone() || !key.equals(readKey)) return null;
                    return repository
                            .read(readKey, (ZLinkStoreCancellation) args[1])
                            .thenApply(
                                    result -> {
                                        if (result instanceof ZLinkAuthoritySnapshot
                                                && reads.incrementAndGet() == 2) {
                                            reread.complete(null);
                                        }
                                        return result;
                                    });
                });
    }

    private static void assertAlreadyExists(CompletionStage<ZLinkActorCreateResult> creation) {
        var failure = assertThrows(ExecutionException.class, () -> await(creation));
        assertEquals(ZLinkFrameworkErrorKind.ALREADY_EXISTS, frameworkFailure(failure).kind());
    }

    static boolean isClosingPut(ZLinkAuthorityMutation mutation) {
        return mutation instanceof ZLinkAuthorityPut put
                && new ZLinkActorAuthorityPayloadCodec()
                        .decode(put.payload())
                        .filter(
                                payload ->
                                        payload.state()
                                                == ZLinkActorAuthorityPayloadCodec.State.CLOSING)
                        .isPresent();
    }

    static ZLinkFrameworkException frameworkFailure(Throwable failure) {
        for (var cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof ZLinkFrameworkException framework) return framework;
        }
        return fail("no ZLinkFrameworkException in " + failure);
    }

    private static ZLinkLocationRepository rejectActorMutation(
            ZLinkLocationRepository delegate,
            Predicate<ZLinkAuthorityMutation> reject,
            RuntimeException failure) {
        return rejectActorMutation(
                delegate,
                reject,
                failure,
                new CompletableFuture<>(),
                CompletableFuture.completedFuture(null));
    }

    /**
     * Fails a matching mutation after {@code proceed}; {@code reached} completes when it arrives.
     */
    private static ZLinkLocationRepository rejectActorMutation(
            ZLinkLocationRepository delegate,
            Predicate<ZLinkAuthorityMutation> reject,
            RuntimeException failure,
            CompletableFuture<Void> reached,
            CompletionStage<Void> proceed) {
        String key = ZLinkAuthorityKeyCodec.actor(ACTOR_ID);
        return (ZLinkLocationRepository)
                Proxy.newProxyInstance(
                        ZLinkLocationRepository.class.getClassLoader(),
                        new Class<?>[] {ZLinkLocationRepository.class},
                        (proxy, method, arguments) -> {
                            if (method.getName().equals("compareExchange")
                                    && key.equals(arguments[0])
                                    && reject.test((ZLinkAuthorityMutation) arguments[2])) {
                                reached.complete(null);
                                return proceed.thenCompose(
                                        ignored -> CompletableFuture.failedFuture(failure));
                            }
                            try {
                                return method.invoke(delegate, arguments);
                            } catch (InvocationTargetException invocationFailure) {
                                throw invocationFailure.getCause();
                            }
                        });
    }

    private static void withClosingActor(ClosingCheck check) throws Exception {
        accepted = new CompletableFuture<>();
        release = new CompletableFuture<>();
        var locations = new ZLinkInMemoryLocationStore();
        try (var runtime = start(locations)) {
            var actor = create(runtime);
            try {
                await(runtime.actorClient().sendToActor(ACTOR_ID, new Destroy()).submit());
                await(accepted);
                check.run(runtime, actor, locations);
            } finally {
                release.complete(null);
            }
        }
    }

    static ActorRef create(ZLinkFrameworkRuntime runtime) throws Exception {
        return assertInstanceOf(
                        ZLinkActorCreateResult.Created.class,
                        await(runtime.actorManager().create(ACTOR_ID, ACTOR_TYPE).submit()))
                .actor();
    }

    /** Creates the next incarnation after the running destroy has ended. */
    static ActorRef recreate(ZLinkFrameworkRuntime runtime) throws Exception {
        return assertInstanceOf(
                        ZLinkActorCreateResult.Created.class,
                        await(runtime.actorManager().getOrCreate(ACTOR_ID, ACTOR_TYPE).submit()))
                .actor();
    }

    private static ZLinkFrameworkRuntime start(ZLinkInMemoryLocationStore locations)
            throws Exception {
        return start(locations, "destroy-owner", null);
    }

    private static ZLinkFrameworkRuntime start(
            ZLinkInMemoryLocationStore locations, String rid, String peerEndpoint)
            throws Exception {
        return start(
                locations, rid, peerEndpoint, new ZLinkFrameworkRuntimeTestAccess.Construction());
    }

    private static ZLinkFrameworkRuntime start(
            ZLinkInMemoryLocationStore locations,
            String rid,
            String peerEndpoint,
            ZLinkFrameworkRuntimeTestAccess.Construction construction)
            throws Exception {
        return start(
                locations,
                rid,
                peerEndpoint,
                construction,
                new ZLinkJavaBackendAdapterFactory(),
                new DefaultZLinkFrameworkOptions());
    }

    static ZLinkFrameworkRuntime start(
            ZLinkInMemoryLocationStore locations,
            String rid,
            String peerEndpoint,
            ZLinkFrameworkRuntimeTestAccess.Construction construction,
            ZLinkBackendAdapterProvider backend,
            DefaultZLinkFrameworkOptions options)
            throws Exception {
        options.addLocationStore(locations);
        options.addRelocationStore(new InMemoryRelocationStore());
        var node = options.addRouteMesh(MESH).setActorCapacity(1);
        node.listen("tcp://127.0.0.1:0").setRoutingId(RoutingId.from(rid));
        if (peerEndpoint == null) {
            var objects = node.objects().server();
            objects.addEntrySpot(Lobby.class);
            objects.addSpotFactory("room", Room.class, factory -> factory.disableRelocation());
            objects.addActorFactory(
                    ACTOR_TYPE,
                    Player.class,
                    Factory.class,
                    factory -> factory.recreateOnRelocation());
        } else {
            node.objects().client();
            node.peerConnections().connect(peerEndpoint);
        }
        var runtime =
                ZLinkFrameworkRuntimeTestAccess.startHostWithConstruction(
                        options, backend, ZLinkHandlerActivator.reflection(), null, construction);
        try {
            await(ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime));
            assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)));
            return runtime;
        } catch (Exception | Error failure) {
            runtime.close();
            throw failure;
        }
    }

    static void awaitAdmittedPeers(ZLinkFrameworkRuntime owner, ZLinkFrameworkRuntime caller) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(10),
                () -> {
                    while (owner.routeMeshRuntime().snapshot(MESH).readyPeerCount() == 0
                            || caller.routeMeshRuntime().snapshot(MESH).readyPeerCount() == 0) {
                        Thread.sleep(10);
                    }
                });
    }

    static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(10, TimeUnit.SECONDS);
    }

    private interface ClosingCheck {
        void run(
                ZLinkFrameworkRuntime runtime, ActorRef actor, ZLinkInMemoryLocationStore locations)
                throws Exception;
    }

    public record Destroy() {}

    public record ReadGeneration() {}

    public record JoinRoom() {}

    public record ReadRoomGeneration() {}

    public record LeaveRoom() {}

    public record Player(ZLinkActorContext context) implements ZLinkActor {
        @Override
        public CompletionStage<Void> onJoinCompleted(ZLinkActorJoinCompletion completion) {
            var joined = roomJoin;
            if (joined != null) {
                joined.complete(completion);
            }
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class Factory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new Player(context));
        }
    }

    public static final class Lobby implements ZLinkEntrySpot<Player> {
        private final ZLinkEntrySpotContext context;

        public Lobby(ZLinkEntrySpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkEntrySpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addHandler(DestroyHandler.class);
            context.handlers().addHandler(ReadGenerationHandler.class);
            context.handlers().addHandler(JoinRoomHandler.class);
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public record Room(ZLinkSpotContext context) implements ZLinkSpot<Player> {
        @Override
        public void configure() {
            context.handlers().addHandler(ReadRoomGenerationHandler.class);
            context.handlers().addHandler(LeaveRoomHandler.class);
        }

        @Override
        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            return CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.accept());
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class JoinRoomHandler
            implements ZLinkEntrySpotActorSendHandler<Lobby, Player, JoinRoom> {
        @Override
        public CompletionStage<Void> handle(
                Lobby spot, Player actor, ZLinkMessageContext context, JoinRoom message) {
            actor.context().joinSpot(ROOM).defer();
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class ReadRoomGenerationHandler
            implements ZLinkSpotActorRequestHandler<Room, Player, ReadRoomGeneration, Long> {
        @Override
        public CompletionStage<Long> handle(
                Room spot, Player actor, ZLinkMessageContext context, ReadRoomGeneration message) {
            return CompletableFuture.completedFuture(actor.context().objectGeneration());
        }
    }

    public static final class LeaveRoomHandler
            implements ZLinkSpotActorRequestHandler<Room, Player, LeaveRoom, Boolean> {
        @Override
        public CompletionStage<Boolean> handle(
                Room spot, Player actor, ZLinkMessageContext context, LeaveRoom message) {
            return spot.context().leaveActor(actor).thenApply(ignored -> true);
        }
    }

    public static final class ReadGenerationHandler
            implements ZLinkEntrySpotActorRequestHandler<Lobby, Player, ReadGeneration, Long> {
        @Override
        public CompletionStage<Long> handle(
                Lobby spot, Player actor, ZLinkMessageContext context, ReadGeneration message) {
            return CompletableFuture.completedFuture(actor.context().objectGeneration());
        }
    }

    public static final class DestroyHandler
            implements ZLinkEntrySpotActorSendHandler<Lobby, Player, Destroy> {
        @Override
        public CompletionStage<Void> handle(
                Lobby spot, Player actor, ZLinkMessageContext context, Destroy message) {
            return spot.context()
                    .destroyActor(actor)
                    .whenComplete(
                            (ignored, error) -> {
                                if (error == null) accepted.complete(null);
                                else accepted.completeExceptionally(error);
                            })
                    .thenCompose(ignored -> release);
        }
    }
}
