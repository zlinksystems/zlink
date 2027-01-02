package systems.zlink.framework.runtime.actors;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.*;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.binding.ZLinkJavaRawMeshNodeTestAccess.ReplyObserver;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterProvider;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.relocation.ZLinkAuthorityUnsettledAtStopException;
import systems.zlink.framework.runtime.internal.relocation.ZLinkSourcePreservedException;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.spots.*;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;

final class ZLinkDeferredJoinPreserveCompletionTest {
    private static final String MESH = "join-preserve-completion";
    private static final String ACTOR_ID = "preserve-player";
    private static final String ROOM_ID = "preserve-room";
    private static final RoutingId SOURCE = RoutingId.from("preserve-source");
    private static final RoutingId TARGET = RoutingId.from("preserve-target");
    private static final Duration JOIN_TIMEOUT = Duration.ofMillis(700);
    private static final Duration WAIT = Duration.ofSeconds(10);
    private static final ZLinkStoreKey ACTOR_ROW =
            ZLinkAuthorityKeyCodec.storeKey(ZLinkAuthorityKeyCodec.actor(ACTOR_ID));
    private static final ObjectMapper JSON = new ObjectMapper();
    private static volatile Observations observations;

    @AfterEach
    void clearObservations() {
        observations = null;
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void deferredCrossNodeJoinReportsDeadlineExceededWhenSourceIsPreserved(boolean dropReady)
            throws Exception {
        var evidence = new Observations();
        var clock = new JoinClock();
        observations = evidence;
        var shared = new ZLinkInMemoryLocationRepository();
        var store = new PreserveFirstStore(shared);
        var trace = new JoinTrace();
        store.trace = trace;
        var backend =
                ZLinkFrameworkRuntimeTestAccess.withMeshNodeDecorator(
                        new ZLinkJavaBackendAdapterFactory(), trace::observePrepare);
        try (var source = start(options(SOURCE, store.sourceStore, null, false), clock, backend)) {
            var locations = ZLinkFrameworkRuntimeTestAccess.locationRuntime(source);
            trace.lease = () -> locations.heldOwnerToken().isPresent();
            awaitReady(source);
            var endpoint = source.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH).endpoint();
            try (var target = start(options(TARGET, store.targetStore, endpoint, true), clock);
                    AutoCloseable release =
                            () -> {
                                store.releaseTargetCommit();
                                clock.releasePending();
                                if (evidence.holdCallback != null) {
                                    evidence.holdCallback.complete(null);
                                }
                            }) {
                awaitReady(target);
                awaitPeer(source);
                awaitPeer(target);

                var created =
                        assertInstanceOf(
                                ZLinkActorCreateResult.Created.class,
                                await(source.actorManager().create(ACTOR_ID, "player").submit()));
                assertEquals(SOURCE, created.actor().nodeRid());
                evidence.sourceActor =
                        (Player)
                                ZLinkFrameworkRuntimeTestAccess.actors(source)
                                        .localActor(ACTOR_ID)
                                        .orElseThrow();
                assertEquals(
                        TARGET,
                        await(target.spotManager().getOrCreate(ROOM_ID, "room").submit())
                                .spot()
                                .nodeRid());

                var rejected = new CompletableFuture<Void>();
                try (var replies =
                        dropReady
                                ? ReplyObserver.rejectReady(
                                        ZLinkFrameworkRuntimeTestAccess.meshNode(target, MESH),
                                        rejected)
                                : null) {
                    assertEquals(
                            "scheduled",
                            await(
                                    source.actorClient()
                                            .requestToActor(ACTOR_ID, new Join())
                                            .submit(String.class)));

                    evidence.holdCallback = new CompletableFuture<>();
                    await(dropReady ? rejected : store.targetCommitHeld);
                    if (dropReady) trace.record("Ready rejected");
                    assertEquals(0, evidence.sourceCallbackCount.get());
                    if (!dropReady) {
                        await(store.firstSettlementReadAfterCutover);
                        assertFalse(
                                store.sourcePreserved.isDone(),
                                "cutover must not start Preserve before restoreDeadline");
                    }
                }
                trace.record("advance " + JOIN_TIMEOUT);
                clock.advance(JOIN_TIMEOUT);
                await(store.sourcePreserved);
                if (dropReady) assertFalse(store.targetCommitHeld.isDone());
                store.releaseTargetCommit();

                await(evidence.sourceCallbackEntered);
                var ping =
                        source.actorClient()
                                .requestToActor(ACTOR_ID, new Ping())
                                .submit(String.class)
                                .toCompletableFuture();
                assertFalse(
                        ping.isDone(), "buffered work must wait until onJoinCompleted finishes");
                evidence.holdCallback.complete(null);

                var completion = await(evidence.sourceCompletion);
                var failed = assertInstanceOf(ZLinkActorJoinCompletion.Failed.class, completion);
                assertEquals(ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED, failed.kind());
                assertEquals("alive", await(ping));
                assertEquals(List.of("callback-start", "callback-end", "ping"), evidence.events);
                assertEquals(1, evidence.sourceCallbackCount.get());
                assertTrue(evidence.targetCompletions.isEmpty());
                // Flush the target runtime after settlement so any late duplicate completion
                // would already be recorded.
                await(ZLinkFrameworkRuntimeTestAccess.actors(target).awaitDrainBarrier());
                await(target.spotManager().find(ROOM_ID));
                assertTrue(evidence.targetCompletions.isEmpty());
            }
        } catch (TimeoutException timeout) {
            throw new AssertionError("Deferred Join timed out: " + trace.events, timeout);
        } finally {
            store.releaseTargetCommit();
            store.releasePreserveApplied();
            store.releaseSettlementReads();
            clock.releasePending();
            if (evidence.holdCallback != null) {
                evidence.holdCallback.complete(null);
            }
        }
    }

    @Test
    void connectionLossAfterPrepareStartsPreserveBeforeRestoreDeadlineAndResumesOnlyAfterPreserve()
            throws Exception {
        var evidence = new Observations();
        var clock = new JoinClock();
        observations = evidence;
        var shared = new ZLinkInMemoryLocationRepository();
        var store = new PreserveFirstStore(shared);
        store.holdPreserveApplied = true;
        try (var source = start(options(SOURCE, store.sourceStore, null, false), clock)) {
            awaitReady(source);
            var endpoint = source.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH).endpoint();
            var target = start(options(TARGET, store.targetStore, endpoint, true), clock);
            try {
                awaitReady(target);
                awaitPeer(source);
                awaitPeer(target);
                var created =
                        assertInstanceOf(
                                ZLinkActorCreateResult.Created.class,
                                await(
                                        source.actorManager()
                                                .getOrCreate(ACTOR_ID, "player")
                                                .submit()));
                assertEquals(SOURCE, created.actor().nodeRid());
                evidence.sourceActor =
                        (Player)
                                ZLinkFrameworkRuntimeTestAccess.actors(source)
                                        .localActor(ACTOR_ID)
                                        .orElseThrow();
                assertEquals(
                        TARGET,
                        await(target.spotManager().getOrCreate(ROOM_ID, "room").submit())
                                .spot()
                                .nodeRid());

                var rejected = new CompletableFuture<Void>();
                try (var replies =
                        ReplyObserver.rejectReady(
                                ZLinkFrameworkRuntimeTestAccess.meshNode(target, MESH), rejected)) {
                    assertEquals(
                            "scheduled",
                            await(
                                    source.actorClient()
                                            .requestToActor(ACTOR_ID, new Join())
                                            .submit(String.class)));
                    await(rejected);
                    // Drop the target mesh connection while the restore deadline has not elapsed.
                    ZLinkFrameworkRuntimeTestAccess.meshNode(target, MESH).close();
                }

                // Preserve must start immediately without advancing the clock to JOIN_TIMEOUT.
                store.preserveAppliedHeld.get(3, TimeUnit.SECONDS);

                // While Preserve result is still unknown, Failed must not be delivered and source
                // must stay sealed.
                var ping =
                        source.actorClient()
                                .requestToActor(ACTOR_ID, new Ping())
                                .submit(String.class)
                                .toCompletableFuture();
                Thread.sleep(150);
                assertFalse(
                        evidence.sourceCompletion.isDone(),
                        "Failed must not be delivered while Preserve is undecided");
                assertFalse(ping.isDone(), "source must not resume while Preserve is undecided");

                store.releasePreserveApplied();
                store.releaseSettlementReads();

                var completion = await(evidence.sourceCompletion);
                var failed = assertInstanceOf(ZLinkActorJoinCompletion.Failed.class, completion);
                assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, failed.kind());
                assertEquals("alive", await(ping));
                assertEquals(1, evidence.sourceCallbackCount.get());
                assertTrue(evidence.targetCompletions.isEmpty());
            } finally {
                target.close();
            }
        } finally {
            store.releaseTargetCommit();
            store.releasePreserveApplied();
            store.releaseSettlementReads();
            clock.releasePending();
            if (evidence.holdCallback != null) {
                evidence.holdCallback.complete(null);
            }
        }
    }

    @Test
    void latePreserveSuccessAfterSourceLeaseExpiryDeliversNoResultOrWork() throws Exception {
        var evidence = new Observations();
        var clock = new JoinClock();
        observations = evidence;
        var shared = new ZLinkInMemoryLocationRepository();
        var store = new PreserveFirstStore(shared);
        store.holdPreserveApplied = true;
        try (var source = start(options(SOURCE, store.sourceStore, null, false), clock)) {
            awaitReady(source);
            var endpoint = source.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH).endpoint();
            try (var target = start(options(TARGET, store.targetStore, endpoint, true), clock);
                    AutoCloseable release =
                            () -> {
                                store.releasePreserveApplied();
                                store.releaseSettlementReads();
                                store.releaseTargetCommit();
                                clock.releasePending();
                            }) {
                awaitReady(target);
                awaitPeer(source);
                awaitPeer(target);

                assertInstanceOf(
                        ZLinkActorCreateResult.Created.class,
                        await(source.actorManager().create(ACTOR_ID, "player").submit()));
                evidence.sourceActor =
                        (Player)
                                ZLinkFrameworkRuntimeTestAccess.actors(source)
                                        .localActor(ACTOR_ID)
                                        .orElseThrow();
                assertEquals(
                        TARGET,
                        await(target.spotManager().getOrCreate(ROOM_ID, "room").submit())
                                .spot()
                                .nodeRid());

                assertEquals(
                        "scheduled",
                        await(
                                source.actorClient()
                                        .requestToActor(ACTOR_ID, new Join())
                                        .submit(String.class)));

                await(store.targetCommitHeld);
                clock.advance(JOIN_TIMEOUT);
                await(store.preserveAppliedHeld);
                // While Preserve result is unknown, source must not deliver any completion.
                assertEquals(0, evidence.sourceCallbackCount.get());
                assertEquals(0, evidence.pingCount.get());

                // Expire the source owner lease before the Preserve Stored response is observed.
                var leaseKey = store.sourceOwnerLeaseKey.get();
                assertNotNull(leaseKey, "source owner lease key must be recorded");
                var sourceLocations = ZLinkFrameworkRuntimeTestAccess.locationRuntime(source);
                var oldToken = sourceLocations.currentOwnerToken();
                assertTrue(sourceLocations.holdsOwnerLease(oldToken));
                assertInstanceOf(
                        ZLinkStoreWriteApplied.class,
                        await(
                                shared.write(
                                        new ZLinkStoreWriteRequest(
                                                List.of(), List.of(new ZLinkStoreDelete(leaseKey))),
                                        () -> false)));
                // Let the host observe the lost lease via its own renewal (§5.1); preserveSource
                // must NOT re-read the owner lease from the Store after Preserve succeeds.
                await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(source));
                assertFalse(
                        sourceLocations.holdsOwnerLease(oldToken),
                        "source owner lease must be invalidated locally before Preserve arrives");
                int leaseReadsBeforePreserveRelease = store.sourceLeaseReads.get();

                // Deliver the late Preserve Stored response and wait for source settlement to end.
                var sourceActors = ZLinkFrameworkRuntimeTestAccess.actors(source);
                var moving = sourceActors.awaitMoveCompletion(evidence.sourceActor);
                store.releasePreserveApplied();
                await(moving);
                store.releaseSettlementReads();
                assertEquals(
                        leaseReadsBeforePreserveRelease,
                        store.sourceLeaseReads.get(),
                        "preserveSource must not re-read the Store after Preserve succeeds");
                // Wait for the asynchronous retireCommittedRelocationSource teardown to remove
                // the discarded Actor from the registry.
                long discardDeadline = System.nanoTime() + WAIT.toNanos();
                while (sourceActors.localActor(ACTOR_ID).isPresent()
                        && System.nanoTime() < discardDeadline) {
                    Thread.yield();
                }
                assertTrue(
                        sourceActors.localActor(ACTOR_ID).isEmpty(),
                        "source Actor must be discarded when owner lease expired before Preserve"
                                + " response arrived");
                assertEquals(0, evidence.sourceCallbackCount.get());
                assertEquals(0, evidence.pingCount.get());
                assertFalse(evidence.sourceCompletion.isDone());
                var term =
                        source.shutdown(Duration.ofSeconds(5))
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS);
                assertNotNull(term.outcome());
            }
        } finally {
            store.releaseTargetCommit();
            store.releasePreserveApplied();
            store.releaseSettlementReads();
            clock.releasePending();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void expiredJoinReportsFailureOnlyWhileActorIsLive(boolean discardFirst) throws Exception {
        var evidence = new Observations();
        observations = evidence;
        var shared = new ZLinkInMemoryLocationRepository();
        try (var source =
                ZLinkFrameworkRuntimeTestAccess.start(options(SOURCE, shared, null, false))) {
            awaitReady(source);
            // Use an unregistered activation so retirement cannot race host teardown.
            var actors = ZLinkFrameworkRuntimeTestAccess.actors(source);
            var context =
                    actors.new DefaultActorContext(new ZLinkBackendActorRef(SOURCE, ACTOR_ID, 1));
            var player = new Player(context);
            context.setActor(player);
            evidence.sourceActor = player;
            var call =
                    new ZLinkActorSpotJoinCall(
                            context,
                            ROOM_ID,
                            ZLinkActorSpotJoinCall.Request.empty(),
                            Duration.ofSeconds(1),
                            context.spotJoinServices());
            var turn = new ZLinkActorCallbackTurn();

            if (discardFirst) {
                await(context.clearRetiredState());
            }
            var flow = context.spotJoinServices().flow();
            long before = flow.tracedCount();
            // An expired deadline fails before transport, so the only trace is JoinSpot
            // REPLY_ERROR.
            await(
                    call.executeDeferred(
                            ZLinkActorSpotJoinCall.newOperationId(),
                            context.spotJoinServices().nanoTime().getAsLong() - 1,
                            turn,
                            null));
            long errors = flow.tracedCount() - before;
            if (!discardFirst) {
                await(context.clearRetiredState());
            }
            int expected = discardFirst ? 0 : 1;
            assertEquals(expected, evidence.sourceCallbackCount.get());
            assertEquals(expected, errors);
        }
    }

    @Test
    void relayedCompletionNotifiesSourceOnlyWhenPreserveConfirmed() throws Exception {
        var evidence = new Observations();
        observations = evidence;
        var shared = new ZLinkInMemoryLocationRepository();
        try (var source =
                ZLinkFrameworkRuntimeTestAccess.start(options(SOURCE, shared, null, false))) {
            awaitReady(source);
            assertInstanceOf(
                    ZLinkActorCreateResult.Created.class,
                    await(source.actorManager().create(ACTOR_ID, "player").submit()));
            var player =
                    (Player)
                            ZLinkFrameworkRuntimeTestAccess.actors(source)
                                    .localActor(ACTOR_ID)
                                    .orElseThrow();
            evidence.sourceActor = player;
            var context = (ZLinkActorRuntime.DefaultActorContext) player.context();
            var call =
                    new ZLinkActorSpotJoinCall(
                            context,
                            ROOM_ID,
                            ZLinkActorSpotJoinCall.Request.empty(),
                            Duration.ofSeconds(1),
                            context.spotJoinServices());
            var turn = new ZLinkActorCallbackTurn();

            // Simulate target having committed Accepted followed by a source cleanup failure.
            var cleanupFailure =
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                            "source cleanup failed after commit");
            var afterCommit =
                    call.finishRelayedCompletion(
                                    ZLinkActorSpotJoinCall.newOperationId(),
                                    new ZLinkActorJoinOutcome.Relayed(
                                            CompletableFuture.failedFuture(cleanupFailure)),
                                    turn)
                            .toCompletableFuture();
            assertTrue(afterCommit.isCompletedExceptionally());
            assertFalse(evidence.sourceCompletion.isDone());

            // SOURCE_LEASE_EXPIRED uses a plain UNAVAILABLE framework exception and must not
            // notify the source Actor.
            var leaseExpired =
                    call.finishRelayedCompletion(
                                    ZLinkActorSpotJoinCall.newOperationId(),
                                    new ZLinkActorJoinOutcome.Relayed(
                                            CompletableFuture.failedFuture(
                                                    new ZLinkFrameworkException(
                                                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                                                            "Actor Join source owner lease expired"
                                                                    + " or authority is Missing"))),
                                    turn)
                            .toCompletableFuture();
            assertTrue(leaseExpired.isCompletedExceptionally());
            assertFalse(evidence.sourceCompletion.isDone());

            // Stopping before settlement is confirmed must not notify the source Actor
            // (membership §4 & §11).
            var unsettled =
                    call.finishRelayedCompletion(
                                    ZLinkActorSpotJoinCall.newOperationId(),
                                    new ZLinkActorJoinOutcome.Relayed(
                                            CompletableFuture.failedFuture(
                                                    new ZLinkAuthorityUnsettledAtStopException())),
                                    turn)
                            .toCompletableFuture();
            assertTrue(unsettled.isCompletedExceptionally());
            assertFalse(evidence.sourceCompletion.isDone());
            assertEquals(0, evidence.sourceCallbackCount.get());

            // Confirmed source preservation must notify the source Actor once with
            // DEADLINE_EXCEEDED.
            var preservedEvidence = new Observations();
            preservedEvidence.sourceActor = player;
            observations = preservedEvidence;
            await(
                    call.finishRelayedCompletion(
                            ZLinkActorSpotJoinCall.newOperationId(),
                            new ZLinkActorJoinOutcome.Relayed(
                                    CompletableFuture.failedFuture(
                                            new ZLinkSourcePreservedException())),
                            turn));
            var preserved =
                    assertInstanceOf(
                            ZLinkActorJoinCompletion.Failed.class,
                            await(preservedEvidence.sourceCompletion));
            assertEquals(ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED, preserved.kind());
            assertEquals(1, preservedEvidence.sourceCallbackCount.get());

            // Pre-relay-ready connection loss preserved on source must notify once with
            // UNAVAILABLE (relocation flow §9, membership §11).
            var unavailableEvidence = new Observations();
            unavailableEvidence.sourceActor = player;
            observations = unavailableEvidence;
            await(
                    call.finishRelayedCompletion(
                            ZLinkActorSpotJoinCall.newOperationId(),
                            new ZLinkActorJoinOutcome.Relayed(
                                    CompletableFuture.failedFuture(
                                            new ZLinkSourcePreservedException(
                                                    ZLinkFrameworkErrorKind.UNAVAILABLE))),
                            turn));
            var unavailable =
                    assertInstanceOf(
                            ZLinkActorJoinCompletion.Failed.class,
                            await(unavailableEvidence.sourceCompletion));
            assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, unavailable.kind());
            assertEquals(1, unavailableEvidence.sourceCallbackCount.get());
            assertEquals(
                    "alive",
                    await(
                            source.actorClient()
                                    .requestToActor(ACTOR_ID, new Ping())
                                    .submit(String.class)));
            assertEquals(
                    systems.zlink.framework.runtime.host.ZLinkFrameworkTerminationOutcome.STOPPED,
                    source.shutdown(Duration.ofSeconds(5))
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS)
                            .outcome());
        }
    }

    private static void awaitReady(ZLinkFrameworkRuntime runtime) throws Exception {
        await(ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime));
        if (!runtime.isReady()) {
            assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)));
        }
        assertTrue(runtime.isReady());
    }

    private static void awaitPeer(ZLinkFrameworkRuntime runtime) throws Exception {
        var mesh = ZLinkFrameworkRuntimeTestAccess.meshNode(runtime, MESH);
        var targetRid = mesh.status().routingId().equals(SOURCE) ? TARGET : SOURCE;
        var ready = new CompletableFuture<Void>();
        Runnable observe =
                () -> {
                    if (mesh.observePeerRoute(targetRid).ready()) {
                        ready.complete(null);
                    }
                };
        try (var subscription = mesh.onPeerStateChanged(targetRid, observe, () -> {})) {
            observe.run();
            await(ready);
        }
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(WAIT.toSeconds(), TimeUnit.SECONDS);
    }

    private static DefaultZLinkFrameworkOptions options(
            RoutingId rid, ZLinkLocationStore locations, String peer, boolean hostsRoom) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(locations);
        options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
        var node = options.addRouteMesh(MESH).listen("tcp://127.0.0.1:0").setRoutingId(rid);
        if (peer != null) {
            node.peerConnections().connect(peer);
        }
        var objects = node.objects().server();
        objects.addEntrySpot(Entry.class);
        objects.addActorFactory(
                "player",
                Player.class,
                PlayerFactory.class,
                factory -> factory.recreateOnRelocation());
        if (hostsRoom) {
            objects.addSpotFactory("room", Room.class, factory -> factory.recreateOnRelocation());
        }
        return options;
    }

    private static ZLinkFrameworkRuntime start(
            DefaultZLinkFrameworkOptions options, JoinClock clock) {
        return start(options, clock, new ZLinkJavaBackendAdapterFactory());
    }

    private static ZLinkFrameworkRuntime start(
            DefaultZLinkFrameworkOptions options,
            JoinClock clock,
            ZLinkBackendAdapterProvider backend) {
        return ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                options,
                backend,
                systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator
                        .reflection(),
                null,
                new ZLinkFrameworkRuntimeTestAccess.Construction().joinClock(clock, clock, clock));
    }

    private static final class JoinClock
            implements InstantSource, LongSupplier, BiConsumer<Duration, Runnable> {
        private final Instant origin = Instant.now();
        private final AtomicLong nanos = new AtomicLong();
        private final List<Scheduled> scheduled = new ArrayList<>();
        private boolean expired;
        private boolean closed;

        @Override
        public Instant instant() {
            return origin.plusNanos(nanos.get());
        }

        @Override
        public long getAsLong() {
            return nanos.get();
        }

        void advance(Duration duration) {
            List<Runnable> due = new ArrayList<>();
            synchronized (scheduled) {
                long now = nanos.addAndGet(duration.toNanos());
                expired = true;
                scheduled.removeIf(
                        task -> {
                            if (task.deadlineNanos() <= now) {
                                due.add(task.work());
                                return true;
                            }
                            return false;
                        });
            }
            due.forEach(Runnable::run);
        }

        @Override
        public void accept(Duration delay, Runnable work) {
            boolean runImmediately;
            synchronized (scheduled) {
                runImmediately = closed || expired || delay.isNegative() || delay.isZero();
                if (!runImmediately) {
                    scheduled.add(new Scheduled(nanos.get() + delay.toNanos(), work));
                }
            }
            if (runImmediately) {
                work.run();
            }
        }

        void releasePending() {
            while (true) {
                List<Runnable> pending;
                synchronized (scheduled) {
                    closed = true;
                    if (scheduled.isEmpty()) {
                        return;
                    }
                    pending = scheduled.stream().map(Scheduled::work).toList();
                    scheduled.clear();
                }
                pending.forEach(Runnable::run);
            }
        }

        private record Scheduled(long deadlineNanos, Runnable work) {}
    }

    private static final class Observations {
        volatile Player sourceActor;
        volatile CompletableFuture<Void> holdCallback;
        final CompletableFuture<Void> sourceCallbackEntered = new CompletableFuture<>();
        final CompletableFuture<ZLinkActorJoinCompletion> sourceCompletion =
                new CompletableFuture<>();
        final AtomicInteger sourceCallbackCount = new AtomicInteger();
        final AtomicInteger pingCount = new AtomicInteger();
        final List<String> events = new CopyOnWriteArrayList<>();
        final List<ZLinkActorJoinCompletion> targetCompletions = new CopyOnWriteArrayList<>();
    }

    private static final class JoinTrace {
        private final long origin = System.nanoTime();
        private final List<String> events = new CopyOnWriteArrayList<>();
        private volatile BooleanSupplier lease = () -> false;

        void record(String event) {
            events.add((System.nanoTime() - origin) / 1000 + "us " + event);
        }

        private static String outcome(Throwable failure, String success) {
            return failure == null ? success : failure.toString();
        }

        void observeWrite(CompletionStage<ZLinkStoreWriteResult> write) {
            write.whenComplete(
                    (result, failure) ->
                            record(
                                    "aborted result="
                                            + outcome(
                                                    failure,
                                                    result == null
                                                            ? "no result"
                                                            : result.getClass().getSimpleName())));
        }

        ZLinkInternalMeshNode observePrepare(ZLinkInternalMeshNode node) {
            return (ZLinkInternalMeshNode)
                    Proxy.newProxyInstance(
                            ZLinkInternalMeshNode.class.getClassLoader(),
                            new Class<?>[] {ZLinkInternalMeshNode.class},
                            (proxy, method, args) -> {
                                try {
                                    var result = method.invoke(node, args);
                                    if (method.getName()
                                            .equals("requestCanonicalRelocationPrepare")) {
                                        ((CompletionStage<?>) result)
                                                .whenComplete(
                                                        (reply, failure) ->
                                                                record(
                                                                        "Prepare ended: "
                                                                                + outcome(
                                                                                        failure,
                                                                                        "success")));
                                    }
                                    return result;
                                } catch (InvocationTargetException failure) {
                                    throw failure.getCause();
                                }
                            });
        }
    }

    private static final class PreserveFirstStore {
        JoinTrace trace;
        final CompletableFuture<Void> targetCommitHeld = new CompletableFuture<>();
        final CompletableFuture<Void> firstSettlementReadAfterCutover = new CompletableFuture<>();
        final AtomicBoolean sourceCaptured = new AtomicBoolean();
        final CompletableFuture<Void> targetCommitRelease = new CompletableFuture<>();
        final CompletableFuture<Void> sourcePreserved = new CompletableFuture<>();
        final CompletableFuture<Void> preserveAppliedHeld = new CompletableFuture<>();
        final CompletableFuture<Void> preserveAppliedRelease = new CompletableFuture<>();
        final CompletableFuture<Void> settlementReadsRelease = new CompletableFuture<>();
        final AtomicReference<ZLinkStoreKey> sourceOwnerLeaseKey = new AtomicReference<>();
        final AtomicInteger sourceLeaseReads = new AtomicInteger();
        volatile boolean holdPreserveApplied;
        final ZLinkLocationStore sourceStore;
        final ZLinkLocationStore targetStore;

        PreserveFirstStore(ZLinkLocationStore delegate) {
            this.sourceStore =
                    new ZLinkLocationStore() {
                        @Override
                        public CompletionStage<ZLinkStoreReadResult> read(
                                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
                            if (key.value().startsWith("owner-lease\0")) {
                                sourceLeaseReads.incrementAndGet();
                            }
                            if (holdPreserveApplied
                                    && preserveAppliedHeld.isDone()
                                    && key.equals(ACTOR_ROW)) {
                                return settlementReadsRelease.thenCompose(
                                        ignored -> delegate.read(key, cancellation));
                            }
                            return delegate.read(key, cancellation)
                                    .whenComplete(
                                            (result, error) -> {
                                                if (sourceCaptured.get() && key.equals(ACTOR_ROW)) {
                                                    if (trace != null
                                                            && !firstSettlementReadAfterCutover
                                                                    .isDone()) {
                                                        trace.record(
                                                                "source read lease="
                                                                        + trace.lease
                                                                                .getAsBoolean());
                                                    }
                                                    firstSettlementReadAfterCutover.complete(null);
                                                }
                                            });
                        }

                        @Override
                        public CompletionStage<ZLinkStoreWriteResult> write(
                                ZLinkStoreWriteRequest request,
                                ZLinkStoreCancellation cancellation) {
                            request.mutations().stream()
                                    .filter(ZLinkStorePut.class::isInstance)
                                    .map(ZLinkStorePut.class::cast)
                                    .filter(put -> put.key().value().startsWith("owner-lease\0"))
                                    .findFirst()
                                    .ifPresent(
                                            put ->
                                                    sourceOwnerLeaseKey.compareAndSet(
                                                            null, put.key()));
                            boolean captured =
                                    request.mutations().stream()
                                            .filter(ZLinkStorePut.class::isInstance)
                                            .map(ZLinkStorePut.class::cast)
                                            .filter(put -> put.key().equals(ACTOR_ROW))
                                            .anyMatch(
                                                    put ->
                                                            "captured"
                                                                    .equals(
                                                                            relocationPhase(
                                                                                    put.bytes())));
                            boolean aborted =
                                    request.mutations().stream()
                                            .filter(ZLinkStorePut.class::isInstance)
                                            .map(ZLinkStorePut.class::cast)
                                            .filter(put -> put.key().equals(ACTOR_ROW))
                                            .anyMatch(
                                                    put ->
                                                            "aborted"
                                                                    .equals(
                                                                            relocationPhase(
                                                                                    put.bytes())));
                            if (trace != null && aborted) {
                                trace.record("aborted write lease=" + trace.lease.getAsBoolean());
                            }
                            var write = delegate.write(request, cancellation);
                            if (trace != null && aborted) trace.observeWrite(write);
                            return write.thenCompose(
                                    result -> {
                                        if (captured && result instanceof ZLinkStoreWriteApplied) {
                                            sourceCaptured.set(true);
                                        }
                                        if (aborted && result instanceof ZLinkStoreWriteApplied) {
                                            sourcePreserved.complete(null);
                                            if (holdPreserveApplied
                                                    && preserveAppliedHeld.complete(null)) {
                                                return preserveAppliedRelease.thenApply(
                                                        ignored -> result);
                                            }
                                        }
                                        return CompletableFuture.completedFuture(result);
                                    });
                        }

                        @Override
                        public CompletionStage<ZLinkStoreScanResult> scan(
                                ZLinkStoreScanRequest request,
                                ZLinkStoreCancellation cancellation) {
                            return delegate.scan(request, cancellation);
                        }
                    };
            this.targetStore =
                    new ZLinkLocationStore() {
                        @Override
                        public CompletionStage<ZLinkStoreReadResult> read(
                                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
                            if (holdPreserveApplied
                                    && preserveAppliedHeld.isDone()
                                    && key.equals(ACTOR_ROW)) {
                                return settlementReadsRelease.thenCompose(
                                        ignored -> delegate.read(key, cancellation));
                            }
                            return delegate.read(key, cancellation);
                        }

                        @Override
                        public CompletionStage<ZLinkStoreWriteResult> write(
                                ZLinkStoreWriteRequest request,
                                ZLinkStoreCancellation cancellation) {
                            boolean commitsActor =
                                    request.mutations().stream()
                                            .filter(ZLinkStorePut.class::isInstance)
                                            .map(ZLinkStorePut.class::cast)
                                            .filter(put -> put.key().equals(ACTOR_ROW))
                                            .anyMatch(
                                                    put ->
                                                            "committed"
                                                                    .equals(
                                                                            relocationPhase(
                                                                                    put.bytes())));
                            if (commitsActor && targetCommitHeld.complete(null)) {
                                return targetCommitRelease.thenCompose(
                                        ignored -> delegate.write(request, cancellation));
                            }
                            return delegate.write(request, cancellation);
                        }

                        @Override
                        public CompletionStage<ZLinkStoreScanResult> scan(
                                ZLinkStoreScanRequest request,
                                ZLinkStoreCancellation cancellation) {
                            return delegate.scan(request, cancellation);
                        }
                    };
        }

        void releaseTargetCommit() {
            targetCommitRelease.complete(null);
        }

        void releasePreserveApplied() {
            preserveAppliedRelease.complete(null);
        }

        void releaseSettlementReads() {
            settlementReadsRelease.complete(null);
        }

        private static String relocationPhase(byte[] bytes) {
            try {
                JsonNode root = JSON.readTree(bytes);
                JsonNode relocation = root.path("aggregate").get("relocation");
                if (relocation == null || relocation.isNull()) {
                    return null;
                }
                JsonNode phase = relocation.get("phase");
                return phase == null || phase.isNull() ? null : phase.asText();
            } catch (IOException failure) {
                return null;
            }
        }
    }

    public record Join() {}

    public record Ping() {}

    public record Player(ZLinkActorContext context) implements ZLinkActor {
        @Override
        public CompletionStage<Void> onJoinCompleted(ZLinkActorJoinCompletion completion) {
            var evidence = observations;
            if (this == evidence.sourceActor) {
                evidence.sourceCallbackCount.incrementAndGet();
                evidence.events.add("callback-start");
                var hold = evidence.holdCallback;
                if (hold != null) {
                    evidence.sourceCallbackEntered.complete(null);
                    return hold.thenRun(
                            () -> {
                                evidence.events.add("callback-end");
                                evidence.sourceCompletion.complete(completion);
                            });
                }
                evidence.events.add("callback-end");
                evidence.sourceCompletion.complete(completion);
            } else {
                evidence.targetCompletions.add(completion);
            }
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class PlayerFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new Player(context));
        }
    }

    public record Entry(ZLinkEntrySpotContext context) implements ZLinkEntrySpot<Player> {
        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void configure() {
            context.handlers().addHandler(JoinHandler.class);
            context.handlers().addHandler(PingHandler.class);
        }
    }

    public static final class JoinHandler
            implements ZLinkEntrySpotActorRequestHandler<Entry, Player, Join, String> {
        @Override
        public CompletionStage<String> handle(
                Entry entry, Player actor, ZLinkMessageContext context, Join request) {
            actor.context().joinSpot(ROOM_ID, request).timeout(JOIN_TIMEOUT).defer();
            return CompletableFuture.completedFuture("scheduled");
        }
    }

    public static final class PingHandler
            implements ZLinkEntrySpotActorRequestHandler<Entry, Player, Ping, String> {
        @Override
        public CompletionStage<String> handle(
                Entry entry, Player actor, ZLinkMessageContext context, Ping request) {
            var evidence = observations;
            evidence.pingCount.incrementAndGet();
            evidence.events.add("ping");
            return CompletableFuture.completedFuture("alive");
        }
    }

    public record Room(ZLinkSpotContext context) implements ZLinkSpot<Player> {
        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            return CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.accept());
        }
    }
}
