package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.*;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE;

import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.actors.ZLinkActorJoinCompletion;
import systems.zlink.framework.actors.ZLinkActorRelocationAdapter;
import systems.zlink.framework.actors.ZLinkRelocationCancellation;
import systems.zlink.framework.channels.ZLinkRouteMeshRuntimeOptions;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.execution.ZLinkExecutionLanePolicy;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntime;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntimeTestAccess;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.binding.ZLinkJavaRawMeshNodeTestAccess;
import systems.zlink.framework.runtime.binding.ZLinkJavaRawSpotNodeTestAccess;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryOwner;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationMode;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationOutcome;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationResult;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.host.ZLinkFrameworkTerminationOutcome;
import systems.zlink.framework.runtime.host.ZLinkFrameworkTerminationReason;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkRequestFailureMapping;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerState;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.*;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.spots.SpotTransportAddress;
import systems.zlink.framework.runtime.internal.spots.SpotTransportAddressResolver;
import systems.zlink.framework.runtime.spots.ZLinkSpotRuntimeTestAccess;
import systems.zlink.framework.spots.SpotHandle;
import systems.zlink.framework.spots.SpotHandleResolver;
import systems.zlink.framework.spots.ZLinkActorCreateResponse;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotActorRequestHandler;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkInstanceSpot;
import systems.zlink.framework.spots.ZLinkInstanceSpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotActorJoinResult;
import systems.zlink.framework.spots.ZLinkSpotActorRequestHandler;
import systems.zlink.framework.spots.ZLinkSpotClosingContext;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkSpotCreateResult;
import systems.zlink.framework.spots.ZLinkSpotRelocationAdapter;
import systems.zlink.framework.spots.ZLinkSpotRequestHandler;
import systems.zlink.framework.spots.ZLinkStoreSpotHandleResolver;
import systems.zlink.framework.spots.ZLinkTimerOptions;
import systems.zlink.framework.spots.ZLinkTimerOverrunPolicy;
import systems.zlink.framework.spots.ZLinkTimerTick;
import systems.zlink.framework.testing.ZLinkLocationStoreTestAdapter;
import systems.zlink.framework.testsupport.ZLinkTestRepeat.RepeatTest;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.*;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

final class ZLinkOwnerLeaseOutageRecoveryTest {
    private static final Duration TTL = Duration.ofSeconds(30);
    private static final Duration RELEASE_WAIT = Duration.ofSeconds(5);
    private static final String OUTAGE_MESH = "lease-outage";

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void hostGatedTimerPreservesDueTickWithoutFailureOrImmediateReschedule(boolean stopOnError)
            throws Exception {
        try (var f = new OutageHost(true)) {
            var next = f.timerScheduler.nextTask();
            try (var timer =
                    get(
                            f.entry
                                    .context()
                                    .addTimer(
                                            "outage",
                                            Duration.ofNanos(1),
                                            EntryTick.class,
                                            new ZLinkTimerOptions(
                                                    ZLinkTimerOverrunPolicy.SKIP_LATE_TICKS,
                                                    1,
                                                    stopOnError)))) {
                var healthyTick = get(next);
                var outageTick = f.timerScheduler.nextTask();
                healthyTick.run();
                get(outageTick);
                assertEquals(1, f.entry.ticks.get(), "healthy control");

                f.closeLeaseAdmission();
                var retry = f.timerScheduler.nextTask();
                get(outageTick).run();
                assertAll(
                        () -> assertEquals(1, f.entry.ticks.get()),
                        () ->
                                assertFalse(
                                        timer.isDisposed(), "a lease refusal is no handler error"),
                        () ->
                                assertFalse(
                                        retry.isDone(),
                                        () ->
                                                "rescheduled during outage with delay "
                                                        + retry.join()
                                                                .getDelay(TimeUnit.NANOSECONDS)
                                                        + " ns"));
                f.store.renew = null;
                assertTrue(get(f.locations.renewOwnerLeaseOnce()));
                get(retry);
                assertEquals(2, f.entry.ticks.get(), "renewal delivers the pending tick");
            }
        }
    }

    @Test
    void closedLeaseRejectsStandaloneActorBeforeQueueAdmission() throws Exception {
        try (var f = new OutageHost(true)) {
            f.startOutage();
            get(f.host.actorManager().create("standalone", "player").submit());
            var actors = ZLinkFrameworkRuntimeTestAccess.actors(f.host);
            var actor =
                    get(actors.getOrCreateLocalActor("standalone", OutageActor.class))
                            .orElseThrow();
            assertTrue(actor.context().spotId().isEmpty());
            actors.setActorDispatchTargetResolver(null);
            var calls = new AtomicInteger();
            java.util.function.Supplier<CompletionStage<Void>> callback =
                    () -> {
                        calls.incrementAndGet();
                        return CompletableFuture.completedFuture(null);
                    };
            get(actors.submitActorDispatch("standalone", callback));
            assertEquals(1, calls.get(), "healthy control");

            f.expireAdmission();
            var admitted = new CompletableFuture<Void>();
            var completion =
                    actors.submitActorDispatch(null, "standalone", callback, admitted, null, null);
            assertAll(
                    () -> {
                        var rejection = assertThrows(ExecutionException.class, () -> get(admitted));
                        assertEquals(
                                ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                                assertInstanceOf(
                                                ZLinkFrameworkException.class, rejection.getCause())
                                        .kind());
                    },
                    () -> assertThrows(ExecutionException.class, () -> get(completion)),
                    () -> assertEquals(1, calls.get()));
        }
    }

    @Test
    void remoteInstanceRequestReportsOwnerLeaseAdmissionClosed() throws Exception {
        try (var f = new OutageHost(false)) {
            try (var client = startClient(f)) {
                awaitTargetPeer(client);
                assertEquals("reply", get(requestInstance(client, "healthy")));
                f.closeLeaseAdmission();
                var rejection =
                        assertThrows(
                                ExecutionException.class,
                                () -> get(requestInstance(client, "closed")));
                var failure = assertInstanceOf(ZLinkFrameworkException.class, rejection.getCause());
                assertAll(
                        () ->
                                assertEquals(
                                        ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                                        failure.kind(),
                                        failure::getMessage),
                        () ->
                                assertEquals(
                                        FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE,
                                        ZLinkRequestFailureMapping.causeCode(failure),
                                        failure::getMessage),
                        () -> assertEquals(1, f.observers.instanceCalls.get()));
            }
        }
    }

    /** Ready is not recorded without the lease, so the first message ends without a handler. */
    @Test
    void leaseLostBeforeReadyFailsTheFirstMessageWithoutRunningIt() throws Exception {
        try (var f = new OutageHost(false)) {
            var initialized = new CompletableFuture<Void>();
            f.observers.instanceInitialization = initialized;
            try (var client = startClient(f)) {
                awaitTargetPeer(client);
                var first = requestInstance(client, "lease-lost");
                get(f.observers.instanceInitializing);
                f.closeLeaseAdmission();
                initialized.complete(null);

                var rejection = assertThrows(ExecutionException.class, () -> get(first));
                assertEquals(
                        ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                        assertInstanceOf(ZLinkFrameworkException.class, rejection.getCause())
                                .kind());
                assertEquals(0, f.observers.instanceCalls.get());
            } finally {
                initialized.complete(null);
            }
        }
    }

    /** Location runtime §5.1: objects this host still owns survive one failed renewal. */
    @Test
    void recoveryKeepsTheInstanceSpotThatHandledItsFirstMessage() throws Exception {
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            f.expectKept(RetainedHost.INSTANCE);
        }
    }

    /**
     * Location runtime §5.1: a renewal of the same token asks no object, so an outage that begins
     * and ends before this host gets the answer to its Ready commit changes nothing for that
     * object. The Store is asked again about a commit whose answer is lost (§10).
     */
    @ParameterizedTest
    @CsvSource({
        "room-1,false",
        "room-1,true",
        "instance-1,false",
        "lobby-actor,false",
        "lobby-actor,true"
    })
    void recoveryKeepsAnObjectWhoseReadyCommitWasNotAnswered(String id, boolean answerLost)
            throws Exception {
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            var answer = f.holdReadyAnswer(id);
            var created = f.start(id);
            get(answer.started());
            var ready = f.authorityOf(id);
            f.failRenewal();
            f.recover();
            if (answerLost)
                answer.release()
                        .completeExceptionally(new IllegalStateException("Store unavailable"));
            else answer.release().complete(null);

            Reply first = get(created);
            assertEquals(new Reply(RetainedState.OBJECTS.get(), first.handled()), first);
            assertEquals(first.next(), f.probe(id));
            assertEquals(ready.objectGeneration(), f.authorityOf(id).objectGeneration());
        }
    }

    /** No completion write follows Ready, even when the first application operation replies. */
    @Test
    void firstInstanceOperationDoesNotWriteCompletionToTheLocationStore() throws Exception {
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            var writes = new AtomicInteger();
            f.calls =
                    (host, method, arguments, call) -> {
                        if (method.equals("compareExchange")
                                && RetainedHost.key(RetainedHost.INSTANCE).equals(arguments[0])) {
                            writes.incrementAndGet();
                        }
                        return call.get();
                    };
            Reply first = f.probe(RetainedHost.INSTANCE);
            assertEquals(first.next(), f.probe(RetainedHost.INSTANCE));
            assertEquals(0, writes.get());
        }
    }

    /** An outage precedes the Store reads of the objects that the target committed. */
    @Test
    void recoveryKeepsRelocatedObjectsDuringAnyReadAfterTheirCommit() throws Exception {
        var backing = RetainedHost.store();
        try (var source = new RetainedHost("source", null, backing)) {
            source.create(RetainedHost.OBJECTS);
            var expected = new java.util.LinkedHashMap<String, Reply>();
            for (String id : RetainedHost.OBJECTS)
                expected.put(id, new Reply(0, source.probe(id).handled() + 1));
            try (var target = new RetainedHost("target", source.endpoint(), backing)) {
                var outages = target.outageBeforeReadsOfOwnObjects();
                assertEquals(ZLinkFrameworkRelocationOutcome.RELOCATED, source.relocate(target));
                target.awaitSteady(RetainedHost.OBJECTS);
                target.calls = RetainedHost.PASS;
                target.awaitOutageEnd();
                assertTrue(outages.get() > 0);
                for (String id : RetainedHost.OBJECTS)
                    assertEquals(expected.get(id).handled(), target.probe(id).handled(), id);
            }
        }
    }

    /** An outage precedes the Store reads of an Actor that joined from another host. */
    @Test
    void recoveryKeepsAnActorThatJoinedFromAnotherHost() throws Exception {
        var backing = RetainedHost.store();
        try (var origin = new RetainedHost("target", null, backing)) {
            String mover = "mover-0";
            origin.createActor(mover);
            assertTrue(origin.isLocal(mover));
            // Keep the Actor on its host while placing the new room on the peer.
            ((ZLinkRouteMeshRuntimeOptions) origin.host.routeMeshRuntime())
                    .mesh(OUTAGE_MESH)
                    .setPlacementWeight(0);
            try (var room = new RetainedHost("source", origin.endpoint(), backing)) {
                for (var host : java.util.List.of(room, origin)) host.awaitPeer();
                room.createRoom();
                assertTrue(room.isLocal(RetainedHost.ROOM));
                int handled = origin.probe(mover).handled();
                var joined = new CompletableFuture<ZLinkActorJoinCompletion>();
                for (var host : java.util.List.of(room, origin))
                    host.state.joins.put(mover, joined);
                var outages = room.outageBeforeReadsOfOwnObjects();
                get(
                        origin.host
                                .actorClient()
                                .requestToActor(mover, new RetainedMove(RetainedHost.ROOM))
                                .timeout(RetainedHost.WAIT)
                                .submit(String.class));
                assertInstanceOf(ZLinkActorJoinCompletion.Accepted.class, get(joined));
                room.awaitSteady(mover);
                room.calls = RetainedHost.PASS;
                room.awaitOutageEnd();
                assertTrue(outages.get() > 0);
                assertTrue(room.isLocal(mover));
                assertEquals(handled + 1, room.probe(mover).handled());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {RetainedHost.ROOM, RetainedHost.LOBBY_ACTOR})
    void aHigherGenerationWaitsForTheDiscardedLocalPublication(String id) throws Exception {
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            var oldReady = f.holdReadyAnswer(id);
            var first = f.submitCreate(id);
            get(oldReady.started());
            long oldGeneration = f.authorityOf(id).objectGeneration();
            f.replaceLease();
            if (id.equals(RetainedHost.ROOM)) {
                assertInstanceOf(ZLinkSpotCreateResult.class, get(first));
            } else {
                assertInstanceOf(ZLinkActorCreateResult.Created.class, get(first));
            }
            f.assertRecordRemoved(id);

            // Under target-owned settlement, lease loss aborts waiting on the unanswered commit
            // reply and discards the prepared activation without publishing it; releasing the late
            // commit reply must not publish the discarded generation either.
            var reserved = f.holdReservation();
            var next = f.submitCreate(id);
            var parked = new HeldAnswer();
            try {
                get(reserved.started());
                long nextGeneration = f.authorityOf(id).objectGeneration();
                assertTrue(nextGeneration > oldGeneration);
                if (id.equals(RetainedHost.ROOM)) assertFalse(f.isLocal(id));

                var lane =
                        CompletableFuture.runAsync(
                                () ->
                                        ZLinkLocationRuntimeTestAccess.runOnStateLane(
                                                f.locations,
                                                () -> {
                                                    parked.started().complete(null);
                                                    parked.release().join();
                                                }));
                try {
                    get(parked.started());
                    oldReady.release().complete(null);
                    if (id.equals(RetainedHost.ROOM)) assertFalse(f.isLocal(id));
                    reserved.release().complete(null);
                } finally {
                    parked.release().complete(null);
                    get(lane);
                }
                var result = get(next);
                long created =
                        id.equals(RetainedHost.ROOM)
                                ? assertInstanceOf(ZLinkSpotCreateResult.class, result)
                                        .spot()
                                        .objectGeneration()
                                : assertInstanceOf(ZLinkActorCreateResult.Created.class, result)
                                        .actor()
                                        .objectGeneration();
                assertEquals(nextGeneration, created);
                assertEquals(0, f.locations.localGenerationCount());
            } finally {
                oldReady.release().complete(null);
                parked.release().complete(null);
                reserved.release().complete(null);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {RetainedHost.ROOM, RetainedHost.LOBBY_ACTOR})
    void aHigherGenerationSeesTheLocalReleaseWhenDiscardBecomesVisible(String id) throws Exception {
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            f.create(id);
            var old = f.authorityOf(id);
            var key = RetainedHost.key(id);
            assertTrue(
                    get(
                            f.provider.cleanupDiscarded(
                                    key, old, f.locations.currentOwnerToken(), () -> false)));
            // Hold the higher reservation at the requester so it reaches the target at the fence.
            var grant = f.holdReservation();
            var next = f.submitCreate(id).toCompletableFuture();
            var fence = new HeldAnswer();
            try {
                get(grant.started());
                long generation = f.authorityOf(id).objectGeneration();
                assertTrue(generation > old.objectGeneration());
                var disposing =
                        CompletableFuture.supplyAsync(
                                () ->
                                        f.locations.discardAfterFenceForTest(
                                                key,
                                                () -> {
                                                    fence.started().complete(null);
                                                    fence.release().join();
                                                }));
                get(fence.started());
                grant.release().complete(null);
                RetainedHost.awaitCondition(
                        "the target did not see the pending release",
                        () -> next.isDone() || f.locations.hasLocalWaiter(key));
                assertFalse(
                        next.isDone(),
                        "the new target entered while the old object was still registered");
                assertEquals(1, f.locations.localGenerationCount());
                fence.release().complete(null);
                get(get(disposing));
                var result = get(next);
                long created =
                        id.equals(RetainedHost.ROOM)
                                ? assertInstanceOf(ZLinkSpotCreateResult.class, result)
                                        .spot()
                                        .objectGeneration()
                                : assertInstanceOf(ZLinkActorCreateResult.Created.class, result)
                                        .actor()
                                        .objectGeneration();
                assertEquals(generation, created);
                assertEquals(0, f.locations.localGenerationCount());
            } finally {
                fence.release().complete(null);
                grant.release().complete(null);
            }
        }
    }

    @Test
    void aHigherActorRequestedInsideTheDiscardedActorTurnEndsAtItsOwnDeadline() throws Exception {
        String id = RetainedHost.LOBBY_ACTOR;
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            f.create(id);
            var old = f.authorityOf(id);
            var key = RetainedHost.key(id);
            var owner = f.locations.currentOwnerToken();
            var reserved = f.holdReservation();
            var issued = new CompletableFuture<CompletionStage<?>>();
            int factories = f.state.actorFactories.get();
            f.state.inProbe =
                    () ->
                            f.provider
                                    .cleanupDiscarded(key, old, owner, () -> false)
                                    .thenCompose(
                                            removed -> {
                                                assertTrue(removed);
                                                var higher =
                                                        ZLinkActorRuntimeTestAccess
                                                                .createBeforeTurnDelivery(
                                                                        ZLinkFrameworkRuntimeTestAccess
                                                                                .actors(f.host),
                                                                        id,
                                                                        Duration.ofSeconds(5));
                                                issued.complete(higher);
                                                return higher.handle(
                                                        (result, failure) -> (Void) null);
                                            });
            var running = f.start(id, CompletableFuture.completedFuture(null));
            var gate = new HeldAnswer();
            try {
                var next = get(issued);
                get(reserved.started());
                assertTrue(f.authorityOf(id).objectGeneration() > old.objectGeneration());
                var releasing =
                        CompletableFuture.supplyAsync(
                                () ->
                                        f.locations.discardAfterFenceForTest(
                                                key,
                                                () -> {
                                                    gate.started().complete(null);
                                                    gate.release().join();
                                                }));
                get(gate.started());
                reserved.release().complete(null);
                RetainedHost.awaitCondition(
                        "Actor target did not wait",
                        () ->
                                next.toCompletableFuture().isDone()
                                        || f.locations.hasLocalWaiter(key));
                assertFalse(next.toCompletableFuture().isDone());
                assertEquals(1, f.locations.localWaiterCount(key));
                assertFails(ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED, next);
                gate.release().complete(null);
                get(running.handle((reply, lost) -> null));
                get(get(releasing));
                f.awaitDiscardedRecord(id);
                assertEquals(factories, f.state.actorFactories.get());
                assertEquals(0, f.locations.localGenerationCount());
                get(f.submitCreate(id));
                assertEquals(factories + 1, f.state.actorFactories.get());
            } finally {
                reserved.release().complete(null);
                gate.release().complete(null);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void instanceReadyRetriesEndAtShutdownOrLeaseLoss(boolean shutdown) throws Exception {
        String id = RetainedHost.INSTANCE;
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            var retried = new CompletableFuture<Void>();
            var attempts = new AtomicInteger();
            f.calls =
                    (ignored, method, args, call) -> {
                        if (!method.equals("commit")) return call.get();
                        if (attempts.incrementAndGet() == 2) retried.complete(null);
                        return CompletableFuture.completedFuture(ZLinkObjectCommitResult.STALE);
                    };
            var first = f.start(id);
            get(retried);
            assertFalse(first.isDone());
            if (shutdown) {
                get(f.host.shutdown(Duration.ofSeconds(1)));
                assertThrows(ExecutionException.class, () -> get(first));
            } else {
                f.replaceLease();
                assertFails(ZLinkFrameworkErrorKind.UNAVAILABLE, first);
                f.assertRecordRemoved(id);
            }
            assertEquals(0, f.state.instanceCalls.get());
            assertFalse(f.isLocal(id));
            assertEquals(0, f.locations.localGenerationCount());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void admittedInstanceFirstRequestDuringShutdown(boolean finishInitialization) throws Exception {
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            var gate = f.holdNext(f.state.initializing);
            var handler = f.holdNext(f.state.handling);
            var first = f.start(RetainedHost.INSTANCE);
            try {
                get(gate.started());
                var stopped = f.host.shutdown(Duration.ofSeconds(finishInitialization ? 10 : 1));
                if (finishInitialization) {
                    RetainedHost.awaitCondition(
                            "host did not start draining",
                            () -> f.host.status().state() == ZLinkFrameworkRuntimeState.DRAINING);
                    gate.release().complete(null);
                    get(CompletableFuture.anyOf(handler.started(), first));
                    assertTrue(handler.started().isDone());
                    assertFalse(stopped.toCompletableFuture().isDone());
                    handler.release().complete(null);
                    assertEquals(1, get(first).handled());
                    assertEquals(ZLinkFrameworkTerminationOutcome.STOPPED, get(stopped).outcome());
                } else {
                    get(ZLinkFrameworkRuntimeTestAccess.forcedStopStarted(f.host));
                    var result = stopped.toCompletableFuture().get(5, TimeUnit.SECONDS);
                    assertEquals(ZLinkFrameworkTerminationOutcome.FORCE_STOPPED, result.outcome());
                    assertEquals(
                            ZLinkFrameworkTerminationReason.DEADLINE_EXCEEDED, result.reason());
                    assertFalse(gate.release().isDone());
                    assertFails(ZLinkFrameworkErrorKind.SHUTTING_DOWN, first);
                    assertEquals(0, f.state.instanceCalls.get());
                }
            } finally {
                handler.release().complete(null);
                gate.release().complete(null);
            }
        }
    }

    @Test
    void directCloseRejectsInitializingInstanceFirstRequest() throws Exception {
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            var gate = f.holdNext(f.state.initializing);
            var first = f.start(RetainedHost.INSTANCE);
            try {
                get(gate.started());
                f.host.close();
                gate.release().complete(null);
                assertFails(ZLinkFrameworkErrorKind.SHUTTING_DOWN, first);
                assertEquals(0, f.state.instanceCalls.get());
            } finally {
                gate.release().complete(null);
            }
        }
    }

    @Test
    void initializingInstanceFirstRequestReceivesShuttingDownWhenSpotRuntimeBeginsClose()
            throws Exception {
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            var gate = f.holdNext(f.state.initializing);
            var first = f.start(RetainedHost.INSTANCE);
            try {
                get(gate.started());
                ZLinkFrameworkRuntimeTestAccess.spots(f.host).beginClose();
                assertFails(ZLinkFrameworkErrorKind.SHUTTING_DOWN, first);
                assertEquals(0, f.state.instanceCalls.get());
            } finally {
                gate.release().complete(null);
            }
        }
    }

    @Test
    void failedInstanceInitializationDuringDrainOnlyFailsTheFirstRequest() throws Exception {
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            var gate = f.holdNext(f.state.initializing);
            var first = f.start(RetainedHost.INSTANCE);
            try {
                get(gate.started());
                var stopped = f.host.shutdown(Duration.ofSeconds(10));
                RetainedHost.awaitCondition(
                        "host did not start draining",
                        () -> f.host.status().state() == ZLinkFrameworkRuntimeState.DRAINING);
                gate.release()
                        .completeExceptionally(new IllegalStateException("initialization failed"));
                assertFails(ZLinkFrameworkErrorKind.INTERNAL_FAILURE, first);
                assertEquals(0, f.state.instanceCalls.get());
                assertEquals(ZLinkFrameworkTerminationOutcome.STOPPED, get(stopped).outcome());
            } finally {
                gate.release().complete(null);
            }
        }
    }

    @Test
    void delayedInstanceFailureReplyDuringDrainStillReachesSameHostCaller() throws Exception {
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            var initGate = f.holdNext(f.state.initializing);
            var replyGate = new HeldAnswer();
            ZLinkJavaRawSpotNodeTestAccess.beforeInstanceActivationFailureReply(
                    f.node().spotNode(),
                    () -> {
                        if (replyGate.started().complete(null)) replyGate.release().join();
                    });
            var first = f.start(RetainedHost.INSTANCE);
            try {
                get(initGate.started());
                var stopped = f.host.shutdown(Duration.ofSeconds(10));
                RetainedHost.awaitCondition(
                        "host did not start draining",
                        () -> f.host.status().state() == ZLinkFrameworkRuntimeState.DRAINING);
                initGate.release()
                        .completeExceptionally(new IllegalStateException("initialization failed"));
                get(replyGate.started());
                var barrier =
                        ZLinkFrameworkRuntimeTestAccess.spots(f.host)
                                .awaitDrainBarrier()
                                .toCompletableFuture();
                assertFalse(
                        barrier.isDone(),
                        "drain barrier must wait until the failed activation reply is sent");
                assertFalse(stopped.toCompletableFuture().isDone());
                assertFalse(first.isDone());
                replyGate.release().complete(null);
                assertFails(ZLinkFrameworkErrorKind.INTERNAL_FAILURE, first);
                assertEquals(0, f.state.instanceCalls.get());
                assertEquals(ZLinkFrameworkTerminationOutcome.STOPPED, get(stopped).outcome());
            } finally {
                ZLinkJavaRawSpotNodeTestAccess.beforeInstanceActivationFailureReply(
                        f.node().spotNode(), null);
                initGate.release().complete(null);
                replyGate.release().complete(null);
            }
        }
    }

    @Test
    void delayedInstanceFailureReplyDuringDrainStillReachesRemoteCaller() throws Exception {
        try (var f = new OutageHost(false)) {
            var initialized = new CompletableFuture<Void>();
            f.observers.instanceInitialization = initialized;
            var replyGate = new HeldAnswer();
            var targetSpotNode =
                    ZLinkSpotRuntimeTestAccess.routeMeshNodesByName(
                                    ZLinkFrameworkRuntimeTestAccess.spots(f.host))
                            .get(OUTAGE_MESH)
                            .spotNode();
            ZLinkJavaRawSpotNodeTestAccess.beforeInstanceActivationFailureReply(
                    targetSpotNode,
                    () -> {
                        if (replyGate.started().complete(null)) replyGate.release().join();
                    });
            try (var client = startClient(f)) {
                awaitTargetPeer(client);
                var first = requestInstance(client, "drain-fail-remote");
                get(f.observers.instanceInitializing);
                var stopped = f.host.shutdown(Duration.ofSeconds(10));
                RetainedHost.awaitCondition(
                        "host did not start draining",
                        () -> f.host.status().state() == ZLinkFrameworkRuntimeState.DRAINING);
                initialized.completeExceptionally(
                        new IllegalStateException("initialization failed"));
                get(replyGate.started());
                var barrier =
                        ZLinkFrameworkRuntimeTestAccess.spots(f.host)
                                .awaitDrainBarrier()
                                .toCompletableFuture();
                assertFalse(
                        barrier.isDone(),
                        "drain barrier must wait until the failed activation reply is sent");
                assertFalse(stopped.toCompletableFuture().isDone());
                replyGate.release().complete(null);
                var rejection = assertThrows(ExecutionException.class, () -> get(first));
                assertEquals(
                        ZLinkFrameworkErrorKind.INTERNAL_FAILURE,
                        assertInstanceOf(ZLinkFrameworkException.class, rejection.getCause())
                                .kind());
                assertEquals(0, f.observers.instanceCalls.get());
                assertEquals(ZLinkFrameworkTerminationOutcome.STOPPED, get(stopped).outcome());
            } finally {
                ZLinkJavaRawSpotNodeTestAccess.beforeInstanceActivationFailureReply(
                        targetSpotNode, null);
                initialized.complete(null);
                replyGate.release().complete(null);
            }
        }
    }

    @Test
    void delayedSameHostInstanceSuccessReplyDuringDrainStillCompletes() throws Exception {
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            var replyGate = new HeldAnswer();
            ZLinkJavaRawMeshNodeTestAccess.delayLocalInstanceReply(
                    f.node(),
                    () -> {
                        replyGate.started().complete(null);
                        return replyGate.release();
                    });
            var first = f.start(RetainedHost.INSTANCE);
            try {
                get(replyGate.started());
                // The Spot turn has already finished; only caller delivery remains.
                get(ZLinkFrameworkRuntimeTestAccess.spots(f.host).awaitDrainBarrier());
                var stopped = f.host.shutdown(Duration.ofSeconds(10));
                RetainedHost.awaitCondition(
                        "host did not start draining",
                        () -> f.host.status().state() == ZLinkFrameworkRuntimeState.DRAINING);
                assertFalse(
                        f.node().awaitSentRequests().toCompletableFuture().isDone(),
                        "same-host admitted request must stay counted until its reply reaches the caller");
                assertFalse(stopped.toCompletableFuture().isDone());
                assertFalse(first.isDone());
                replyGate.release().complete(null);
                assertEquals(1, get(first).handled());
                assertEquals(ZLinkFrameworkTerminationOutcome.STOPPED, get(stopped).outcome());
            } finally {
                ZLinkJavaRawMeshNodeTestAccess.delayLocalInstanceReply(f.node(), null);
                replyGate.release().complete(null);
            }
        }
    }

    @Test
    void sameHostRequestBehindUnansweredFirstReadDoesNotWaitForShutdownDeadline() throws Exception {
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            var readGate = new HeldAnswer();
            var reads = new AtomicInteger();
            String key = RetainedHost.key(RetainedHost.INSTANCE);
            f.calls =
                    (ignored, method, arguments, call) -> {
                        if (method.equals("read")
                                && key.equals(arguments[0])
                                && reads.incrementAndGet() == 2) {
                            readGate.started().complete(null);
                            return readGate.release().thenCompose(done -> call.get());
                        }
                        return call.get();
                    };
            var first = f.start(RetainedHost.INSTANCE);
            try {
                get(readGate.started());
                assertTrue(
                        f.node().awaitSentRequests().toCompletableFuture().isDone(),
                        "same-host request behind an unanswered first read must not count as sent");
                var stopped = f.host.shutdown(Duration.ofSeconds(30));
                assertEquals(ZLinkFrameworkTerminationOutcome.STOPPED, get(stopped).outcome());
                assertFalse(readGate.release().isDone());
                assertFails(ZLinkFrameworkErrorKind.SHUTTING_DOWN, first);
            } finally {
                readGate.release().complete(null);
            }
        }
    }

    @Test
    void delayedSameHostReplyEndsAtShutdownDeadlineAndDirectCloseReturnsShuttingDown()
            throws Exception {
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            var replyGate = new HeldAnswer();
            ZLinkJavaRawMeshNodeTestAccess.delayLocalInstanceReply(
                    f.node(),
                    () -> {
                        replyGate.started().complete(null);
                        return replyGate.release();
                    });
            var first = f.start(RetainedHost.INSTANCE);
            try {
                get(replyGate.started());
                get(ZLinkFrameworkRuntimeTestAccess.spots(f.host).awaitDrainBarrier());
                var stopped = f.host.shutdown(Duration.ofMillis(200));
                assertEquals(
                        ZLinkFrameworkTerminationOutcome.FORCE_STOPPED, get(stopped).outcome());
                assertFalse(replyGate.release().isDone());
                assertFails(ZLinkFrameworkErrorKind.SHUTTING_DOWN, first);
            } finally {
                ZLinkJavaRawMeshNodeTestAccess.delayLocalInstanceReply(f.node(), null);
                replyGate.release().complete(null);
            }
        }
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            var replyGate = new HeldAnswer();
            ZLinkJavaRawMeshNodeTestAccess.delayLocalInstanceReply(
                    f.node(),
                    () -> {
                        replyGate.started().complete(null);
                        return replyGate.release();
                    });
            var first = f.start(RetainedHost.INSTANCE);
            try {
                get(replyGate.started());
                get(ZLinkFrameworkRuntimeTestAccess.spots(f.host).awaitDrainBarrier());
                f.host.close();
                assertFalse(replyGate.release().isDone());
                assertFails(ZLinkFrameworkErrorKind.SHUTTING_DOWN, first);
            } finally {
                ZLinkJavaRawMeshNodeTestAccess.delayLocalInstanceReply(f.node(), null);
                replyGate.release().complete(null);
            }
        }
    }

    @Test
    void drainingAllowsAnAdmittedInstanceToConfirmReady() throws Exception {
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            var gate = new HeldAnswer();
            var ready = new CompletableFuture<Object>();
            f.calls =
                    (ignored, method, args, call) -> {
                        if (!method.equals("commit")) return call.get();
                        gate.started().complete(null);
                        return gate.release()
                                .thenCompose(done -> call.get())
                                .whenComplete(
                                        (value, failure) -> {
                                            if (failure == null) ready.complete(value);
                                            else ready.completeExceptionally(failure);
                                        });
                    };
            var first = f.start(RetainedHost.INSTANCE);
            try {
                get(gate.started());
                var stopped = f.host.shutdown(Duration.ofSeconds(10));
                RetainedHost.awaitCondition(
                        "host did not start draining",
                        () -> f.host.status().state() == ZLinkFrameworkRuntimeState.DRAINING);
                assertFalse(stopped.toCompletableFuture().isDone());
                gate.release().complete(null);
                assertEquals(ZLinkObjectCommitResult.COMMITTED, get(ready));
                get(stopped);
                assertTrue(first.isDone());
            } finally {
                gate.release().complete(null);
            }
        }
    }

    @Test
    void shutdownEndsInstanceSettlementBeforeTheReadyAnswerArrives() throws Exception {
        String id = RetainedHost.INSTANCE;
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            var answer = f.holdReadyAnswer(id);
            var first = f.start(id);
            try {
                get(answer.started());
                var closed = f.host.shutdown(Duration.ofSeconds(1));
                get(closed);
                assertFalse(answer.release().isDone());
                assertEquals(0, f.locations.localGenerationCount());
                assertThrows(ExecutionException.class, () -> get(first));
                assertEquals(0, f.state.instanceCalls.get());
                assertFalse(f.isLocal(id));
            } finally {
                answer.release().complete(null);
            }
        }
    }

    @Test
    void anInstanceReservationWaitsForLocalPublicationToEnd() throws Exception {
        String id = RetainedHost.INSTANCE;
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            var held = f.holdReservation();
            var next = f.start(id);
            var publishing = new CompletableFuture<Void>();
            try {
                get(held.started());
                // Keep the local registration slot independently of the commit reply.
                var previous = f.locations.startCreation();
                var registered = previous.publishSpot(f.pendingReservation, () -> publishing);
                previous.tracked();
                held.release().complete(null);
                RetainedHost.awaitCondition(
                        "Instance did not wait for local publication",
                        () -> next.isDone() || f.locations.hasLocalWaiter(RetainedHost.key(id)));
                assertFalse(next.isDone());
                assertEquals(0, f.state.instanceStarts.get());
                publishing.complete(null);
                get(registered);
                assertEquals(1, get(next).handled());
            } finally {
                publishing.complete(null);
                held.release().complete(null);
            }
        }
    }

    @Test
    void aLateInstanceReadyAnswerCannotReplaceAHigherGeneration() throws Exception {
        String id = RetainedHost.INSTANCE;
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            var registration = f.holdReadyAnswer(id);
            var first = f.start(id);
            try {
                get(registration.started());
                var old = f.authorityOf(id);
                f.replaceLease();
                assertFails(ZLinkFrameworkErrorKind.UNAVAILABLE, first);
                f.awaitDiscardedRecord(id);
                var reserved = f.holdReservation();
                var next = f.start(id);
                get(reserved.started());
                var newer = f.authorityOf(id);
                assertTrue(newer.objectGeneration() > old.objectGeneration());
                registration.release().complete(null);
                assertEquals(newer.storeVersion(), f.authorityOf(id).storeVersion());
                assertEquals(newer.pendingCreation(), f.authorityOf(id).pendingCreation());
                assertFalse(f.isLocal(id));
                reserved.release().complete(null);
                assertEquals(1, get(next).handled());
                assertEquals(newer.objectGeneration(), f.authorityOf(id).objectGeneration());
                assertTrue(f.isLocal(id));
                // The reply and removal can complete independently.
                RetainedHost.awaitCondition(
                        "the preceding local generation remained after release",
                        () -> f.locations.localGenerationCount() == 0);
            } finally {
                registration.release().complete(null);
            }
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
            value = ZLinkFrameworkErrorKind.class,
            names = {"UNAVAILABLE", "DEADLINE_EXCEEDED", "SHUTTING_DOWN"})
    void aHigherReservationEndsWhileWaitingForTheOldSpot(ZLinkFrameworkErrorKind expected)
            throws Exception {
        String id = RetainedHost.ROOM;
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            f.create(id);
            var old = f.authorityOf(id);
            var key = RetainedHost.key(id);
            int before = f.state.roomFactories.get();
            var gate = new HeldAnswer();
            // Fence the target's deadline independently of the requester's timeout.
            try {
                var releasing =
                        CompletableFuture.supplyAsync(
                                () ->
                                        f.locations.discardAfterFenceForTest(
                                                key,
                                                () -> {
                                                    gate.started().complete(null);
                                                    gate.release().join();
                                                }));
                get(gate.started());
                assertEquals(1, f.locations.localGenerationCount());
                f.reserveHigherRoom(old);
                var replies = new AtomicInteger();
                var slot =
                        f.roomTarget(
                                        expected == ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED
                                                ? System.currentTimeMillis() + 5000
                                                : Long.MAX_VALUE)
                                .whenComplete((value, failure) -> replies.incrementAndGet());
                RetainedHost.awaitCondition(
                        "the higher generation did not wait",
                        () ->
                                slot.toCompletableFuture().isDone()
                                        || f.locations.hasLocalWaiter(key));
                assertFalse(slot.toCompletableFuture().isDone());
                CompletableFuture<Boolean> renewal = null;
                if (expected == ZLinkFrameworkErrorKind.UNAVAILABLE) {
                    var ended = f.locations.currentOwnerToken();
                    f.endLease();
                    renewal = f.locations.renewOwnerLeaseOnce().toCompletableFuture();
                    RetainedHost.awaitCondition(
                            "no lease was taken after the lost one",
                            () ->
                                    f.locations.isOwnerAdmissionOpen()
                                            && !f.locations.currentOwnerToken().equals(ended));
                }
                if (expected == ZLinkFrameworkErrorKind.SHUTTING_DOWN) get(f.locations.stop());
                assertFails(expected, slot);
                assertEquals(1, replies.get());
                f.awaitDiscardedRecord(id);
                assertEquals(before, f.state.roomFactories.get());
                gate.release().complete(null);
                get(get(releasing));
                if (renewal != null) get(renewal);
            } finally {
                gate.release().complete(null);
            }
            RetainedHost.awaitCondition(
                    "local work remained", () -> f.locations.localGenerationCount() == 0);
            if (expected == ZLinkFrameworkErrorKind.SHUTTING_DOWN) {
                assertFails(ZLinkFrameworkErrorKind.SHUTTING_DOWN, f.submitCreate(id));
                assertEquals(before, f.state.roomFactories.get());
            } else {
                get(f.submitCreate(id));
                assertEquals(before + 1, f.state.roomFactories.get());
            }
            assertEquals(0, f.locations.localGenerationCount());
        }
    }

    @Test
    void aHigherGenerationReleasesEachExpiredWaitBeforeTheOldCleanupEnds() throws Exception {
        String id = RetainedHost.ROOM;
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            f.create(id);
            var ready = f.authorityOf(id);
            var key = RetainedHost.key(id);
            var gate = new HeldAnswer();
            try {
                var releasing =
                        CompletableFuture.supplyAsync(
                                () ->
                                        f.locations.discardAfterFenceForTest(
                                                key,
                                                () -> {
                                                    gate.started().complete(null);
                                                    gate.release().join();
                                                }));
                get(gate.started());
                assertEquals(1, f.locations.localGenerationCount());
                f.reserveHigherRoom(ready);
                int before = f.state.roomFactories.get();
                for (int i = 0; i < 3; ++i) {
                    var next = f.roomTarget(System.currentTimeMillis() + 5000);
                    RetainedHost.awaitCondition(
                            "the higher generation did not wait",
                            () ->
                                    next.toCompletableFuture().isDone()
                                            || f.locations.hasLocalWaiter(key));
                    assertFalse(next.toCompletableFuture().isDone());
                    assertFails(ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED, next);
                    f.assertRecordRemoved(id);
                    assertEquals(1, f.locations.localGenerationCount());
                    assertEquals(0, f.locations.localWaiterCount(key));
                    assertEquals(before, f.state.roomFactories.get());
                }
                gate.release().complete(null);
                get(get(releasing));
            } finally {
                gate.release().complete(null);
            }
            RetainedHost.awaitCondition(
                    "the old work remained", () -> f.locations.localGenerationCount() == 0);
        }
    }

    @Test
    void aHigherReservationReportsFailedRoomDisposalAsUnavailable() throws Exception {
        String id = RetainedHost.ROOM;
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            f.create(id);
            var old = f.authorityOf(id);
            var busy = f.holdNext(f.state.handling);
            var processing = f.start(id, CompletableFuture.completedFuture(null));
            var cause =
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                            "the application could not close the old room");
            int factories = f.state.roomFactories.get();
            try {
                get(busy.started());
                var ended = f.locations.currentOwnerToken();
                f.endLease();
                var renewal = f.locations.renewOwnerLeaseOnce();
                RetainedHost.awaitCondition(
                        "the old room did not detach",
                        () ->
                                f.locations.isOwnerAdmissionOpen()
                                        && !f.locations.currentOwnerToken().equals(ended)
                                        && f.locations.localGenerationCount() == 0);
                // Post-detach handler disposal failure does not block a higher reservation (§5.1).
                f.reserveHigherRoom(old);
                f.state.disposalFailure = cause;
                busy.release().complete(null);
                get(f.roomTarget(Long.MAX_VALUE));
                assertEquals(factories + 1, f.state.roomFactories.get());
                get(processing.handle((reply, lost) -> null));
                get(renewal.handle((renewed, failed) -> null));
                assertEquals(0, f.locations.localGenerationCount());
            } finally {
                f.state.disposalFailure = null;
                busy.release().complete(null);
            }
            assertEquals(0, f.locations.localGenerationCount());
        }
    }

    /**
     * Location runtime §5.1: a creation whose lease ended ends at once, also when its Ready is
     * already in the Store. The record is then removed like that of any discarded object (§10). For
     * an Actor the Store holds the result Created with that Ready, and the caller reads it (§7).
     */
    @ParameterizedTest
    @ValueSource(strings = {RetainedHost.ROOM, RetainedHost.INSTANCE, RetainedHost.LOBBY_ACTOR})
    void aLostLeaseCleansUpAnObjectWhoseReadyCommitWasNotAnswered(String id) throws Exception {
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            var answer = f.holdReadyAnswer(id);
            // The first request of an Instance Spot creates it.
            var created = id.equals(RetainedHost.INSTANCE) ? f.start(id) : f.submitCreate(id);
            get(answer.started());
            var ready = f.authorityOf(id);

            f.replaceLease();
            if (id.equals(RetainedHost.LOBBY_ACTOR)) {
                assertInstanceOf(ZLinkActorCreateResult.Created.class, get(created));
            } else if (id.equals(RetainedHost.ROOM)) {
                assertEquals(
                        systems.zlink.framework.spots.ZLinkSpotCreateState.CREATED,
                        assertInstanceOf(
                                        systems.zlink.framework.spots.ZLinkSpotCreateResult.class,
                                        get(created))
                                .state());
            } else {
                assertFails(ZLinkFrameworkErrorKind.UNAVAILABLE, created);
            }
            f.assertRecordRemoved(id);

            answer.release().complete(null);
            RetainedHost.awaitCondition(
                    () -> "the lost object stayed: " + f.describe(id), () -> !f.isLocal(id));
            f.assertRecordRemoved(id);
            Reply next = f.awaitReplacement(id, ZLinkFrameworkErrorKind.UNAVAILABLE);
            assertEquals(1, next.handled());
            assertTrue(f.authorityOf(id).objectGeneration() > ready.objectGeneration());
        }
    }

    /**
     * Location runtime §5.1: the caller learns at once that its creation ended. The application
     * code that still runs decides nothing any more, and the ID is free.
     */
    @ParameterizedTest
    @CsvSource({
        RetainedHost.ROOM + ",false",
        RetainedHost.INSTANCE + ",false",
        RetainedHost.LOBBY_ACTOR + ",false",
        RetainedHost.LOBBY_ACTOR + ",true"
    })
    void aLostLeaseEndsACreationWhoseObjectStillInitializes(String id, boolean entrySpotDecides)
            throws Exception {
        try (var warnings = new DisposalWarnings();
                var f = new RetainedHost("source", null, RetainedHost.store())) {
            var initializing =
                    f.holdNext(entrySpotDecides ? f.state.deciding : f.state.initializing);
            var readyWrites = new AtomicInteger();
            // The ended creation gives its reservation back after it has cleaned up its object.
            var cleanedUp = new CompletableFuture<Void>();
            f.calls =
                    (host, method, arguments, call) -> {
                        if (method.equals("commit")) readyWrites.incrementAndGet();
                        if (method.equals("abort")) cleanedUp.complete(null);
                        return call.get();
                    };
            var created = f.start(id);
            get(initializing.started());
            f.replaceLease();
            assertFails(ZLinkFrameworkErrorKind.UNAVAILABLE, created);
            f.assertRecordRemoved(id);

            var following = f.start(id);
            // onCreateActor holds the turn of the Entry Spot, which the next Actor needs as well.
            if (!entrySpotDecides) get(following);
            initializing.release().complete(null);
            Reply next = get(following);
            assertEquals(1, next.handled());
            get(cleanedUp);
            assertEquals(next.next(), f.probe(id), "the ended creation changed nothing");
            assertEquals(1, readyWrites.get(), "only the second creation wrote Ready");
            assertEquals(0, warnings.count(), "the ended creation was not cleaned up");
        }
    }

    /**
     * The lease can also end before the creation starts here. The host that took the reservation
     * has a new lease by then, but the reservation belongs to the ended one.
     */
    @ParameterizedTest
    @ValueSource(strings = {RetainedHost.ROOM, RetainedHost.INSTANCE, RetainedHost.LOBBY_ACTOR})
    void aReservationOfAnEndedLeaseRunsNoFactory(String id) throws Exception {
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            var abortCompleted = f.observeAbort(id);
            if (id.equals(RetainedHost.INSTANCE)) abortCompleted.complete(null);
            var reserved = f.holdReservation();
            var created = f.start(id);
            get(reserved.started());
            f.replaceLease();
            var initializing = f.holdNext(f.state.initializing);
            reserved.release().complete(null);
            assertFails(ZLinkFrameworkErrorKind.UNAVAILABLE, created);
            get(abortCompleted);
            assertFalse(initializing.started().isDone(), "the factory ran");

            initializing.release().complete(null);
            assertTrue(get(f.locations.renewOwnerLeaseOnce()), f.locations::lastError);
            f.assertRecordRemoved(id);
            assertEquals(1, get(f.start(id)).handled());
        }
    }

    /** What the application still does with a discarded object holds up nothing else. */
    @Test
    void aRunningHandlerOfADiscardedSpotHoldsNeitherRenewalsNorOtherObjects() throws Exception {
        String id = RetainedHost.ROOM;
        var storeTime = new MutableClock();
        storeTime.now = Instant.now();
        try (var f =
                new RetainedHost("source", null, new ZLinkInMemoryLocationRepository(storeTime))) {
            f.create(id);
            var handling = f.holdNext(f.state.handling);
            var running = f.start(id, CompletableFuture.completedFuture(null));
            get(handling.started());
            var ended = f.locations.currentOwnerToken();
            f.endLease();
            // This call also waits for the cleanup, a heartbeat does not.
            var withCleanup = f.locations.renewOwnerLeaseOnce().toCompletableFuture();
            RetainedHost.awaitCondition(
                    "no lease was taken after the lost one",
                    () ->
                            f.locations.isOwnerAdmissionOpen()
                                    && !f.locations.currentOwnerToken().equals(ended));
            assertFalse(withCleanup.isDone());
            // A renewal that starts before the first one has begun the cleanup waits for it too.
            var renewals = new ArrayList<CompletableFuture<Boolean>>();
            for (int renewal = 0; renewal < 3; renewal++) {
                var renewedAt = f.locations.ownerLeaseRenewedAt();
                storeTime.now = storeTime.now.plusSeconds(1);
                renewals.add(f.locations.renewOwnerLeaseOnce().toCompletableFuture());
                RetainedHost.awaitCondition(
                        () -> "the lease was not renewed: " + f.locations.lastError(),
                        () -> !renewedAt.equals(f.locations.ownerLeaseRenewedAt()));
            }
            assertEquals(1, get(f.start(RetainedHost.INSTANCE)).handled());

            handling.release().complete(null);
            get(running.handle((reply, failure) -> null));
            assertTrue(get(withCleanup), f.locations::lastError);
            for (var renewal : renewals) assertTrue(get(renewal), f.locations::lastError);
            f.assertRecordRemoved(id);
            assertEquals(1, get(f.start(id)).handled());
        }
    }

    /**
     * Location runtime §5.1: local registration detaches on discard without waiting for a blocked
     * app handler callback, so recreating the same ID succeeds while the old callback still runs.
     */
    @Test
    void sameIdActorRecreatesWhileDiscardedHandlerStillBlocks() throws Exception {
        String id = RetainedHost.LOBBY_ACTOR;
        var storeTime = new MutableClock();
        storeTime.now = Instant.now();
        try (var f =
                new RetainedHost("source", null, new ZLinkInMemoryLocationRepository(storeTime))) {
            f.create(id);
            var old = f.authorityOf(id);
            var handling = f.holdNext(f.state.handling);
            var running = f.start(id, CompletableFuture.completedFuture(null));
            get(handling.started());
            var ended = f.locations.currentOwnerToken();
            f.endLease();
            var withCleanup = f.locations.renewOwnerLeaseOnce().toCompletableFuture();
            RetainedHost.awaitCondition(
                    "no lease was taken after the lost one",
                    () ->
                            f.locations.isOwnerAdmissionOpen()
                                    && !f.locations.currentOwnerToken().equals(ended));
            RetainedHost.awaitCondition(
                    "local discard did not detach while app handler was blocked",
                    () -> f.locations.localGenerationCount() == 0);
            assertFalse(withCleanup.isDone());

            assertTrue(
                    get(
                            f.provider.cleanupDiscarded(
                                    RetainedHost.key(id),
                                    old,
                                    f.locations.currentOwnerToken(),
                                    () -> false)));
            var target = f.node();
            var status = target.status();
            var payload =
                    new ZLinkServiceM6AWireCodec.ApplicationPayload(
                            "zlink.actor-create",
                            "application/json",
                            "{}".getBytes(java.nio.charset.StandardCharsets.UTF_8));
            var intent =
                    new ZLinkInternalMeshNode.ActorCreateIntent(
                            id,
                            "player",
                            status.routingId(),
                            status.lifecycleGeneration(),
                            payload,
                            1L,
                            2L,
                            System.currentTimeMillis() + 5_000L);
            var created =
                    get(
                            target.requestActorCreate(
                                    status.routingId(), intent, RetainedHost.DEADLINE, null));
            assertTrue(created.terminalEnvelope().length > 0);
            assertTrue(f.authorityOf(id).objectGeneration() > old.objectGeneration());
            assertEquals(1, get(f.start(id, CompletableFuture.completedFuture(null))).handled());
            assertFalse(withCleanup.isDone());

            handling.release().complete(null);
            get(running.handle((reply, failure) -> null));
            assertTrue(get(withCleanup), f.locations::lastError);
            assertEquals(2, get(f.start(id, CompletableFuture.completedFuture(null))).handled());
        }
    }

    /**
     * Location runtime §5.1: recreating a User Spot with the same ID succeeds even while a
     * discarded member Actor's handler callback is still blocked.
     */
    @Test
    void sameIdUserSpotRecreatesWhileMemberActorHandlerBlocks() throws Exception {
        String roomId = RetainedHost.ROOM;
        String actorId = RetainedHost.LOBBY_ACTOR;
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            f.create(roomId);
            f.create(actorId);
            var joined = new CompletableFuture<ZLinkActorJoinCompletion>();
            f.state.joins.put(actorId, joined);
            get(
                    f.host.actorClient()
                            .requestToActor(actorId, new RetainedMove(roomId))
                            .timeout(RetainedHost.WAIT)
                            .submit(String.class));
            assertInstanceOf(ZLinkActorJoinCompletion.Accepted.class, get(joined));
            var oldRoom = f.authorityOf(roomId);
            var oldActor = f.authorityOf(actorId);

            var handling = f.holdNext(f.state.handling);
            var running = f.start(actorId, CompletableFuture.completedFuture(null));
            try {
                get(handling.started());
                var ended = f.locations.currentOwnerToken();
                f.endLease();
                var withCleanup = f.locations.renewOwnerLeaseOnce().toCompletableFuture();
                RetainedHost.awaitCondition(
                        "no lease was taken after the lost one",
                        () ->
                                f.locations.isOwnerAdmissionOpen()
                                        && !f.locations.currentOwnerToken().equals(ended));
                RetainedHost.awaitCondition(
                        "local discard did not detach while member Actor handler was blocked",
                        () -> f.locations.localGenerationCount() == 0);
                assertFalse(withCleanup.isDone());

                // Store cleanup of the discarded Room and its member Actor is blocked behind the
                // member Actor's handler, so clean up their expired records as a peer would.
                assertTrue(
                        get(
                                f.provider.cleanupDiscarded(
                                        RetainedHost.key(actorId),
                                        oldActor,
                                        f.locations.currentOwnerToken(),
                                        () -> false)),
                        () -> f.describe(actorId));
                if (get(f.provider.read(RetainedHost.key(roomId), () -> false))
                        instanceof ZLinkAuthoritySnapshot snapshot) {
                    assertTrue(
                            get(
                                    f.provider.cleanupDiscarded(
                                            RetainedHost.key(roomId),
                                            snapshot,
                                            f.locations.currentOwnerToken(),
                                            () -> false)),
                            () -> f.describe(roomId));
                }
                get(f.roomTarget(Long.MAX_VALUE));
                assertTrue(f.authorityOf(roomId).objectGeneration() > oldRoom.objectGeneration());
                assertEquals(
                        1, get(f.start(roomId, CompletableFuture.completedFuture(null))).handled());
                assertFalse(withCleanup.isDone());

                handling.release().complete(null);
                get(running.handle((reply, failure) -> null));
                assertTrue(get(withCleanup), f.locations::lastError);
                assertEquals(
                        2, get(f.start(roomId, CompletableFuture.completedFuture(null))).handled());
            } finally {
                handling.release().complete(null);
            }
        }
    }

    /**
     * Location runtime §5.1: recreating a User Spot with the same ID succeeds even while the
     * discarded Spot's own message handler callback is still blocked.
     */
    @Test
    void sameIdUserSpotRecreatesWhileSpotMessageHandlerBlocks() throws Exception {
        String roomId = RetainedHost.ROOM;
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            f.create(roomId);
            var oldRoom = f.authorityOf(roomId);

            var handling = f.holdNext(f.state.handling);
            var running = f.start(roomId, CompletableFuture.completedFuture(null));
            try {
                get(handling.started());
                var ended = f.locations.currentOwnerToken();
                f.endLease();
                var withCleanup = f.locations.renewOwnerLeaseOnce().toCompletableFuture();
                RetainedHost.awaitCondition(
                        "no lease was taken after the lost one",
                        () ->
                                f.locations.isOwnerAdmissionOpen()
                                        && !f.locations.currentOwnerToken().equals(ended));
                RetainedHost.awaitCondition(
                        "local discard did not detach while Spot message handler was blocked",
                        () -> f.locations.localGenerationCount() == 0);
                assertFalse(withCleanup.isDone());

                if (get(f.provider.read(RetainedHost.key(roomId), () -> false))
                        instanceof ZLinkAuthoritySnapshot snapshot) {
                    assertTrue(
                            get(
                                    f.provider.cleanupDiscarded(
                                            RetainedHost.key(roomId),
                                            snapshot,
                                            f.locations.currentOwnerToken(),
                                            () -> false)),
                            () -> f.describe(roomId));
                }
                get(f.roomTarget(Long.MAX_VALUE));
                assertTrue(f.authorityOf(roomId).objectGeneration() > oldRoom.objectGeneration());
                assertEquals(
                        1, get(f.start(roomId, CompletableFuture.completedFuture(null))).handled());
                assertFalse(withCleanup.isDone());

                handling.release().complete(null);
                get(running.handle((reply, failure) -> null));
                assertTrue(get(withCleanup), f.locations::lastError);
                assertEquals(
                        2, get(f.start(roomId, CompletableFuture.completedFuture(null))).handled());
            } finally {
                handling.release().complete(null);
            }
        }
    }

    /**
     * Location runtime §5.1: recreating a User Spot with the same ID succeeds even while the
     * discarded Spot's own timer handler callback is still blocked.
     */
    @Test
    void sameIdUserSpotRecreatesWhileSpotTimerHandlerBlocks() throws Exception {
        String roomId = RetainedHost.ROOM;
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            f.state.enableRoomTimer = true;
            var timerHandling = f.holdNext(f.state.timerHandling);
            try {
                f.create(roomId);
                var oldRoom = f.authorityOf(roomId);
                get(timerHandling.started());

                var ended = f.locations.currentOwnerToken();
                f.endLease();
                var withCleanup = f.locations.renewOwnerLeaseOnce().toCompletableFuture();
                RetainedHost.awaitCondition(
                        "no lease was taken after the lost one",
                        () ->
                                f.locations.isOwnerAdmissionOpen()
                                        && !f.locations.currentOwnerToken().equals(ended));
                RetainedHost.awaitCondition(
                        "local discard did not detach while Spot timer handler was blocked",
                        () -> f.locations.localGenerationCount() == 0);
                assertFalse(withCleanup.isDone());

                if (get(f.provider.read(RetainedHost.key(roomId), () -> false))
                        instanceof ZLinkAuthoritySnapshot snapshot) {
                    assertTrue(
                            get(
                                    f.provider.cleanupDiscarded(
                                            RetainedHost.key(roomId),
                                            snapshot,
                                            f.locations.currentOwnerToken(),
                                            () -> false)),
                            () -> f.describe(roomId));
                }
                get(f.roomTarget(Long.MAX_VALUE));
                assertTrue(f.authorityOf(roomId).objectGeneration() > oldRoom.objectGeneration());
                assertEquals(
                        1, get(f.start(roomId, CompletableFuture.completedFuture(null))).handled());
                assertFalse(withCleanup.isDone());

                timerHandling.release().complete(null);
                assertTrue(get(withCleanup), f.locations::lastError);
                assertEquals(
                        2, get(f.start(roomId, CompletableFuture.completedFuture(null))).handled());
            } finally {
                timerHandling.release().complete(null);
            }
        }
    }

    /**
     * Location runtime §5.1: recreating an Instance Spot with the same ID succeeds even while the
     * discarded Instance Spot's timer handler is still blocked, and detaching cancels its idle
     * check.
     */
    @Test
    void sameIdInstanceSpotRecreatesWhileTimerHandlerBlocksAndCancelsIdleCheck() throws Exception {
        String instanceId = RetainedHost.INSTANCE;
        Duration idleTimeout = Duration.ofMinutes(1);
        long idleTimeoutNanos = idleTimeout.toNanos();
        var backing = RetainedHost.store();
        var backingTimerExecutor =
                java.util.concurrent.Executors.newSingleThreadScheduledExecutor();
        var idleChecks =
                new java.util.concurrent.CopyOnWriteArrayList<
                        java.util.concurrent.ScheduledFuture<?>>();
        var recordingTimerExecutor =
                (java.util.concurrent.ScheduledExecutorService)
                        Proxy.newProxyInstance(
                                java.util.concurrent.ScheduledExecutorService.class
                                        .getClassLoader(),
                                new Class<?>[] {
                                    java.util.concurrent.ScheduledExecutorService.class
                                },
                                (proxy, method, arguments) -> {
                                    try {
                                        Object result =
                                                method.invoke(backingTimerExecutor, arguments);
                                        if (method.getName().equals("schedule")
                                                && arguments != null
                                                && arguments.length == 3
                                                && arguments[1] instanceof Long delay
                                                && arguments[2] instanceof TimeUnit unit
                                                && unit.toNanos(delay) == idleTimeoutNanos
                                                && result
                                                        instanceof
                                                        java.util.concurrent.ScheduledFuture<?>
                                                                future) {
                                            idleChecks.add(future);
                                        }
                                        return result;
                                    } catch (InvocationTargetException failure) {
                                        throw failure.getCause();
                                    }
                                });
        try (var f =
                new RetainedHost("source", null, backing, idleTimeout, recordingTimerExecutor)) {
            f.state.enableInstanceTimer = true;
            var timerHandling = f.holdNext(f.state.timerHandling);
            try {
                f.create(instanceId);
                var oldInstance = f.authorityOf(instanceId);
                get(timerHandling.started());
                RetainedHost.awaitCondition(
                        "the Instance Spot did not schedule its idle check",
                        () -> !idleChecks.isEmpty());
                var gen1IdleCheck = idleChecks.get(0);
                assertFalse(gen1IdleCheck.isCancelled());

                var ended = f.locations.currentOwnerToken();
                f.endLease();
                var withCleanup = f.locations.renewOwnerLeaseOnce().toCompletableFuture();
                RetainedHost.awaitCondition(
                        "no lease was taken after the lost one",
                        () ->
                                f.locations.isOwnerAdmissionOpen()
                                        && !f.locations.currentOwnerToken().equals(ended));
                RetainedHost.awaitCondition(
                        "local discard did not detach while Instance Spot timer handler blocked",
                        () -> f.locations.localGenerationCount() == 0);
                assertFalse(withCleanup.isDone());
                assertTrue(gen1IdleCheck.isCancelled());

                if (get(f.provider.read(RetainedHost.key(instanceId), () -> false))
                        instanceof ZLinkAuthoritySnapshot snapshot) {
                    assertTrue(
                            get(
                                    f.provider.cleanupDiscarded(
                                            RetainedHost.key(instanceId),
                                            snapshot,
                                            f.locations.currentOwnerToken(),
                                            () -> false)),
                            () -> f.describe(instanceId));
                }
                assertEquals(
                        1,
                        get(f.start(instanceId, CompletableFuture.completedFuture(null)))
                                .handled());
                assertTrue(
                        f.authorityOf(instanceId).objectGeneration()
                                > oldInstance.objectGeneration());
                assertFalse(withCleanup.isDone());
                RetainedHost.awaitCondition(
                        "the recreated Instance Spot did not schedule its own idle check",
                        () -> idleChecks.size() >= 2);
                assertFalse(idleChecks.get(idleChecks.size() - 1).isCancelled());

                timerHandling.release().complete(null);
                assertTrue(get(withCleanup), f.locations::lastError);
                assertEquals(
                        2,
                        get(f.start(instanceId, CompletableFuture.completedFuture(null)))
                                .handled());
            } finally {
                timerHandling.release().complete(null);
            }
        } finally {
            backingTimerExecutor.shutdownNow();
        }
    }

    /**
     * A Join already in flight on a User Spot's lane that commits after the initial member discard
     * pass must still be discarded by the post-drain discardLocalMembers pass when {@code
     * onJoinCompleted} runs before the second discard pass.
     */
    @Test
    void joinCallbackBeforeSecondDiscardOnDiscardedUserSpotDiscardsActor() throws Exception {
        String roomId = RetainedHost.ROOM;
        String actorId = RetainedHost.LOBBY_ACTOR;
        String holderId = "player-holder";
        String holderKey = RetainedHost.key(holderId);
        var holderCommitting = new HeldAnswer();
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            f.create(roomId);
            f.create(actorId);
            f.create(holderId);
            f.move(holderId, roomId);
            var joined = new CompletableFuture<ZLinkActorJoinCompletion>();
            var committing = new HeldAnswer();
            var inFlight =
                    holdLateCommittingJoinOnDiscardedUserSpot(
                            f,
                            roomId,
                            actorId,
                            joined,
                            committing,
                            (host, method, arguments, call) -> {
                                if (method.equals("compareExchange")
                                        && arguments.length > 0
                                        && holderKey.equals(arguments[0])) {
                                    holderCommitting.started().complete(null);
                                    return holderCommitting
                                            .release()
                                            .thenCompose(ignored -> call.get());
                                }
                                return call.get();
                            });
            // Hold an existing member's move to Entry so the Spot's first discardLocalMembers pass
            // waits on moveCompletion() while the Spot lane stays free for the committing Join and
            // onJoinCompleted to finish first.
            var holderMoving =
                    f.host.actorClient()
                            .requestToActor(holderId, new RetainedMove(RetainedHost.ENTRY))
                            .timeout(RetainedHost.WAIT)
                            .submit(String.class)
                            .toCompletableFuture();
            try {
                get(holderCommitting.started());
                var actors = ZLinkFrameworkRuntimeTestAccess.actors(f.host);
                var holder = get(actors.localActorAsync(holderId)).orElseThrow();
                var move = actors.awaitMoveCompletion(holder).toCompletableFuture();
                int waiters = move.getNumberOfDependents();
                var discarded = discardOnlyUserSpot(f, roomId);
                // Detachment can finish before the first member pass starts waiting on the holder.
                RetainedHost.awaitCondition(
                        "the first discard pass did not wait for the holder move",
                        () -> move.getNumberOfDependents() > waiters);
                committing.release().complete(null);

                assertInstanceOf(ZLinkActorJoinCompletion.Failed.class, get(joined));
                assertFalse(discarded.isDone());
                assertTrue(f.isLocal(actorId));

                holderCommitting.release().complete(null);
                get(discarded);
                get(holderMoving.handle((value, failure) -> null));
                get(inFlight.handle((value, failure) -> null));
                RetainedHost.awaitCondition(
                        "the late-committing member Actor was left alive on the discarded Spot",
                        () -> !f.isLocal(actorId));
            } finally {
                holderCommitting.release().complete(null);
                committing.release().complete(null);
            }
        }
    }

    /**
     * When the post-drain discardLocalMembers pass discards the late-committing Actor before its
     * Join completion callback starts, the Actor is removed without invoking {@code
     * onJoinCompleted} or logging a callback failure.
     */
    @Test
    void secondDiscardBeforeJoinCallbackOnDiscardedUserSpotDiscardsActor() throws Exception {
        String roomId = RetainedHost.ROOM;
        String actorId = RetainedHost.LOBBY_ACTOR;
        var joined = new CompletableFuture<ZLinkActorJoinCompletion>();
        var actorLogger = Logger.getLogger(ZLinkActorRuntime.class.getName());
        var callbackFailures = new CopyOnWriteArrayList<LogRecord>();
        Handler failureObserver =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        if (record.getLevel().intValue() >= Level.WARNING.intValue()
                                && String.valueOf(record.getMessage())
                                        .contains("Actor Join completion callback failed")) {
                            callbackFailures.add(record);
                        }
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        actorLogger.addHandler(failureObserver);
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            f.create(roomId);
            f.create(actorId);
            var holdingCallback = new HeldAnswer();
            var baseResolver =
                    new ZLinkStoreSpotHandleResolver(
                            new ZLinkStoreLocationResolvers.AddressResolvers(
                                    List.of(OUTAGE_MESH),
                                    ZLinkFrameworkRuntimeTestAccess.storeLocationResolvers(f.host)),
                            f.provider);
            ZLinkFrameworkRuntimeTestAccess.actors(f.host)
                    .setRemoteAddressResolver(
                            new HoldingJoinTerminalResolver(baseResolver, roomId, holdingCallback));
            var committing = new HeldAnswer();
            var inFlight =
                    holdLateCommittingJoinOnDiscardedUserSpot(
                            f, roomId, actorId, joined, committing, RetainedHost.PASS);
            try {
                var discarded = discardOnlyUserSpot(f, roomId);
                committing.release().complete(null);

                get(holdingCallback.started());
                get(discarded);
                assertFalse(f.isLocal(actorId));
                assertFalse(joined.isDone());

                holdingCallback.release().complete(null);
                get(inFlight.handle((value, failure) -> null));
                assertFalse(joined.isDone());
                RetainedHost.awaitCondition(
                        "the late-committing member Actor was left alive on the discarded Spot",
                        () -> !f.isLocal(actorId));
            } finally {
                holdingCallback.release().complete(null);
                committing.release().complete(null);
            }
        } finally {
            actorLogger.removeHandler(failureObserver);
        }
        assertFalse(joined.isDone());
        assertTrue(
                callbackFailures.isEmpty(),
                () -> "unexpected Join completion failure logs: " + callbackFailures);
    }

    private static CompletableFuture<String> holdLateCommittingJoinOnDiscardedUserSpot(
            RetainedHost f,
            String roomId,
            String actorId,
            CompletableFuture<ZLinkActorJoinCompletion> joined,
            HeldAnswer committing,
            StoreCalls extraCalls)
            throws Exception {
        f.state.joins.put(actorId, joined);
        String actorKey = RetainedHost.key(actorId);
        f.calls =
                (host, method, arguments, call) -> {
                    if (method.equals("compareExchange")
                            && arguments.length > 0
                            && actorKey.equals(arguments[0])) {
                        committing.started().complete(null);
                        return committing.release().thenCompose(ignored -> call.get());
                    }
                    return extraCalls.invoke(host, method, arguments, call);
                };
        var moving =
                f.host.actorClient()
                        .requestToActor(actorId, new RetainedMove(roomId))
                        .timeout(RetainedHost.WAIT)
                        .submit(String.class)
                        .toCompletableFuture();
        get(committing.started());
        return moving;
    }

    private static CompletableFuture<Void> discardOnlyUserSpot(RetainedHost f, String roomId)
            throws Exception {
        // Discard ONLY the User Spot (lease stays valid), so the member Actor is discarded
        // solely by the Spot's second discardLocalMembers pass after awaitAllLanes.
        var discarded =
                f.locations
                        .discardAfterFenceForTest(RetainedHost.key(roomId), null)
                        .toCompletableFuture();
        RetainedHost.awaitCondition(
                "the User Spot did not detach while Join commit was in flight",
                () -> !f.isLocal(roomId) && f.locations.localGenerationCount() == 0);
        assertFalse(discarded.isDone());
        return discarded;
    }

    private static final class HoldingJoinTerminalResolver
            implements SpotTransportAddressResolver, SpotHandleResolver {
        private final ZLinkStoreSpotHandleResolver delegate;
        private final String targetSpotId;
        private final HeldAnswer hold;

        HoldingJoinTerminalResolver(
                ZLinkStoreSpotHandleResolver delegate, String targetSpotId, HeldAnswer hold) {
            this.delegate = delegate;
            this.targetSpotId = targetSpotId;
            this.hold = hold;
        }

        @Override
        public CompletionStage<Optional<SpotTransportAddress>> resolve(String spotId) {
            return delegate.resolve(spotId);
        }

        @Override
        public CompletionStage<Optional<SpotTransportAddress>> resolve(SpotHandle handle) {
            return delegate.resolve(handle);
        }

        @Override
        public CompletionStage<Optional<SpotHandle>> resolveSpotHandle(
                String meshName, String spotId) {
            return delegate.resolveSpotHandle(meshName, spotId);
        }

        @Override
        public CompletionStage<Optional<SpotHandle>> resolveSpotHandle(String spotId) {
            return delegate.resolveSpotHandle(spotId);
        }

        @Override
        public <T> CompletionStage<T> observeTerminal(String spotId, CompletionStage<T> stage) {
            CompletionStage<T> observed = delegate.observeTerminal(spotId, stage);
            if (!targetSpotId.equals(spotId)) return observed;
            return observed.handle(
                            (value, failure) -> {
                                hold.started().complete(null);
                                return hold.release()
                                        .handle(
                                                (ignored, unused) -> {
                                                    if (failure != null) {
                                                        throw new CompletionException(failure);
                                                    }
                                                    return value;
                                                });
                            })
                    .thenCompose(Function.identity());
        }
    }

    /**
     * §3.5 step 3: while a handler of an isolated object runs, each renewal writes the lease and
     * leaves the acknowledgment of that ID to a renewal after the handler has ended.
     */
    @ParameterizedTest
    @ValueSource(strings = {RetainedHost.ROOM, RetainedHost.INSTANCE, RetainedHost.LOBBY_ACTOR})
    void aRunningHandlerOfAnIsolatedObjectPutsOnlyItsAcknowledgmentOff(String id) throws Exception {
        var storeTime = new MutableClock();
        storeTime.now = Instant.now();
        var backing = new ZLinkInMemoryLocationRepository(storeTime);
        try (var f = new RetainedHost("source", null, backing)) {
            f.create(id);
            var handling = f.holdNext(f.state.handling);
            var running = f.start(id, CompletableFuture.completedFuture(null));
            get(handling.started());
            String key = RetainedHost.key(id);
            get(
                    backing.write(
                            new systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest(
                                    java.util.List.of(),
                                    java.util.List.of(
                                            new systems.zlink.framework.locationprovider
                                                    .ZLinkStorePut(
                                                    ZLinkAuthorityKeyCodec.storeKey(key),
                                                    new byte[] {'{'},
                                                    null))),
                            () -> false));
            assertThrows(ExecutionException.class, () -> get(f.provider.read(key, () -> false)));

            var renewals = new ArrayList<CompletionStage<Void>>();
            for (int renewal = 0; renewal < 3; renewal++) {
                var renewedAt = f.locations.ownerLeaseRenewedAt();
                storeTime.now = storeTime.now.plusSeconds(1);
                f.now.incrementAndGet();
                // Such a call can also wait for the cleanup, a heartbeat does not.
                renewals.add(
                        f.locations.renewOwnerLeaseOnce().handle((done, failure) -> (Void) null));
                RetainedHost.awaitCondition(
                        () -> "the lease was not renewed: " + f.locations.lastError(),
                        () -> !renewedAt.equals(f.locations.ownerLeaseRenewedAt()));
                assertEquals(0, isolationAcknowledgments(backing), "the handler still runs");
            }

            handling.release().complete(null);
            get(running.handle((reply, failure) -> null));
            for (var renewal : renewals) get(renewal);
            storeTime.now = storeTime.now.plusSeconds(1);
            f.now.incrementAndGet();
            get(f.locations.renewOwnerLeaseOnce().handle((done, failure) -> null));
            assertEquals(1, isolationAcknowledgments(backing), f.locations::lastError);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void settlementRechecksAuthorityBeforeRefusing(boolean finishLocally) throws Exception {
        String id = RetainedHost.INSTANCE;
        String key = RetainedHost.key(id);
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            f.create(id);
            var old =
                    assertInstanceOf(
                            ZLinkAuthoritySnapshot.class, get(f.provider.read(key, () -> false)));
            var handling = f.holdNext(f.state.handling);
            var running = f.start(id, CompletableFuture.completedFuture(null));
            get(handling.started());
            var ended = f.locations.currentOwnerToken();
            f.endLease();
            var renewal = f.locations.renewOwnerLeaseOnce();
            var readReply = new CompletableFuture<Void>();
            var cleanupStarted = new CompletableFuture<Void>();
            var allowCleanup = new CompletableFuture<Void>();
            try {
                RetainedHost.awaitCondition(
                        "old execution still attached",
                        () ->
                                f.locations.isOwnerAdmissionOpen()
                                        && !f.locations.currentOwnerToken().equals(ended)
                                        && !f.isLocal(id)
                                        && f.locations.localGenerationCount() == 0);
                var read = new CompletableFuture<Void>();
                var reads = new AtomicInteger();
                f.calls =
                        (host, method, arguments, call) -> {
                            if (method.equals("cleanupDiscarded") && key.equals(arguments[0])) {
                                cleanupStarted.complete(null);
                                return allowCleanup.thenCompose(ignored -> call.get());
                            }
                            if (method.equals("read") && key.equals(arguments[0])) {
                                if (reads.incrementAndGet() != (finishLocally ? 2 : 1))
                                    return call.get();

                                return call.get()
                                        .thenCompose(
                                                value -> {
                                                    read.complete(null);
                                                    return readReply.thenApply(ignored -> value);
                                                });
                            }
                            return call.get();
                        };
                var settlement = f.locations.settleEndedCreation(key);
                get(read);
                if (finishLocally) {
                    handling.release().complete(null);
                    get(running.handle((value, failure) -> null));
                    get(cleanupStarted);
                } else {
                    assertTrue(
                            get(
                                    f.provider.cleanupDiscarded(
                                            key,
                                            old,
                                            f.locations.currentOwnerToken(),
                                            () -> false)));
                    f.assertRecordRemoved(id);
                }
                readReply.complete(null);
                if (finishLocally) {
                    assertFalse(settlement.toCompletableFuture().isDone());
                    allowCleanup.complete(null);
                }
                get(settlement);
                assertEquals(2, reads.get());
            } finally {
                allowCleanup.complete(null);
                readReply.complete(null);
                handling.release().complete(null);
            }
            get(running.handle((reply, failure) -> null));
            get(renewal);
        }
    }

    /** While local cleanup of a discarded object still runs, settling its ID fails at once. */
    @Test
    void settleEndedCreationRefusesAtOnceWhileLocalCleanupRuns() throws Exception {
        String id = RetainedHost.INSTANCE;
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            f.create(id);
            var handling = f.holdNext(f.state.handling);
            var running = f.start(id, CompletableFuture.completedFuture(null));
            get(handling.started());
            var ended = f.locations.currentOwnerToken();
            f.endLease();
            var withCleanup = f.locations.renewOwnerLeaseOnce();
            RetainedHost.awaitCondition(
                    "no lease was taken after the lost one",
                    () ->
                            f.locations.isOwnerAdmissionOpen()
                                    && !f.locations.currentOwnerToken().equals(ended));
            RetainedHost.awaitCondition(
                    "the running discard did not detach local registration",
                    () -> !f.isLocal(id) && f.locations.localGenerationCount() == 0);
            assertFalse(withCleanup.toCompletableFuture().isDone());
            var key = RetainedHost.key(id);
            assertFails(ZLinkFrameworkErrorKind.UNAVAILABLE, f.locations.settleEndedCreation(key));
            var prior = f.calls;
            try {
                var readFailed = new CompletableFuture<Void>();
                f.calls =
                        (host, method, arguments, call) -> {
                            if (method.equals("read") && key.equals(arguments[0])) {
                                readFailed.complete(null);
                                return CompletableFuture.failedFuture(
                                        new IllegalStateException("read lost"));
                            }
                            return call.get();
                        };
                assertFails(
                        ZLinkFrameworkErrorKind.UNAVAILABLE, f.locations.settleEndedCreation(key));
                assertTrue(readFailed.isDone());

                var readMissing = new CompletableFuture<Void>();
                f.calls =
                        (host, method, arguments, call) -> {
                            if (method.equals("read") && key.equals(arguments[0])) {
                                readMissing.complete(null);
                                return CompletableFuture.completedFuture(
                                        new ZLinkAuthorityMissing(java.time.Instant.now()));
                            }
                            return call.get();
                        };
                get(f.locations.settleEndedCreation(key));
                assertTrue(readMissing.isDone());
            } finally {
                f.calls = prior;
                handling.release().complete(null);
            }
            get(running.handle((reply, failure) -> null));
            assertTrue(get(withCleanup), f.locations::lastError);
            assertEquals(0, f.locations.localGenerationCount());
        }
    }

    private static int isolationAcknowledgments(ZLinkInMemoryLocationRepository store)
            throws Exception {
        return assertInstanceOf(
                        systems.zlink.framework.locationprovider.ZLinkStoreScanPageResult.class,
                        get(
                                store.scan(
                                        new systems.zlink.framework.locationprovider
                                                .ZLinkStoreScanRequest(
                                                "authority-isolation-ack\0", null, 8),
                                        () -> false)))
                .value()
                .items()
                .size();
    }

    /** §5.1: the record names an object that no longer runs, whatever its disposal reported. */
    @ParameterizedTest
    @ValueSource(strings = {RetainedHost.ROOM, RetainedHost.INSTANCE, RetainedHost.LOBBY_ACTOR})
    void aFailedDisposalStillRemovesTheRecordOfTheObject(String id) throws Exception {
        try (var warnings = new DisposalWarnings();
                var f = new RetainedHost("source", null, RetainedHost.store())) {
            f.create(id);
            f.state.failDisposal = true;
            f.replaceLease();
            assertTrue(f.state.failedDisposals.get() > 0, "the disposal did not fail");
            assertEquals(1, warnings.count());
            f.assertRecordRemoved(id);

            f.state.failDisposal = false;
            assertEquals(1, get(f.start(id)).handled());
        }
    }

    /** The Store did not answer the removal, so the next renewal removes the record. */
    @Test
    void theNextRenewalRemovesARecordThatStayed() throws Exception {
        String id = RetainedHost.ROOM;
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            f.create(id);
            var refused = new AtomicInteger();
            f.calls =
                    (host, method, arguments, call) ->
                            method.equals("cleanupDiscarded") && refused.getAndIncrement() == 0
                                    ? CompletableFuture.failedFuture(
                                            new IllegalStateException("Store unavailable"))
                                    : call.get();
            f.endLease();
            get(f.locations.renewOwnerLeaseOnce().handle((done, failure) -> null));
            assertEquals(1, refused.get());
            assertInstanceOf(ZLinkAuthoritySnapshot.class, f.authorityOf(id));

            assertTrue(get(f.locations.renewOwnerLeaseOnce()), f.locations::lastError);
            f.assertRecordRemoved(id);
            assertEquals(1, get(f.start(id)).handled());
        }
    }

    /**
     * Another host reads a Ready that its owner cannot confirm yet because the owner's commit reply
     * and subsequent reads of that key fail. While unconfirmed, a message from another host to that
     * User Spot or Actor fails once; once the owner's reads recover, the owner confirms the Ready,
     * opens the object locally, keeps it across renewal, and handles the next message. An Instance
     * Spot keeps its first request until Ready is confirmed.
     */
    @ParameterizedTest
    @ValueSource(strings = {RetainedHost.ROOM, RetainedHost.INSTANCE, RetainedHost.LOBBY_ACTOR})
    void aMessageFromAnotherHostToAnUnconfirmedReadyEnds(String id) throws Exception {
        var backing = RetainedHost.store();
        try (var owner = new RetainedHost("source", null, backing)) {
            owner.loseReadyAnswers(id);
            CompletionStage<?> created =
                    id.equals(RetainedHost.INSTANCE) ? owner.start(id) : owner.submitCreate(id);
            RetainedHost.awaitCondition(
                    () -> "Ready was not written to the Store: " + owner.describe(id),
                    () ->
                            owner.provider
                                                    .read(RetainedHost.key(id), () -> false)
                                                    .toCompletableFuture()
                                                    .join()
                                            instanceof ZLinkAuthoritySnapshot snap
                                    && snap.steadyReady());
            assertFalse(created.toCompletableFuture().isDone());
            assertTrue(owner.authorityOf(id).steadyReady());
            if (id.equals(RetainedHost.ROOM) || id.equals(RetainedHost.INSTANCE)) {
                assertFalse(owner.isLocal(id));
            }
            try (var other = new RetainedHost("target", owner.endpoint(), backing)) {
                for (var host : java.util.List.of(owner, other)) host.awaitPeer();
                if (id.equals(RetainedHost.INSTANCE)) {
                    long generation = owner.authorityOf(id).objectGeneration();
                    var remote =
                            other.host
                                    .route()
                                    .requestToSpot(id, new RetainedProbe())
                                    .instanceSpot("instance")
                                    .inMesh(OUTAGE_MESH)
                                    .timeout(Duration.ofSeconds(2))
                                    .submit(String.class);
                    assertFails(ZLinkFrameworkErrorKind.UNAVAILABLE, remote);
                    assertEquals(0, owner.state.instanceCalls.get());
                    assertEquals(0, other.state.instanceCalls.get());
                    owner.calls = RetainedHost.PASS;
                    Reply first = (Reply) get(created);
                    assertEquals(1, first.handled());
                    assertTrue(get(owner.locations.renewOwnerLeaseOnce()));
                    assertEquals(first.next(), other.probe(id));
                    assertEquals(generation, owner.authorityOf(id).objectGeneration());
                    assertEquals(1, owner.state.instanceStarts.get());
                    assertEquals(0, other.state.instanceStarts.get());
                    return;
                }
                var asked = other.start(id, CompletableFuture.completedFuture(null));
                assertFails(
                        id.equals(RetainedHost.ROOM)
                                ? ZLinkFrameworkErrorKind.UNAVAILABLE
                                : ZLinkFrameworkErrorKind.NOT_FOUND,
                        asked);
                // Restore the owner's reads: it confirms its own Created terminal and opens it.
                owner.calls = RetainedHost.PASS;
                if (id.equals(RetainedHost.LOBBY_ACTOR)) {
                    assertInstanceOf(ZLinkActorCreateResult.Created.class, get(created));
                } else {
                    assertEquals(
                            systems.zlink.framework.spots.ZLinkSpotCreateState.CREATED,
                            assertInstanceOf(
                                            systems.zlink.framework.spots.ZLinkSpotCreateResult
                                                    .class,
                                            get(created))
                                    .state());
                }
                assertTrue(owner.isLocal(id), "owner must open the confirmed object");
                assertTrue(get(owner.locations.renewOwnerLeaseOnce()), owner.locations::lastError);
                assertTrue(
                        owner.authorityOf(id).steadyReady(),
                        "renewal must not delete a confirmed object record");
                assertEquals(1, other.probe(id).handled());
            }
        }
    }

    /** The host tracks the Ready of a Spot before it registers the Spot for its messages. */
    @Test
    void anInstanceSpotLostBeforeItIsRegisteredDoesNotStay() throws Exception {
        String id = RetainedHost.INSTANCE;
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            var beforeRegistration = f.stopAfterReadyIsTracked();
            var created = f.start(id);
            get(beforeRegistration.started());
            var ready = f.authorityOf(id);
            f.replaceLease();
            f.awaitDiscardedRecord(id);
            beforeRegistration.release().complete(null);
            assertFails(ZLinkFrameworkErrorKind.UNAVAILABLE, created);
            Reply next = f.awaitReplacement(id);
            assertEquals(1, next.handled());
            assertTrue(f.authorityOf(id).objectGeneration() > ready.objectGeneration());
        }
    }

    /**
     * §5.1: a discarded object is not opened again. The lease that ended for this host is renewed
     * with the same token, and until the record of the ended Instance Spot is removed its ID starts
     * no object.
     */
    @Test
    void anEndedInstanceSpotKeepsItsIdUntilItsRecordIsRemoved() throws Exception {
        String id = RetainedHost.INSTANCE;
        var storeTime = new MutableClock();
        storeTime.now = Instant.now();
        try (var f =
                new RetainedHost("source", null, new ZLinkInMemoryLocationRepository(storeTime))) {
            assertEquals(1, get(f.start(id)).handled());
            var ready = f.authorityOf(id);
            var token = f.locations.currentOwnerToken();
            var cleanups = new AtomicInteger();
            var removalAsked = new CompletableFuture<Void>();
            var removal = new CompletableFuture<Void>();
            // The cleanup that the renewal starts gets no answer, so the next one is still to come.
            f.calls =
                    (host, method, arguments, call) -> {
                        if (!method.equals("cleanupDiscarded")) return call.get();
                        if (cleanups.getAndIncrement() == 0)
                            return CompletableFuture.failedFuture(
                                    new IllegalStateException("Store unavailable"));
                        removalAsked.complete(null);
                        return removal.thenCompose(ignored -> call.get());
                    };

            // The Store holds a renewal whose answer this host did not get.
            storeTime.now = storeTime.now.plusSeconds(20);
            assertInstanceOf(
                    ZLinkOwnerLeaseRenewed.class, get(f.provider.renewOwnerLease(token, TTL)));
            f.failRenewal();
            storeTime.now = storeTime.now.plusSeconds(25);
            f.authorityOf(id);
            ZLinkTimerAdmissionTestRuntime.latch(f.locations);
            assertFalse(f.locations.isOwnerAdmissionOpen(), "the known lease did not expire");

            f.store.renew = null;
            f.now.incrementAndGet();
            get(f.locations.renewOwnerLeaseOnce().handle((done, failure) -> null));
            assertEquals(1, cleanups.get());
            assertTrue(f.locations.isOwnerAdmissionOpen(), f.locations::lastError);
            assertEquals(token, f.locations.currentOwnerToken());

            var again = f.start(id);
            var outcome =
                    again.handle(
                            (reply, failure) ->
                                    failure == null
                                            ? "handled " + reply.handled()
                                            : String.valueOf(failure));
            get(CompletableFuture.anyOf(removalAsked, outcome));
            assertFalse(
                    again.isDone(), () -> "the ID of the ended Spot answered: " + outcome.join());
            assertEquals(ready.objectGeneration(), f.authorityOf(id).objectGeneration());

            removal.complete(null);
            assertEquals(1, get(again).handled());
            assertTrue(f.authorityOf(id).objectGeneration() > ready.objectGeneration());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"join", "leave", "join,leave"})
    void recoveryKeepsAnActorThatMovedDuringTheOutage(String moves) throws Exception {
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            f.createRoom();
            f.createActor("mover");
            if (moves.equals("leave")) f.move("mover", RetainedHost.ROOM);
            Reply before = f.probe("mover");
            f.failRenewal();
            for (String move : moves.split(","))
                f.move("mover", move.equals("join") ? RetainedHost.ROOM : RetainedHost.ENTRY);
            f.recover();
            assertEquals(before.next(), f.probe("mover"));
        }
    }

    @Test
    void recoveryKeepsRelocatedObjectsOnTheirTarget() throws Exception {
        var backing = RetainedHost.store();
        try (var source = new RetainedHost("source", null, backing)) {
            source.create(RetainedHost.OBJECTS);
            try (var target = new RetainedHost("target", source.endpoint(), backing)) {
                assertEquals(ZLinkFrameworkRelocationOutcome.RELOCATED, source.relocate(target));
                target.awaitSteady(RetainedHost.OBJECTS);
                target.expectKept(RetainedHost.OBJECTS);
            }
        }
    }

    /** The target refuses either before it records Prepared or at the commit that follows it. */
    @ParameterizedTest
    @CsvSource({
        "room-1 member,false",
        "room-1 member,true",
        "instance-1,false",
        "instance-1,true",
        "lobby-actor,false",
        "lobby-actor,true"
    })
    void recoveryKeepsObjectsThatReturnedToTheirSource(String objects, boolean prepared)
            throws Exception {
        String[] ids = objects.split(" ");
        var backing = RetainedHost.store();
        try (var source = new RetainedHost("source", null, backing)) {
            source.create(ids);
            try (var target = new RetainedHost("target", source.endpoint(), backing)) {
                if (prepared) target.calls = RetainedHost::refuseCommit;
                else target.state.refuseRestore = true;
                var deadline =
                        prepared ? RetainedHost.REFUSED_COMMIT_DEADLINE : RetainedHost.DEADLINE;
                assertNotEquals(
                        ZLinkFrameworkRelocationOutcome.RELOCATED,
                        source.relocate(target, deadline));
                assertEquals(prepared, target.refusedCommits.get() > 0);
                source.awaitSteady(ids);
                source.expectKept(ids);
            }
        }
    }

    /** The first renewal finds the relocation still Prepared; the second follows its abort. */
    @ParameterizedTest
    @ValueSource(strings = {"room-1 member", "lobby-actor"})
    void recoveryKeepsAnActorWhoseRelocationIsStillPrepared(String objects) throws Exception {
        String[] ids = objects.split(" ");
        var backing = RetainedHost.store();
        try (var source = new RetainedHost("source", null, backing)) {
            source.create(ids);
            var expected = new java.util.LinkedHashMap<String, Reply>();
            for (String id : ids) expected.put(id, source.probe(id).next());
            try (var target = new RetainedHost("target", source.endpoint(), backing)) {
                var prepared = new CompletableFuture<Void>();
                var refuse = new CompletableFuture<Void>();
                target.calls =
                        (host, method, arguments, call) -> {
                            if (!RetainedHost.isCommit(method, arguments)) return call.get();
                            prepared.complete(null);
                            return refuse.thenCompose(
                                    ignored ->
                                            RetainedHost.refuseCommit(
                                                    host, method, arguments, call));
                        };
                var relocation =
                        source.startRelocation(target, RetainedHost.REFUSED_COMMIT_DEADLINE);
                try {
                    get(prepared);
                    source.failRenewal();
                    source.recover();
                } finally {
                    refuse.complete(null);
                }
                assertNotEquals(
                        ZLinkFrameworkRelocationOutcome.RELOCATED,
                        relocation.get(60, TimeUnit.SECONDS).outcome());
                source.awaitSteady(ids);
                source.recover();
                for (String id : ids) assertEquals(expected.get(id), source.probe(id));
            }
        }
    }

    /** The recovery check ends while Close waits for its Closing write or for OnClosing. */
    @ParameterizedTest
    @ValueSource(strings = {"before the write", "before the write result", "in OnClosing"})
    void recoveryLeavesAClosingUserSpotToItsOwnClose(String held) throws Exception {
        boolean writePending = !held.equals("in OnClosing");
        boolean written = !held.equals("before the write");
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            var room = f.createRoom();
            f.failRenewal();
            var applied = new CompletableFuture<Void>();
            var reply = new CompletableFuture<Void>();
            f.state.closing = new CompletableFuture<>();
            if (writePending)
                f.calls =
                        (host, method, arguments, call) -> {
                            if (!method.equals("compareExchange")) return call.get();
                            host.calls = RetainedHost.PASS;
                            var result = written ? call.get() : null;
                            applied.complete(null);
                            return written
                                    ? reply.thenCompose(ignored -> result)
                                    : reply.thenCompose(ignored -> call.get());
                        };
            var closed = f.host.spotManager().close(room);
            get(writePending ? applied : f.state.closingStarted);
            var recovery = f.renewAfterFailure();
            assertTrue(get(recovery), "a renewal waits for no object");
            reply.complete(null);
            f.state.closing.complete(null);
            assertTrue(get(closed));
            f.recover();
            assertInstanceOf(
                    ZLinkAuthorityMissing.class,
                    get(
                            f.provider.read(
                                    ZLinkAuthorityKeyCodec.spot(RetainedHost.ROOM), () -> false)));
            f.createRoom();
            assertEquals(1, f.probe(RetainedHost.ROOM).handled());
        }
    }

    @Test
    void recoveryIgnoresAUserSpotThatClosedDuringTheOutage() throws Exception {
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            var room = f.createRoom();
            Reply instance = f.probe(RetainedHost.INSTANCE);
            f.failRenewal();
            assertTrue(get(f.host.spotManager().close(room)));
            f.recover();
            assertEquals(instance.next(), f.probe(RetainedHost.INSTANCE));
            f.createRoom();
            assertEquals(1, f.probe(RetainedHost.ROOM).handled());
        }
    }

    /** Location runtime §5.1: a new token continues no object, whenever that was created. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aNewOwnerTokenDiscardsEveryObject(boolean createdDuringTheOutage) throws Exception {
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            if (createdDuringTheOutage) f.failRenewal();
            f.create(RetainedHost.OBJECTS);
            var before = new java.util.LinkedHashMap<String, Reply>();
            for (String id : RetainedHost.OBJECTS) before.put(id, f.probe(id));

            f.replaceLease();
            for (String id : RetainedHost.OBJECTS)
                RetainedHost.awaitCondition(
                        () -> "the ended token still runs " + f.describe(id), () -> !f.isLocal(id));
            for (String id : RetainedHost.OBJECTS) f.assertRecordRemoved(id);

            f.create(RetainedHost.OBJECTS);
            for (String id : RetainedHost.OBJECTS) {
                Reply next = f.probe(id);
                assertNotEquals(before.get(id).object(), next.object(), id);
                assertEquals(2, next.handled(), id);
            }
        }
    }

    /** Identity of the live object and the number of requests it has handled. */
    private record Reply(int object, int handled) {
        static Reply parse(String value) {
            var parts = value.split(":");
            return new Reply(Integer.parseInt(parts[0]), Integer.parseInt(parts[1]));
        }

        Reply next() {
            return new Reply(object, handled + 1);
        }
    }

    /** A step of the host that waits for {@code release} after it reported {@code started}. */
    /** Counts the warnings about an object whose local disposal failed. */
    private static final class DisposalWarnings extends Handler implements AutoCloseable {
        private static final String END = "end of the warnings";
        private final Logger logger = Logger.getLogger(ZLinkLocationRuntime.class.getName());
        private final AtomicInteger count = new AtomicInteger();
        private final CompletableFuture<Void> end = new CompletableFuture<>();

        DisposalWarnings() {
            logger.addHandler(this);
        }

        /** Warnings are delivered in order by another thread. */
        int count() throws Exception {
            ZLinkTelemetryOwner.log(null, logger, Level.WARNING, () -> END, null);
            get(end);
            return count.get();
        }

        @Override
        public void publish(LogRecord record) {
            String message = String.valueOf(record.getMessage());
            if (message.startsWith("location.object_disposal_failed")) count.incrementAndGet();
            if (message.equals(END)) end.complete(null);
        }

        @Override
        public void flush() {}

        @Override
        public void close() {
            logger.removeHandler(this);
        }
    }

    private record HeldAnswer(CompletableFuture<Void> started, CompletableFuture<Void> release) {
        HeldAnswer() {
            this(new CompletableFuture<>(), new CompletableFuture<>());
        }
    }

    @FunctionalInterface
    private interface StoreCalls {
        CompletionStage<?> invoke(
                RetainedHost host,
                String method,
                Object[] arguments,
                java.util.function.Supplier<CompletionStage<?>> call);
    }

    /**
     * A real host whose lease renewals can fail while every other Store call still works. Objects
     * keep their request count in memory only, so a kept count proves the same live object.
     */
    private static final class RetainedHost implements AutoCloseable {
        static final Duration WAIT = Duration.ofSeconds(20);
        static final String ENTRY = "entry";
        static final String ROOM = "room-1";
        static final String INSTANCE = "instance-1";
        static final String MEMBER = "member";
        static final String LOBBY_ACTOR = "lobby-actor";
        static final String[] OBJECTS = {ROOM, INSTANCE, MEMBER, LOBBY_ACTOR};
        static final Duration DEADLINE = Duration.ofSeconds(15);

        /** A refused commit ends a relocation only at its deadline. */
        static final Duration REFUSED_COMMIT_DEADLINE = Duration.ofSeconds(5);

        static final StoreCalls PASS = (host, method, arguments, call) -> call.get();

        /** Store time stands still, so a slow run cannot expire a lease. */
        static ZLinkInMemoryLocationRepository store() {
            return new ZLinkInMemoryLocationRepository(Clock.fixed(Instant.now(), ZoneOffset.UTC));
        }

        final AtomicLong now = new AtomicLong(1);
        private final java.util.concurrent.atomic.AtomicReference<Throwable> outageFailure =
                new java.util.concurrent.atomic.AtomicReference<>();
        private HeldAnswer heldAnswer;
        private volatile ZLinkObjectReservation pendingReservation;
        private volatile String observedAbortKey;
        private volatile CompletableFuture<Void> observedAbort;
        final ZLinkLocationRepository provider;
        final LeaseStore store;
        final RetainedState state = new RetainedState();
        final AtomicInteger refusedCommits = new AtomicInteger();
        final ZLinkLocationRuntime locations;
        final ZLinkFrameworkRuntime host;
        volatile StoreCalls calls = PASS;

        RetainedHost(String name, String peer, ZLinkInMemoryLocationRepository backing)
                throws Exception {
            this(name, peer, backing, null, null);
        }

        RetainedHost(
                String name,
                String peer,
                ZLinkInMemoryLocationRepository backing,
                Duration instanceSpotIdleTimeout,
                java.util.concurrent.ScheduledExecutorService spotTimerExecutor)
                throws Exception {
            provider = new ZLinkProviderLocationRepository(backing, now::get, RELEASE_WAIT);
            store = new LeaseStore(provider);
            var options = outageOptions(backing);
            var mesh = options.addRouteMesh(OUTAGE_MESH).listen("tcp://127.0.0.1:0");
            if (instanceSpotIdleTimeout != null) {
                mesh.setInstanceSpotIdleTimeout(instanceSpotIdleTimeout);
            }
            if (peer != null) mesh.peerConnections().connect(peer);
            var objects = mesh.objects().server();
            objects.addEntrySpot(RetainedLobby.class);
            objects.addActorFactory(
                    "player",
                    RetainedActor.class,
                    RetainedActorFactory.class,
                    factory -> factory.preserveStateWith(RetainedActorState.class));
            objects.addSpotFactory(
                    "room",
                    RetainedRoom.class,
                    factory -> factory.preserveStateWith(RetainedRoomState.class));
            objects.addInstanceSpotFactory(
                    "instance",
                    RetainedInstance.class,
                    factory -> factory.preserveStateWith(RetainedInstanceState.class));
            var repository =
                    (ZLinkLocationRepository)
                            Proxy.newProxyInstance(
                                    ZLinkLocationRepository.class.getClassLoader(),
                                    new Class<?>[] {ZLinkLocationRepository.class},
                                    (proxy, method, arguments) -> {
                                        if (method.getName().equals("renewOwnerLease"))
                                            return invoke(store, method, arguments);
                                        if (!CompletionStage.class.isAssignableFrom(
                                                method.getReturnType()))
                                            return invoke(provider, method, arguments);
                                        CompletionStage<?> result =
                                                calls.invoke(
                                                        this,
                                                        method.getName(),
                                                        arguments,
                                                        () ->
                                                                (CompletionStage<?>)
                                                                        invoke(
                                                                                provider, method,
                                                                                arguments));
                                        if (method.getName().equals("abort")
                                                && arguments[0]
                                                        instanceof
                                                        ZLinkObjectReservation reservation
                                                && reservation
                                                        .authorityKey()
                                                        .equals(observedAbortKey)) {
                                            var signal = observedAbort;
                                            if (signal != null)
                                                result.whenComplete(
                                                        (ignored, failure) ->
                                                                signal.complete(null));
                                        }
                                        return result;
                                    });
            var registered = ZLinkRegisteredLocationStores.fromUnified(repository);
            locations =
                    new ZLinkLocationRuntime(
                            registered,
                            "retained-" + name,
                            TTL,
                            Duration.ofSeconds(5),
                            Duration.ofSeconds(3),
                            now::get,
                            new ZLinkLocationFirstHeartbeatTest.RecordingScheduler(),
                            new ZLinkStateLane(Runnable::run));
            var construction =
                    new ZLinkFrameworkRuntimeTestAccess.Construction()
                            .locationRuntime(locations)
                            .locationStores(registered);
            if (spotTimerExecutor != null) {
                construction.spotTimerExecutor(spotTimerExecutor);
            }
            host =
                    ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                            options,
                            new ZLinkJavaBackendAdapterFactory(),
                            ZLinkHandlerActivator.services().add(RetainedState.class, state),
                            null,
                            construction);
            try {
                get(ZLinkFrameworkRuntimeTestAccess.startupCompletion(host));
                assertTrue(host.isReady());
            } catch (Exception | Error failure) {
                host.close();
                throw failure;
            }
        }

        private static Object invoke(
                Object target, java.lang.reflect.Method method, Object[] arguments) {
            try {
                return method.invoke(target, arguments);
            } catch (InvocationTargetException failure) {
                if (failure.getCause() instanceof RuntimeException error) throw error;
                throw new CompletionException(failure.getCause());
            } catch (IllegalAccessException failure) {
                throw new IllegalStateException(failure);
            }
        }

        static boolean isCommit(String method, Object[] arguments) {
            return method.equals("commitAggregate")
                    || method.equals("compareExchange")
                            && arguments[2] instanceof ZLinkAuthorityNewOwner;
        }

        static CompletionStage<?> refuseCommit(
                RetainedHost host,
                String method,
                Object[] arguments,
                java.util.function.Supplier<CompletionStage<?>> call) {
            if (!isCommit(method, arguments)) return call.get();
            host.refusedCommits.incrementAndGet();
            return CompletableFuture.failedFuture(new IllegalStateException("commit refused"));
        }

        static String key(String id) {
            return id.equals(ROOM) || id.equals(INSTANCE)
                    ? ZLinkAuthorityKeyCodec.spot(id)
                    : ZLinkAuthorityKeyCodec.actor(id);
        }

        ZLinkAuthoritySnapshot authorityOf(String id) throws Exception {
            return assertInstanceOf(
                    ZLinkAuthoritySnapshot.class, get(provider.read(key(id), () -> false)));
        }

        /** Completes when the selected reservation's abort call finishes. */
        CompletableFuture<Void> observeAbort(String id) {
            observedAbortKey = key(id);
            observedAbort = new CompletableFuture<>();
            return observedAbort;
        }

        /** Creates the object and sends it its first request. */
        CompletableFuture<Reply> start(String id) {
            return start(id, submitCreate(id));
        }

        /** Sends the object a request after {@code before}. */
        CompletableFuture<Reply> start(String id, CompletionStage<?> before) {
            return before.thenApplyAsync(
                            ignored -> {
                                try {
                                    return Reply.parse(request(id));
                                } catch (Exception failure) {
                                    throw new CompletionException(failure);
                                }
                            })
                    .toCompletableFuture();
        }

        void awaitDiscardedRecord(String id) throws Exception {
            String key = key(id);
            awaitCondition(
                    () -> "the record of a discarded object stayed: " + describe(id),
                    () ->
                            provider.read(key, () -> false).toCompletableFuture().join()
                                    instanceof ZLinkAuthorityMissing);
        }

        /**
         * Starts the Instance Spot again after its loss. A request that joins the lost activation
         * while that is still ending fails with it, but the ID must become usable.
         */
        Reply awaitReplacement(String id) throws Exception {
            return awaitReplacement(id, ZLinkFrameworkErrorKind.NOT_FOUND);
        }

        /** While the ended object is disposed, its ID answers {@code ending}. */
        Reply awaitReplacement(String id, ZLinkFrameworkErrorKind ending) throws Exception {
            long until = System.nanoTime() + WAIT.toNanos();
            while (true) {
                var started = start(id);
                if (get(started.handle((reply, failure) -> failure == null))) return started.join();
                assertFails(ending, started);
                assertTrue(System.nanoTime() < until, "the lost Spot kept its ID");
                Thread.sleep(5);
            }
        }

        /** Stops the activation after its Ready is tracked and before the Spot is registered. */
        HeldAnswer stopAfterReadyIsTracked() {
            var held = new HeldAnswer();
            heldAnswer = held;
            ZLinkSpotRuntimeTestAccess.beforeInstanceRegistration(
                    ZLinkFrameworkRuntimeTestAccess.spots(host),
                    () -> {
                        if (held.started().complete(null)) held.release().join();
                    });
            return held;
        }

        /** An Instance Spot has no call of its own: its first request creates it. */
        CompletionStage<?> submitCreate(String id) {
            if (id.equals(ROOM)) return host.spotManager().getOrCreate(ROOM, "room").submit();
            if (id.equals(INSTANCE)) return CompletableFuture.completedFuture(null);
            return host.actorManager().create(id, "player").submit();
        }

        /** Stops the application at its next use of {@code step}. */
        HeldAnswer holdNext(java.util.concurrent.atomic.AtomicReference<HeldAnswer> step) {
            var held = new HeldAnswer();
            heldAnswer = held;
            step.set(held);
            return held;
        }

        /** The Store applies Ready, but answers neither that write nor subsequent reads of it. */
        void loseReadyAnswers(String id) {
            String key = key(id);
            var commitLost = new java.util.concurrent.atomic.AtomicBoolean();
            calls =
                    (ignored, method, arguments, call) -> {
                        if (commitLost.get() && method.equals("read") && key.equals(arguments[0])) {
                            return CompletableFuture.failedFuture(
                                    new ZLinkFrameworkException(
                                            ZLinkFrameworkErrorKind.UNAVAILABLE, "lost read"));
                        }
                        CompletionStage<?> answer = call.get();
                        if (!method.equals("commit")
                                || !((ZLinkObjectReservation) arguments[0])
                                        .authorityKey()
                                        .equals(key)) return answer;
                        return answer.thenCompose(
                                result -> {
                                    commitLost.set(true);
                                    return CompletableFuture.failedFuture(
                                            new IllegalStateException("lost reply"));
                                });
                    };
        }

        /** A peer can fence out the old authority before its handler has left this host. */
        void reserveHigherRoom(ZLinkAuthoritySnapshot old) throws Exception {
            var owner = locations.currentOwnerToken();
            String key = key(ROOM);
            assertTrue(get(provider.cleanupDiscarded(key, old, owner, () -> false)));
        }

        CompletionStage<?> roomTarget(long deadline) {
            var target = node();
            var status = target.status();
            var payload =
                    new ZLinkServiceM6AWireCodec.ApplicationPayload(
                            "zlink.user-spot-create",
                            "application/json",
                            "{}".getBytes(java.nio.charset.StandardCharsets.UTF_8));
            var intent =
                    new ZLinkInternalMeshNode.UserSpotCreateIntent(
                            ROOM,
                            "room",
                            status.routingId(),
                            status.lifecycleGeneration(),
                            payload,
                            deadline);
            return target.requestUserSpotCreate(status.routingId(), intent, DEADLINE, null);
        }

        /** Holds the answer to the next reservation, which the Store has applied. */
        HeldAnswer holdReservation() {
            var held = new HeldAnswer();
            heldAnswer = held;
            calls =
                    (ignored, method, arguments, call) -> {
                        CompletionStage<?> answer = call.get();
                        if (!method.equals("reserve")) return answer;
                        return answer.thenApply(
                                        result -> {
                                            if (result instanceof ZLinkObjectReserved accepted)
                                                pendingReservation = accepted.reservation();
                                            return (Object) result;
                                        })
                                .thenCompose(
                                        result ->
                                                held.started().complete(null)
                                                        ? held.release()
                                                                .<Object>thenApply(done -> result)
                                                        : CompletableFuture.completedFuture(
                                                                result));
                    };
            return held;
        }

        /** Holds the answer to the commit of Ready, which the Store has applied. */
        HeldAnswer holdReadyAnswer(String id) {
            var held = new HeldAnswer();
            heldAnswer = held;
            String key = key(id);
            calls =
                    (ignored, method, arguments, call) -> {
                        CompletionStage<?> answer = call.get();
                        if (!method.equals("commit")
                                || !((ZLinkObjectReservation) arguments[0])
                                        .authorityKey()
                                        .equals(key)) return answer;
                        return answer.<Object>thenCompose(
                                result ->
                                        held.started().complete(null)
                                                ? held.release().<Object>thenApply(done -> result)
                                                : CompletableFuture.completedFuture(result));
                    };
            return held;
        }

        /** Fails a renewal and starts its recovery before a read of an authority of this host. */
        AtomicInteger outageBeforeReadsOfOwnObjects() {
            var outages = new AtomicInteger();
            var running = new java.util.concurrent.atomic.AtomicBoolean();
            calls =
                    (ignored, method, arguments, call) -> {
                        if (!method.equals("read")
                                || !(provider.read((String) arguments[0], () -> false)
                                                .toCompletableFuture()
                                                .join()
                                        instanceof ZLinkAuthoritySnapshot stored)
                                || !stored.ownerId().equals(locations.ownerId())
                                || !running.compareAndSet(false, true)) return call.get();
                        // Recovery can wait for the turn that issued this read, so the read waits
                        // only until recovery has started.
                        return CompletableFuture.runAsync(
                                        () -> {
                                            try {
                                                failRenewal();
                                                outages.incrementAndGet();
                                                renewAfterFailure()
                                                        .whenComplete(
                                                                (done, lost) -> {
                                                                    if (lost != null) {
                                                                        outageFailure.compareAndSet(
                                                                                null, lost);
                                                                    }
                                                                    running.set(false);
                                                                });
                                            } catch (Throwable failure) {
                                                outageFailure.compareAndSet(null, failure);
                                                running.set(false);
                                                if (failure instanceof RuntimeException runtime) {
                                                    throw runtime;
                                                }
                                                if (failure instanceof Error error) {
                                                    throw error;
                                                }
                                                throw new CompletionException(failure);
                                            }
                                        })
                                .thenCompose(done -> call.get());
                    };
            return outages;
        }

        String endpoint() {
            return host.listenerStatus(ZLinkListenerKind.ROUTE_MESH, OUTAGE_MESH).endpoint();
        }

        systems.zlink.framework.spots.SpotRef createRoom() throws Exception {
            return get(host.spotManager().getOrCreate(ROOM, "room").submit()).spot();
        }

        void createActor(String id) throws Exception {
            get(host.actorManager().create(id, "player").submit());
        }

        void create(String... ids) throws Exception {
            for (String id : ids) {
                if (id.equals(ROOM)) createRoom();
                else if (!id.equals(INSTANCE)) createActor(id);
                if (id.equals(MEMBER)) move(MEMBER, ROOM);
                probe(id);
            }
        }

        void move(String actorId, String spotId) throws Exception {
            var completion = new CompletableFuture<ZLinkActorJoinCompletion>();
            state.joins.put(actorId, completion);
            assertEquals(
                    "scheduled",
                    get(
                            host.actorClient()
                                    .requestToActor(actorId, new RetainedMove(spotId))
                                    .timeout(WAIT)
                                    .submit(String.class)));
            assertInstanceOf(ZLinkActorJoinCompletion.Accepted.class, get(completion));
        }

        Reply probe(String id) throws Exception {
            Reply reply;
            try {
                reply = Reply.parse(request(id));
            } catch (ExecutionException lost) {
                lost.addSuppressed(new IllegalStateException(describe(id)));
                throw lost;
            }
            return reply;
        }

        private String request(String id) throws Exception {
            if (!id.equals(ROOM) && !id.equals(INSTANCE))
                return get(
                        host.actorClient()
                                .requestToActor(id, new RetainedProbe())
                                .timeout(WAIT)
                                .submit(String.class));
            var call = host.route().requestToSpot(id, new RetainedProbe());
            if (id.equals(INSTANCE)) call = call.instanceSpot("instance");
            return get(call.inMesh(OUTAGE_MESH).timeout(WAIT).submit(String.class));
        }

        void expectKept(String... ids) throws Exception {
            var expected = new java.util.LinkedHashMap<String, Reply>();
            for (String id : ids) expected.put(id, probe(id).next());
            failRenewal();
            recover();
            var actual = new java.util.LinkedHashMap<String, Object>();
            for (String id : ids) {
                try {
                    actual.put(id, probe(id));
                } catch (ExecutionException lost) {
                    actual.put(id, String.valueOf(lost.getCause()));
                }
            }
            assertEquals(expected, actual);
        }

        void failRenewal() throws Exception {
            now.addAndGet(ZLinkTimerAdmissionTestRuntime.RENEW_INTERVAL.toNanos());
            store.renew =
                    CompletableFuture.failedFuture(new IllegalStateException("Store unavailable"));
            assertFalse(get(locations.renewOwnerLeaseOnce()));
            assertNotNull(locations.lastError());
            assertTrue(locations.isOwnerAdmissionOpen(), "one failed renewal closes nothing");
        }

        CompletionStage<Boolean> renewAfterFailure() {
            var token = locations.descriptorPublicationOwnerToken();
            store.renew = null;
            now.incrementAndGet();
            var renewal = locations.renewOwnerLeaseOnce();
            assertEquals(token, locations.descriptorPublicationOwnerToken());
            return renewal;
        }

        void recover() throws Exception {
            assertTrue(get(renewAfterFailure()), () -> locations.lastError());
            awaitOutageEnd();
        }

        /** A renewal that a Store read started can still be running. */
        void awaitOutageEnd() throws Exception {
            awaitCondition(
                    () -> "the last renewal failed: " + locations.lastError(),
                    () -> outageFailure.get() != null || locations.lastError() == null);
            rethrowOutageFailure();
        }

        private void rethrowOutageFailure() throws Exception {
            Throwable failure = outageFailure.get();
            if (failure == null) {
                return;
            }
            if (failure instanceof Exception exception) {
                throw exception;
            }
            if (failure instanceof Error error) {
                throw error;
            }
            throw new AssertionError(failure);
        }

        /** The Store refuses the lease, so the same renewal claims the next token. */
        void replaceLease() throws Exception {
            var ended = locations.descriptorPublicationOwnerToken();
            endLease();
            assertTrue(get(locations.renewOwnerLeaseOnce()), () -> locations.lastError());
            assertNotEquals(ended, locations.currentOwnerToken());
        }

        /** The Store no longer holds the lease; this host learns it at its next renewal. */
        void endLease() throws Exception {
            get(provider.releaseOwnerLease(locations.descriptorPublicationOwnerToken()));
            store.renew = null;
            now.incrementAndGet();
        }

        void assertRecordRemoved(String id) throws Exception {
            assertInstanceOf(
                    ZLinkAuthorityMissing.class,
                    get(provider.read(key(id), () -> false)),
                    () -> describe(id));
        }

        /** What this host holds for an object, for the text of a failed assertion. */
        String describe(String id) {
            boolean spot = id.equals(ROOM) || id.equals(INSTANCE);
            String key = key(id);
            var resolvers = ZLinkFrameworkRuntimeTestAccess.storeLocationResolvers(host);
            return id
                    + " execution="
                    + observed(
                            () ->
                                    CompletableFuture.completedFuture(
                                            spot
                                                    ? "local " + isLocal(id)
                                                    : ZLinkActorRuntimeTestAccess.describe(
                                                            ZLinkFrameworkRuntimeTestAccess.actors(
                                                                    host),
                                                            id)))
                    + "; host open="
                    + locations.isOwnerAdmissionOpen()
                    + ", last error="
                    + locations.lastError()
                    + "; authority="
                    + observed(() -> provider.read(key, () -> false).thenApply(this::authority))
                    + "; route="
                    + observed(() -> spot ? resolvers.resolveSpot(id) : resolvers.resolveActor(id));
        }

        private String authority(ZLinkAuthorityReadResult read) {
            if (!(read instanceof ZLinkAuthoritySnapshot found)) return String.valueOf(read);
            return "node "
                    + found.allocation().descriptor().rid()
                    + ", allocation "
                    + found.allocation().state()
                    + ", lease generation "
                    + found.ownerLeaseGeneration()
                    + ", relocation "
                    + (found.relocation() == null ? null : found.relocation().phase())
                    + ", open aggregate generation "
                    + found.aggregateGeneration();
        }

        private static String observed(
                java.util.function.Supplier<? extends CompletionStage<?>> read) {
            try {
                return String.valueOf(read.get().toCompletableFuture().get(5, TimeUnit.SECONDS));
            } catch (Exception failure) {
                return String.valueOf(failure);
            }
        }

        boolean isLocal(String id) {
            if (id.equals(ROOM) || id.equals(INSTANCE))
                return ZLinkSpotRuntimeTestAccess.hasLocalSpot(
                        ZLinkFrameworkRuntimeTestAccess.spots(host), id);
            return ZLinkFrameworkRuntimeTestAccess.actors(host)
                    .localActorAsync(id)
                    .toCompletableFuture()
                    .join()
                    .isPresent();
        }

        ZLinkFrameworkRelocationOutcome relocate(RetainedHost target) throws Exception {
            return relocate(target, DEADLINE);
        }

        ZLinkFrameworkRelocationOutcome relocate(RetainedHost target, Duration deadline)
                throws Exception {
            return startRelocation(target, deadline).get(60, TimeUnit.SECONDS).outcome();
        }

        CompletableFuture<ZLinkFrameworkRelocationResult> startRelocation(
                RetainedHost target, Duration deadline) throws Exception {
            for (var pair : java.util.List.of(this, target)) pair.awaitPeer();
            return host.relocate(
                            new ZLinkFrameworkRelocationOptions(
                                    ZLinkFrameworkRelocationMode.PLANNED_MAINTENANCE,
                                    null,
                                    deadline))
                    .toCompletableFuture();
        }

        private ZLinkInternalMeshNode node() {
            var spots = ZLinkFrameworkRuntimeTestAccess.spots(host);
            return ZLinkSpotRuntimeTestAccess.routeMeshNodesByName(spots).get(OUTAGE_MESH);
        }

        private void awaitPeer() throws Exception {
            var node = node();
            awaitCondition(
                    "the peer was not admitted",
                    () ->
                            node.peers().stream()
                                    .anyMatch(peer -> peer.state() == MeshPeerState.ADMITTED));
        }

        /**
         * Relocation finishes its last authority write after the caller has its result. An aborted
         * aggregate leaves Prepared on its members, which no longer counts as a relocation (§8.2).
         */
        void awaitSteady(String... ids) throws Exception {
            RoutingId rid = node().status().routingId();
            for (String id : ids) {
                String key = key(id);
                awaitCondition(
                        () ->
                                id
                                        + " did not become steady on "
                                        + rid
                                        + ": "
                                        + observed(
                                                () ->
                                                        provider.read(key, () -> false)
                                                                .thenApply(this::authority)),
                        () ->
                                outageFailure.get() != null
                                        || provider.read(key, () -> false)
                                                                .toCompletableFuture()
                                                                .join()
                                                        instanceof ZLinkAuthoritySnapshot snapshot
                                                && (snapshot.steadyReady()
                                                        || id.equals(MEMBER)
                                                                && snapshot.relocation() != null
                                                                && snapshot.relocation().prepared())
                                                && snapshot.aggregateGeneration() == 0
                                                && snapshot.allocation()
                                                        .descriptor()
                                                        .rid()
                                                        .equals(rid)
                                                && (!id.equals(ROOM)
                                                        || sameRoomVersion(key, snapshot)));
                rethrowOutageFailure();
            }
        }

        // Confirm the room version after projecting aggregate membership (§8.2).
        private boolean sameRoomVersion(String key, ZLinkAuthoritySnapshot observed) {
            var next = provider.read(key, () -> false).toCompletableFuture().join();
            return next instanceof ZLinkAuthoritySnapshot current
                    && current.storeVersion().equals(observed.storeVersion());
        }

        private static void awaitCondition(
                String failure, java.util.function.BooleanSupplier condition) throws Exception {
            awaitCondition(() -> failure, condition);
        }

        private static void awaitCondition(
                java.util.function.Supplier<String> failure,
                java.util.function.BooleanSupplier condition)
                throws Exception {
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (!condition.getAsBoolean()) {
                assertTrue(System.nanoTime() < until, failure);
                Thread.sleep(5);
            }
        }

        @Override
        public void close() throws Exception {
            calls = PASS;
            if (state.closing != null) state.closing.complete(null);
            // A failed test must not leave the shutdown waiting for its creation.
            if (heldAnswer != null) heldAnswer.release().complete(null);
            try {
                if (store.renew != null) {
                    store.renew = null;
                    get(locations.renewOwnerLeaseOnce());
                }
            } finally {
                host.close();
            }
        }
    }

    public static final class RetainedState {
        private static final AtomicInteger OBJECTS = new AtomicInteger();
        final java.util.Map<String, CompletableFuture<ZLinkActorJoinCompletion>> joins =
                new ConcurrentHashMap<>();
        final CompletableFuture<Void> closingStarted = new CompletableFuture<>();
        volatile CompletableFuture<Void> closing;
        volatile boolean refuseRestore;
        final java.util.concurrent.atomic.AtomicReference<HeldAnswer> initializing =
                new java.util.concurrent.atomic.AtomicReference<>();
        final java.util.concurrent.atomic.AtomicReference<HeldAnswer> deciding =
                new java.util.concurrent.atomic.AtomicReference<>();
        final java.util.concurrent.atomic.AtomicReference<HeldAnswer> handling =
                new java.util.concurrent.atomic.AtomicReference<>();
        final java.util.concurrent.atomic.AtomicReference<HeldAnswer> timerHandling =
                new java.util.concurrent.atomic.AtomicReference<>();
        volatile boolean enableRoomTimer;
        final AtomicInteger instanceStarts = new AtomicInteger();
        final AtomicInteger instanceCalls = new AtomicInteger();
        volatile boolean enableInstanceTimer;
        final java.util.concurrent.atomic.AtomicReference<HeldAnswer> joining =
                new java.util.concurrent.atomic.AtomicReference<>();
        final AtomicInteger roomFactories = new AtomicInteger();
        final AtomicInteger actorFactories = new AtomicInteger();
        volatile java.util.function.Supplier<CompletionStage<Void>> inProbe;
        final AtomicInteger failedDisposals = new AtomicInteger();
        volatile boolean failDisposal;
        volatile RuntimeException disposalFailure;

        private static CompletionStage<Void> step(
                java.util.concurrent.atomic.AtomicReference<HeldAnswer> step) {
            var held = step.getAndSet(null);
            if (held == null) return CompletableFuture.completedFuture(null);
            held.started().complete(null);
            return held.release();
        }

        CompletionStage<Void> initialize() {
            return step(initializing);
        }

        CompletionStage<Void> decide() {
            return step(deciding);
        }

        CompletionStage<String> handle(Counted object) {
            var run = inProbe;
            inProbe = null;
            return (run == null ? step(handling) : run.get())
                    .thenCompose(ignored -> object.reply());
        }

        void dispose() {
            if (disposalFailure != null) throw disposalFailure;
            if (!failDisposal) return;
            failedDisposals.incrementAndGet();
            throw new IllegalStateException("the application failed to close");
        }

        CompletionStage<Void> restore(Counted object, byte[] saved) {
            if (refuseRestore)
                return CompletableFuture.failedFuture(new IllegalStateException("target refused"));
            object.handled.set(java.nio.ByteBuffer.wrap(saved).getInt());
            return CompletableFuture.completedFuture(null);
        }
    }

    abstract static class Counted {
        final int object = RetainedState.OBJECTS.incrementAndGet();
        final AtomicInteger handled = new AtomicInteger();

        CompletionStage<String> reply() {
            return CompletableFuture.completedFuture(object + ":" + handled.incrementAndGet());
        }

        CompletionStage<byte[]> capture() {
            return CompletableFuture.completedFuture(
                    java.nio.ByteBuffer.allocate(4).putInt(handled.get()).array());
        }
    }

    public record RetainedProbe() {}

    public record RetainedMove(String spotId) {}

    public static final class RetainedActor extends Counted implements ZLinkActor {
        private final ZLinkActorContext context;
        private final RetainedState state;

        RetainedActor(ZLinkActorContext context, RetainedState state) {
            this.context = context;
            this.state = state;
        }

        @Override
        public ZLinkActorContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onJoinCompleted(ZLinkActorJoinCompletion completion) {
            var join = state.joins.remove(context.actorId());
            if (join != null) join.complete(completion);
            return CompletableFuture.completedFuture(null);
        }

        CompletionStage<String> move(RetainedMove request) {
            if (request.spotId().equals(RetainedHost.ENTRY)) context.joinEntrySpot().defer();
            else context.joinSpot(request.spotId()).defer();
            return CompletableFuture.completedFuture("scheduled");
        }
    }

    public record RetainedActorFactory(RetainedState state) implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            state.actorFactories.incrementAndGet();
            return state.initialize().thenApply(ignored -> new RetainedActor(context, state));
        }
    }

    public static final class RetainedLobby implements ZLinkEntrySpot<RetainedActor> {
        private final ZLinkEntrySpotContext context;
        private final RetainedState state;

        public RetainedLobby(ZLinkEntrySpotContext context, RetainedState state) {
            this.context = context;
            this.state = state;
        }

        @Override
        public CompletionStage<ZLinkActorCreateResponse> onCreateActor(
                RetainedActor actor, ZLinkMessage createRequest) {
            return state.decide().thenApply(ignored -> ZLinkActorCreateResponse.accept());
        }

        @Override
        public ZLinkEntrySpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addHandler(LobbyMove.class);
            context.handlers().addHandler(LobbyProbe.class);
        }

        @Override
        public CompletionStage<Void> onJoinedActor(RetainedActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(RetainedActor actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class RetainedRoom extends Counted implements ZLinkSpot<RetainedActor> {
        private final ZLinkSpotContext context;
        private final RetainedState state;

        public RetainedRoom(ZLinkSpotContext context, RetainedState state) {
            this.context = context;
            state.roomFactories.incrementAndGet();
            this.state = state;
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addHandler(RoomMove.class);
            context.handlers().addHandler(RoomActorProbe.class);
            context.handlers().addHandler(RoomProbe.class);
        }

        @Override
        public CompletionStage<Void> onInitialize() {
            if (state.enableRoomTimer) {
                return context.addTimer(
                                "room-tick",
                                Duration.ofMillis(10),
                                RetainedRoomTick.class,
                                new ZLinkTimerOptions(
                                        ZLinkTimerOverrunPolicy.SKIP_LATE_TICKS, 1, false))
                        .thenCompose(ignored -> state.initialize());
            }
            return state.initialize();
        }

        @Override
        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            return RetainedState.step(state.joining)
                    .thenApply(ignored -> ZLinkSpotActorJoinResult.accept());
        }

        @Override
        public CompletionStage<Void> onJoinedActor(RetainedActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(RetainedActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onClosing(ZLinkSpotClosingContext closing) {
            state.closingStarted.complete(null);
            return state.closing == null ? CompletableFuture.completedFuture(null) : state.closing;
        }
    }

    public static final class RetainedRoomTick {
        public CompletionStage<Void> handle(RetainedRoom spot, ZLinkTimerTick tick) {
            return RetainedState.step(spot.state.timerHandling);
        }
    }

    public static final class RetainedInstance extends Counted implements ZLinkInstanceSpot {
        private final ZLinkInstanceSpotContext context;
        private final RetainedState state;

        public RetainedInstance(ZLinkInstanceSpotContext context, RetainedState state) {
            this.context = context;
            this.state = state;
        }

        @Override
        public ZLinkInstanceSpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addPacket(RetainedInstanceProbe.class);
        }

        @Override
        public CompletionStage<Void> onInitialize() {
            state.instanceStarts.incrementAndGet();
            if (state.enableInstanceTimer) {
                return context.addTimer(
                                "instance-tick",
                                Duration.ofMillis(10),
                                RetainedInstanceTick.class,
                                new ZLinkTimerOptions(
                                        ZLinkTimerOverrunPolicy.SKIP_LATE_TICKS, 1, false))
                        .thenCompose(ignored -> state.initialize());
            }
            return state.initialize();
        }
    }

    public static final class RetainedInstanceTick {
        public CompletionStage<Void> handle(RetainedInstance spot, ZLinkTimerTick tick) {
            return RetainedState.step(spot.state.timerHandling);
        }
    }

    public record RetainedActorState(RetainedState state)
            implements ZLinkActorRelocationAdapter<RetainedActor> {
        @Override
        public CompletionStage<byte[]> capture(
                RetainedActor actor, ZLinkRelocationCancellation cancellation) {
            return actor.capture();
        }

        @Override
        public CompletionStage<Void> restore(
                RetainedActor actor, byte[] saved, ZLinkRelocationCancellation cancellation) {
            return state.restore(actor, saved);
        }
    }

    public record RetainedRoomState(RetainedState state)
            implements ZLinkSpotRelocationAdapter<RetainedRoom> {
        @Override
        public CompletionStage<byte[]> capture(
                RetainedRoom spot, ZLinkRelocationCancellation cancellation) {
            return spot.capture();
        }

        @Override
        public CompletionStage<Void> restore(
                RetainedRoom spot, byte[] saved, ZLinkRelocationCancellation cancellation) {
            return state.restore(spot, saved);
        }
    }

    public record RetainedInstanceState(RetainedState state)
            implements ZLinkSpotRelocationAdapter<RetainedInstance> {
        @Override
        public CompletionStage<byte[]> capture(
                RetainedInstance spot, ZLinkRelocationCancellation cancellation) {
            return spot.capture();
        }

        @Override
        public CompletionStage<Void> restore(
                RetainedInstance spot, byte[] saved, ZLinkRelocationCancellation cancellation) {
            return state.restore(spot, saved);
        }
    }

    public static final class LobbyMove
            implements ZLinkEntrySpotActorRequestHandler<
                    RetainedLobby, RetainedActor, RetainedMove, String> {
        @Override
        public CompletionStage<String> handle(
                RetainedLobby spot,
                RetainedActor actor,
                ZLinkMessageContext context,
                RetainedMove request) {
            return actor.move(request);
        }
    }

    public record LobbyProbe(RetainedState state)
            implements ZLinkEntrySpotActorRequestHandler<
                            RetainedLobby, RetainedActor, RetainedProbe, String>,
                    AutoCloseable {
        @Override
        public CompletionStage<String> handle(
                RetainedLobby spot,
                RetainedActor actor,
                ZLinkMessageContext context,
                RetainedProbe request) {
            return state.handle(actor);
        }

        @Override
        public void close() {
            state.dispose();
        }
    }

    public static final class RoomMove
            implements ZLinkSpotActorRequestHandler<
                    RetainedRoom, RetainedActor, RetainedMove, String> {
        @Override
        public CompletionStage<String> handle(
                RetainedRoom spot,
                RetainedActor actor,
                ZLinkMessageContext context,
                RetainedMove request) {
            return actor.move(request);
        }
    }

    public record RoomActorProbe(RetainedState state)
            implements ZLinkSpotActorRequestHandler<
                    RetainedRoom, RetainedActor, RetainedProbe, String> {
        @Override
        public CompletionStage<String> handle(
                RetainedRoom spot,
                RetainedActor actor,
                ZLinkMessageContext context,
                RetainedProbe request) {
            return state.handle(actor);
        }
    }

    public record RoomProbe(RetainedState state)
            implements ZLinkSpotRequestHandler<RetainedRoom, RetainedProbe, String>, AutoCloseable {
        @Override
        public CompletionStage<String> handle(RetainedRoom spot, RetainedProbe request) {
            return state.handle(spot);
        }

        @Override
        public void close() {
            state.dispose();
        }
    }

    public record RetainedInstanceProbe(RetainedState state)
            implements ZLinkSpotRequestHandler<RetainedInstance, RetainedProbe, String>,
                    AutoCloseable {
        @Override
        public CompletionStage<String> handle(RetainedInstance spot, RetainedProbe request) {
            state.instanceCalls.incrementAndGet();
            return state.handle(spot);
        }

        @Override
        public void close() {
            state.dispose();
        }
    }

    private static ZLinkFrameworkRuntime startClient(OutageHost target) throws Exception {
        var options = outageOptions(target.backing);
        var mesh = options.addRouteMesh(OUTAGE_MESH).listen("tcp://127.0.0.1:0");
        mesh.peerConnections()
                .connect(
                        target.host
                                .listenerStatus(ZLinkListenerKind.ROUTE_MESH, OUTAGE_MESH)
                                .endpoint());
        mesh.objects().client();
        return ZLinkFrameworkRuntimeTestAccess.start(options);
    }

    private static void awaitTargetPeer(ZLinkFrameworkRuntime client) throws Exception {
        get(ZLinkFrameworkRuntimeTestAccess.startupCompletion(client));
        assertTrue(client.isReady());
        var spots = ZLinkFrameworkRuntimeTestAccess.spots(client);
        var node = ZLinkSpotRuntimeTestAccess.routeMeshNodesByName(spots).get(OUTAGE_MESH);
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (node.peers().stream().noneMatch(peer -> peer.state() == MeshPeerState.ADMITTED)) {
            assertTrue(System.nanoTime() < until, "the target peer did not become admitted");
            Thread.sleep(10);
        }
    }

    private static CompletionStage<String> requestInstance(ZLinkFrameworkRuntime host, String id) {
        return host.route()
                .requestToSpot(id, new InstanceProbe())
                .instanceSpot("room")
                .inMesh(OUTAGE_MESH)
                .timeout(Duration.ofSeconds(5))
                .submit(String.class);
    }

    private static <T> T get(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(20, TimeUnit.SECONDS);
    }

    private static DefaultZLinkFrameworkOptions outageOptions(
            ZLinkInMemoryLocationRepository backing) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(backing);
        options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
        return options;
    }

    private static final class OutageHost implements AutoCloseable {
        final ZLinkInMemoryLocationRepository backing = new ZLinkInMemoryLocationRepository();
        final AtomicLong now = new AtomicLong(1);
        final ZLinkLocationRepository provider =
                new ZLinkProviderLocationRepository(backing, now::get, RELEASE_WAIT);
        final LeaseStore store = new LeaseStore(provider);
        final ZLinkLocationFirstHeartbeatTest.RecordingScheduler timerScheduler =
                new ZLinkLocationFirstHeartbeatTest.RecordingScheduler();
        final OutageObservers observers = new OutageObservers();
        final ZLinkLocationRuntime locations;
        final ZLinkFrameworkRuntime host;
        final OutageEntry entry;

        OutageHost(boolean withEntrySpot) throws Exception {
            var options = outageOptions(backing);
            var objects =
                    options.addRouteMesh(OUTAGE_MESH)
                            .listen("tcp://127.0.0.1:0")
                            .objects()
                            .server();
            if (withEntrySpot) objects.addEntrySpot(OutageEntry.class);
            objects.addActorFactory(
                    "player",
                    OutageActor.class,
                    OutageActorFactory.class,
                    factory -> factory.disableRelocation());
            objects.addInstanceSpotFactory(
                    "room", OutageInstance.class, factory -> factory.disableRelocation());
            var heartbeat = new ZLinkLocationFirstHeartbeatTest.RecordingScheduler();
            var repository =
                    (ZLinkLocationRepository)
                            Proxy.newProxyInstance(
                                    ZLinkLocationRepository.class.getClassLoader(),
                                    new Class<?>[] {ZLinkLocationRepository.class},
                                    (proxy, method, arguments) -> {
                                        try {
                                            return method.invoke(
                                                    method.getName().equals("renewOwnerLease")
                                                            ? store
                                                            : provider,
                                                    arguments);
                                        } catch (InvocationTargetException failure) {
                                            throw failure.getCause();
                                        }
                                    });
            var registered = ZLinkRegisteredLocationStores.fromUnified(repository);
            locations =
                    new ZLinkLocationRuntime(
                            registered,
                            "lease-outage-owner",
                            TTL,
                            Duration.ofSeconds(5),
                            Duration.ofSeconds(3),
                            now::get,
                            heartbeat,
                            new ZLinkStateLane(Runnable::run));
            host =
                    ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                            options,
                            new ZLinkJavaBackendAdapterFactory(),
                            ZLinkHandlerActivator.services().add(OutageObservers.class, observers),
                            null,
                            new ZLinkFrameworkRuntimeTestAccess.Construction()
                                    .locationRuntime(locations)
                                    .locationStores(registered)
                                    .spotTimerExecutor(timerScheduler)
                                    .spotHandlerExecutor(Runnable::run)
                                    .spotTimerStateLaneFactory(
                                            () -> new ZLinkStateLane(Runnable::run)));
            try {
                get(ZLinkFrameworkRuntimeTestAccess.startupCompletion(host));
                assertTrue(host.isReady());
                entry = withEntrySpot ? get(observers.entryReady) : null;
            } catch (Exception | Error failure) {
                close();
                throw failure;
            }
        }

        void closeLeaseAdmission() throws Exception {
            startOutage();
            expireAdmission();
        }

        void startOutage() throws Exception {
            store.renew =
                    CompletableFuture.failedFuture(new IllegalStateException("Store unavailable"));
            assertFalse(get(locations.renewOwnerLeaseOnce()));
            assertTrue(locations.isOwnerAdmissionOpen(), "one failed renewal closes nothing");
        }

        void expireAdmission() {
            ZLinkTimerAdmissionTestRuntime.stall(locations, now);
            assertFalse(locations.isOwnerAdmissionOpen());
            assertTrue(locations.holdsOwnerLease(), "closing ends no lease");
        }

        public void close() throws Exception {
            try {
                if (store.renew != null) {
                    store.renew = null;
                    assertTrue(
                            get(locations.renewOwnerLeaseOnce()), "restore the lease for shutdown");
                }
            } finally {
                try {
                    host.close();
                } finally {
                    timerScheduler.shutdownNow();
                }
            }
        }
    }

    public record OutageActor(ZLinkActorContext context) implements ZLinkActor {}

    public static final class OutageActorFactory implements ZLinkActorFactory {
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new OutageActor(context));
        }
    }

    public static final class OutageObservers {
        final CompletableFuture<OutageEntry> entryReady = new CompletableFuture<>();
        final AtomicInteger instanceCalls = new AtomicInteger();
        final CompletableFuture<Void> instanceInitializing = new CompletableFuture<>();
        volatile CompletableFuture<Void> instanceInitialization =
                CompletableFuture.completedFuture(null);
    }

    public static final class OutageEntry implements ZLinkEntrySpot<OutageActor> {
        private final ZLinkEntrySpotContext context;
        final AtomicInteger ticks = new AtomicInteger();

        public OutageEntry(ZLinkEntrySpotContext context, OutageObservers observers) {
            this.context = context;
            observers.entryReady.complete(this);
        }

        public ZLinkEntrySpotContext context() {
            return context;
        }

        public CompletionStage<Void> onJoinedActor(OutageActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        public CompletionStage<Void> onLeaveActor(OutageActor actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class EntryTick {
        public void handle(OutageEntry spot, ZLinkTimerTick tick) {
            spot.ticks.incrementAndGet();
        }
    }

    public record InstanceProbe() {}

    public record OutageInstance(ZLinkInstanceSpotContext context, OutageObservers observers)
            implements ZLinkInstanceSpot {
        public void configure() {
            context.handlers().addPacket(InstanceHandler.class);
        }

        public CompletionStage<Void> onInitialize() {
            observers.instanceInitializing.complete(null);
            return observers.instanceInitialization;
        }
    }

    public static final class InstanceHandler
            implements ZLinkSpotRequestHandler<OutageInstance, InstanceProbe, String> {
        private final AtomicInteger calls;

        public InstanceHandler(OutageObservers observers) {
            this.calls = observers.instanceCalls;
        }

        public CompletionStage<String> handle(OutageInstance spot, InstanceProbe probe) {
            calls.incrementAndGet();
            return CompletableFuture.completedFuture("reply");
        }
    }

    static final class MutableClock extends Clock {
        volatile Instant now = Instant.EPOCH;

        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        public Clock withZone(ZoneId zone) {
            return this;
        }

        public Instant instant() {
            return now;
        }
    }

    static final class LeaseStore extends ZLinkLocationStoreTestAdapter {
        final ZLinkLocationRepository backing;
        CompletionStage<ZLinkOwnerLeaseRenewResult> renew;
        CompletionStage<ZLinkOwnerLeaseReadResult> exact;
        CompletionStage<ZLinkOwnerLeaseClaimResult> claim;
        Runnable onClaim;
        int claims;
        int reads;

        LeaseStore(ZLinkLocationRepository backing) {
            this.backing = backing;
        }

        public CompletionStage<ZLinkOwnerLeaseClaimResult> claimOwnerLease(
                String id, Duration ttl) {
            claims++;
            if (onClaim != null) onClaim.run();
            return claim == null ? backing.claimOwnerLease(id, ttl) : claim;
        }

        public CompletionStage<ZLinkOwnerLeaseRenewResult> renewOwnerLease(
                ZLinkLocationOwnerToken token, Duration ttl) {
            return renew == null ? backing.renewOwnerLease(token, ttl) : renew;
        }

        public CompletionStage<ZLinkOwnerLeaseRenewResult> renewOwnerLease(
                ZLinkLocationOwnerToken token,
                Duration ttl,
                java.util.function.Function<
                                java.util.Set<String>, CompletionStage<java.util.Set<String>>>
                        discard) {
            return renew == null ? backing.renewOwnerLease(token, ttl, discard) : renew;
        }

        public CompletionStage<ZLinkOwnerLeaseReadResult> readOwnerLease(String id) {
            reads++;
            return exact == null ? backing.readOwnerLease(id) : exact;
        }

        public CompletionStage<Long> removeAllByOwner(ZLinkLocationOwnerToken token) {
            return backing.removeAllByOwner(token);
        }

        public CompletionStage<ZLinkOwnerLeaseReleaseResult> releaseOwnerLease(
                ZLinkLocationOwnerToken token) {
            return backing.releaseOwnerLease(token);
        }
    }

    static final class Fixture implements AutoCloseable {
        final MutableClock clock = new MutableClock();
        final AtomicLong now = new AtomicLong();
        final LeaseStore store;
        final ZLinkLocationRuntime runtime;
        final AtomicInteger disposed = new AtomicInteger();
        final AtomicInteger asked = new AtomicInteger();
        final ZLinkLocationRuntime.Execution execution;
        final ZLinkLocationOwnerToken original;

        Fixture(boolean provider) {
            store =
                    new LeaseStore(
                            provider
                                    ? new ZLinkProviderLocationRepository(
                                            systems.zlink.framework.locations
                                                    .ZLinkInMemoryLocationStoreTestAccess.create(
                                                    clock))
                                    : new ZLinkInMemoryLocationRepository(clock));
            runtime =
                    new ZLinkLocationRuntime(
                            ZLinkRegisteredLocationStores.fromUnified(store),
                            "owner",
                            TTL,
                            ZLinkTimerAdmissionTestRuntime.RENEW_INTERVAL,
                            ZLinkTimerAdmissionTestRuntime.RENEW_TIMEOUT,
                            now::get,
                            new ZLinkLocationFirstHeartbeatTest.RecordingScheduler(),
                            new ZLinkStateLane(Runnable::run));
            await(runtime.start(RoutingId.from("node")));
            original = runtime.currentOwnerToken();
            execution = track(disposed::incrementAndGet);
        }

        ZLinkLocationRuntime.Execution track(Runnable cleanup) {
            var tracked =
                    ZLinkLocationStoreOutageTest.objectExecution(
                            runtime,
                            () -> {
                                asked.incrementAndGet();
                                return true;
                            },
                            cleanup);
            await(tracked.ready());
            return tracked;
        }

        /** Moves the clock of this host and that of the Store. */
        void at(long nanos) {
            now.set(nanos);
            clock.now = Instant.EPOCH.plusNanos(nanos);
        }

        void outage() {
            store.renew =
                    CompletableFuture.failedFuture(new IllegalStateException("Store unavailable"));
            assertFalse(await(runtime.renewOwnerLeaseOnce()));
        }

        void recover() {
            store.renew = null;
            assertTrue(await(runtime.renewOwnerLeaseOnce()), runtime::lastError);
        }

        /** The Store refuses the lease, so the same renewal claims the next one (rule 1). */
        void loseLease() {
            await(store.backing.releaseOwnerLease(runtime.descriptorPublicationOwnerToken()));
            recover();
        }

        /** The host stays without news of the Store and of its peers until rule 3 discards. */
        void isolate() {
            now.addAndGet(TTL.plusSeconds(30).toNanos());
            ZLinkTimerAdmissionTestRuntime.latch(runtime);
            now.addAndGet(Duration.ofSeconds(15).toNanos());
            ZLinkTimerAdmissionTestRuntime.latch(runtime);
        }

        public void close() {
            runtime.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aLostLeaseEndsOnlyTheObjectsCreatedUnderIt(boolean provider) {
        try (var f = new Fixture(provider)) {
            f.loseLease();
            assertNotEquals(f.original, f.runtime.currentOwnerToken());
            assertEquals(1, f.disposed.get());
            assertStale(() -> f.execution.check(true));

            var disposed = new AtomicInteger();
            var second = f.track(disposed::incrementAndGet);
            second.check(true);
            f.outage();
            f.recover();
            second.check(true);
            assertEquals(0, disposed.get());
            assertStale(() -> f.execution.check(true));

            f.loseLease();
            assertEquals(1, disposed.get());
            assertEquals(1, f.disposed.get());
            assertStale(() -> second.check(true));
            assertStale(() -> f.execution.check(true));
        }
    }

    private static <T> T await(CompletionStage<T> stage) {
        return stage.toCompletableFuture().join();
    }

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void aStallHoldsAcceptedWorkUntilRenewal(boolean provider, boolean actor) throws Exception {
        try (var f = new Fixture(provider)) {
            var scheduled = new LinkedBlockingQueue<Runnable>();
            var queue =
                    new ZLinkSerialExecutionQueue(
                            scheduled::add,
                            actor
                                    ? ZLinkExecutionLanePolicy.actorDelivery()
                                    : ZLinkExecutionLanePolicy.spot());
            ZLinkSpotCloseCallAccess.executionPolicy(queue, f.execution);
            var timer = ZLinkSerialExecutionQueue.spotTimer(scheduled::add, queue);
            f.execution.onResume(
                    () -> {
                        queue.resumePending();
                        timer.resumePending();
                    });
            var timerCalls = new AtomicInteger();
            var queuedTick =
                    timer.enqueue(
                                    () -> {
                                        timerCalls.incrementAndGet();
                                        return CompletableFuture.completedFuture(null);
                                    },
                                    null)
                            .toCompletableFuture();
            var calls = new AtomicInteger();
            var accepted =
                    queue.enqueue(
                                    () -> {
                                        calls.incrementAndGet();
                                        return CompletableFuture.completedFuture(null);
                                    },
                                    null)
                            .toCompletableFuture();
            // §5.1: leave the heartbeat and the deadline timer idle until a turn checks the clock.
            f.now.addAndGet(ZLinkTimerAdmissionTestRuntime.STALL.toNanos());
            while (!scheduled.isEmpty()) scheduled.remove().run();
            assertTrue(f.execution.paused(), "a stall closes execution until a renewal");
            assertFalse(accepted.isDone(), "accepted work waits while the host is closed");
            assertEquals(0, calls.get());
            assertFalse(queuedTick.isDone());
            assertEquals(0, timerCalls.get());
            var rejected =
                    assertThrows(
                            ZLinkFrameworkException.class, f.runtime::ensureOwnerAdmissionOpen);
            assertEquals(ZLinkFrameworkErrorKind.SHUTTING_DOWN, rejected.kind());
            assertTrue(await(f.runtime.renewOwnerLeaseOnce()));
            assertFalse(f.execution.paused(), "renewal reopens the execution gate");
            var completed = CompletableFuture.allOf(accepted, queuedTick);
            while (!completed.isDone()) {
                var task = scheduled.poll(2, TimeUnit.SECONDS);
                if (task == null) assertTrue(completed.isDone(), "renewal wakes accepted work");
                else task.run();
            }
            completed.get(2, TimeUnit.SECONDS);
            await(accepted);
            assertEquals(1, calls.get());
            assertTrue(queuedTick.isDone());
            await(queuedTick);
            assertEquals(1, timerCalls.get());
            timer.close();
            queue.close();
        }
    }

    /** §5.1 rule 1: the objects end before the claim, which follows in the same renewal. */
    @RepeatedTest(100)
    void aRefusedLeaseIsClaimedAgainInTheSameRenewal() {
        for (boolean provider : new boolean[] {false, true}) {
            try (var f = new Fixture(provider)) {
                f.outage();
                assertEquals(0, f.disposed.get());
                f.store.onClaim =
                        () -> {
                            assertEquals(1, f.disposed.get(), "objects end before the claim");
                            assertFalse(f.runtime.isOwnerAdmissionOpen());
                            assertFalse(f.runtime.holdsOwnerLease());
                        };
                f.loseLease();
                assertEquals(2, f.store.claims);
                assertEquals(0, f.store.reads, "the refusal needs no other evidence");
                assertNotEquals(f.original, f.runtime.currentOwnerToken());
            }
        }
    }

    /** Only this process uses the OwnerId, so the lease that a conflict names is its own (§10). */
    @RepeatedTest(100)
    void anExactReadSettlesAConflictingClaim() {
        for (boolean provider : new boolean[] {false, true}) {
            try (var f = new Fixture(provider)) {
                var claimed =
                        new ZLinkLocationOwnerToken("owner", f.original.leaseGeneration() + 1);
                f.store.renew = CompletableFuture.completedFuture(new ZLinkOwnerLeaseRenewStale());
                f.store.claim =
                        CompletableFuture.completedFuture(new ZLinkOwnerLeaseClaimConflict());
                f.store.exact =
                        CompletableFuture.completedFuture(
                                new ZLinkOwnerLeaseFound(
                                        claimed, f.clock.now.plus(TTL), f.clock.now));
                assertTrue(await(f.runtime.renewOwnerLeaseOnce()), f.runtime::lastError);
                assertEquals(claimed, f.runtime.currentOwnerToken());
                assertEquals(1, f.store.reads);
                assertEquals(1, f.disposed.get());
            }
        }
    }

    @RepeatedTest(100)
    void aClaimAndItsConfirmationShareTheRenewTimeout() {
        for (boolean provider : new boolean[] {false, true}) {
            try (var f = new Fixture(provider)) {
                var claim = new CompletableFuture<ZLinkOwnerLeaseClaimResult>();
                f.store.renew = CompletableFuture.completedFuture(new ZLinkOwnerLeaseRenewStale());
                f.store.claim = claim;
                var claiming = new CompletableFuture<Void>();
                f.store.onClaim = () -> claiming.complete(null);
                var renewal = f.runtime.renewOwnerLeaseOnce();
                await(claiming);
                assertFalse(renewal.toCompletableFuture().isDone());

                f.at(ZLinkTimerAdmissionTestRuntime.RENEW_TIMEOUT.toNanos());
                claim.complete(new ZLinkOwnerLeaseClaimConflict());
                assertFalse(await(renewal));
                assertEquals(0, f.store.reads, "a late claim gets no fresh timeout");
                assertFalse(f.runtime.holdsOwnerLease());
            }
        }
    }

    @RepeatedTest(100)
    void aClaimThatEndsAfterCloseTakesNoLease() {
        for (boolean provider : new boolean[] {false, true}) {
            try (var f = new Fixture(provider)) {
                var claim = new CompletableFuture<ZLinkOwnerLeaseClaimResult>();
                f.store.renew = CompletableFuture.completedFuture(new ZLinkOwnerLeaseRenewStale());
                f.store.claim = claim;
                var renewal = f.runtime.renewOwnerLeaseOnce();
                f.runtime.close();
                claim.complete(
                        new ZLinkOwnerLeaseClaimed(
                                new ZLinkLocationOwnerToken(
                                        "owner", f.original.leaseGeneration() + 1),
                                f.clock.now.plus(TTL),
                                f.clock.now));
                assertFalse(await(renewal));
                assertFalse(f.runtime.holdsOwnerLease());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void anExpiredLeasePermanentlyDiscardsQueuedWorkAndTimers(boolean provider) {
        var queue = new ZLinkSerialExecutionQueue(Runnable::run, ZLinkExecutionLanePolicy.spot());
        var timer = ZLinkSerialExecutionQueue.spotTimer(Runnable::run, queue);
        try (var f = new Fixture(provider)) {
            var store = f.store.backing;
            var before =
                    ZLinkLocationDescriptorFixture.descriptor(
                            f.original, "node", ZLinkPlacementObjectKind.USER_SPOT, 1);
            assertEquals(
                    ZLinkLocationWriteStatus.STORED,
                    await(store.updateMeshNode(before, ZLinkLocationWriteIntent.NEW_CLAIM))
                            .status());
            var called = new AtomicInteger();
            var disposed = new AtomicInteger();
            var execution =
                    f.track(
                            () -> {
                                queue.discardApplications();
                                timer.discardApplications();
                                disposed.incrementAndGet();
                            });
            ZLinkSpotCloseCallAccess.executionPolicy(queue, execution);
            var entered = new CompletableFuture<Void>();
            var remote = new CompletableFuture<Void>();
            var staleWrite = new CompletableFuture<ZLinkLocationWriteStatus>();
            var active =
                    queue.enqueue(
                            () -> {
                                entered.complete(null);
                                return remote.thenCompose(
                                                ignored ->
                                                        store.updateMeshNode(
                                                                before,
                                                                ZLinkLocationWriteIntent.RENEW))
                                        .thenAccept(result -> staleWrite.complete(result.status()));
                            },
                            null);
            entered.join();
            java.util.function.Supplier<CompletionStage<Void>> callback =
                    () -> {
                        called.incrementAndGet();
                        return CompletableFuture.completedFuture(null);
                    };
            var pending = queue.enqueue(callback, null);
            var timerEntered = new CompletableFuture<Void>();
            var activeTimer =
                    timer.enqueue(
                            () -> {
                                timerEntered.complete(null);
                                return remote;
                            },
                            null);
            timerEntered.join();
            var tick = timer.enqueue(callback, null);
            assertFalse(pending.toCompletableFuture().isDone());
            assertFalse(tick.toCompletableFuture().isDone());
            var publication = new CompletableFuture<Void>();
            var descriptorCommitted = new CompletableFuture<ZLinkMeshNodeDescriptor>();
            f.runtime.awaitDescriptorPublication();
            f.runtime.setOwnerLeaseRecoveryListener(
                    published -> {
                        assertFalse(published);
                        var next =
                                ZLinkLocationDescriptorFixture.descriptor(
                                        f.runtime.descriptorPublicationOwnerToken(),
                                        "node",
                                        ZLinkPlacementObjectKind.USER_SPOT,
                                        1,
                                        before.descriptorRevision() + 1);
                        return publication
                                .thenCompose(
                                        ignored ->
                                                store.updateMeshNode(
                                                        next, ZLinkLocationWriteIntent.RENEW))
                                .thenAccept(
                                        result -> {
                                            assertEquals(
                                                    ZLinkLocationWriteStatus.STORED,
                                                    result.status());
                                            f.runtime.descriptorPublished(
                                                    f.runtime.descriptorPublicationOwnerToken());
                                            descriptorCommitted.complete(next);
                                        });
                    });
            f.store.onClaim =
                    () -> {
                        assertEquals(1, disposed.get());
                        assertEquals(1, f.disposed.get());
                        assertStale(pending);
                        assertStale(tick);
                        assertStale(queue.enqueue(callback, null));
                    };
            f.at(TTL.toNanos());
            var renewing = f.runtime.renewOwnerLeaseOnce();
            try {
                assertFalse(renewing.toCompletableFuture().isDone(), f.runtime::lastError);
                var owner = f.runtime.descriptorPublicationOwnerToken();
                assertEquals(f.original.ownerId(), owner.ownerId());
                assertNotEquals(f.original.leaseGeneration(), owner.leaseGeneration());
                assertFalse(active.toCompletableFuture().isDone());
                assertFalse(activeTimer.toCompletableFuture().isDone());
                assertFalse(f.runtime.isOwnerAdmissionOpen());
                assertThrows(ZLinkFrameworkException.class, f.runtime::ensureOwnerAdmissionOpen);
                assertFalse(descriptorCommitted.isDone());
                publication.complete(null);
                assertTrue(await(renewing));
                assertTrue(f.runtime.isOwnerAdmissionOpen());
                f.runtime.ensureOwnerAdmissionOpen();
                var after = await(descriptorCommitted);
                assertEquals(owner.leaseGeneration(), after.leaseGeneration());
                assertTrue(after.descriptorRevision() > before.descriptorRevision());
                assertFalse(active.toCompletableFuture().isDone());
            } finally {
                publication.complete(null);
                remote.complete(null);
            }
            assertEquals(ZLinkLocationWriteStatus.IGNORED_STALE, await(staleWrite));
            assertStale(queue.enqueue(callback, null));
            assertStale(timer.enqueue(callback, null));
            assertThrows(CompletionException.class, () -> await(execution.ready()));
            assertStale(queue.enqueue(callback, null));
            assertEquals(0, called.get());
            assertEquals(1, disposed.get());
            var fresh = f.track(() -> {});
            fresh.check(true);
            var freshQueue =
                    new ZLinkSerialExecutionQueue(Runnable::run, ZLinkExecutionLanePolicy.spot());
            try {
                ZLinkSpotCloseCallAccess.executionPolicy(freshQueue, fresh);
                await(freshQueue.enqueue(callback, null));
                assertEquals(1, called.get());
            } finally {
                freshQueue.close();
            }
            await(active);
            await(activeTimer);
        } finally {
            queue.close();
            timer.close();
        }
    }

    /** §5.1: a renewal of the same token asks no object and reads no other record. */
    @RepeatTest(100)
    void aRenewalOfTheSameTokenAsksNoObject() {
        for (boolean provider : new boolean[] {false, true}) {
            try (var f = new Fixture(provider)) {
                for (int i = 1; i < 5000; i++) f.track(f.disposed::incrementAndGet);
                f.outage();
                f.recover();
                ZLinkTimerAdmissionTestRuntime.stall(f.runtime, f.now);
                f.recover();
                f.execution.check(true);
                assertEquals(0, f.asked.get());
                assertEquals(0, f.store.reads);
                assertEquals(1, f.store.claims);

                f.loseLease();
                assertEquals(5000, f.disposed.get());
            }
        }
    }

    /** The caller of a request to a lost object gets NOT_FOUND, here or from the wire. */
    private static void assertNotFound(CompletionStage<?> request) throws Exception {
        assertFails(ZLinkFrameworkErrorKind.NOT_FOUND, request);
    }

    private static void assertFails(ZLinkFrameworkErrorKind kind, CompletionStage<?> request)
            throws Exception {
        Throwable failure = get(request.handle((reply, lost) -> lost));
        while ((failure instanceof CompletionException || failure instanceof ExecutionException)
                && failure.getCause() != null) failure = failure.getCause();
        if (!(failure instanceof ZLinkFrameworkException framework) || framework.kind() != kind) {
            throw new AssertionError("Expected " + kind + " but received " + failure, failure);
        }
    }

    private static void assertStale(Runnable check) {
        assertStale(CompletableFuture.runAsync(check, Runnable::run));
    }

    private static void assertStale(CompletionStage<?> stage) {
        Throwable failure = assertThrows(CompletionException.class, () -> await(stage)).getCause();
        while (failure instanceof CompletionException && failure.getCause() != null)
            failure = failure.getCause();
        assertTrue(
                systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorOrigin.isFramework(
                        failure));
        assertEquals(
                ZLinkFrameworkErrorKind.NOT_FOUND,
                assertInstanceOf(ZLinkFrameworkException.class, failure).kind());
    }

    @RepeatedTest(100)
    void isolationAndALostLeaseEndPendingAndResumedWorkWithStaleRoute() {
        for (boolean provider : new boolean[] {false, true}) {
            for (boolean isolated : new boolean[] {false, true}) {
                try (var f = new Fixture(provider)) {
                    var queue =
                            new ZLinkSerialExecutionQueue(
                                    Runnable::run, ZLinkExecutionLanePolicy.spot());
                    var timer = ZLinkSerialExecutionQueue.spotTimer(Runnable::run, queue);
                    var execution =
                            f.track(
                                    () -> {
                                        queue.discardApplications();
                                        timer.discardApplications();
                                    });
                    ZLinkSpotCloseCallAccess.executionPolicy(queue, execution);
                    var entered = new CompletableFuture<Void>();
                    var remote = new CompletableFuture<Void>();
                    var active =
                            queue.enqueue(
                                    () -> {
                                        entered.complete(null);
                                        return remote;
                                    },
                                    null);
                    entered.join();
                    var called = new AtomicInteger();
                    var pending =
                            queue.enqueue(
                                    () -> {
                                        called.incrementAndGet();
                                        return CompletableFuture.completedFuture(null);
                                    },
                                    null);
                    if (isolated) f.isolate();
                    else f.loseLease();
                    assertStale(pending);
                    assertStale(
                            queue.enqueue(
                                    () -> {
                                        called.incrementAndGet();
                                        return CompletableFuture.completedFuture(null);
                                    },
                                    null));
                    assertStale(
                            timer.enqueue(
                                    () -> {
                                        called.incrementAndGet();
                                        return CompletableFuture.completedFuture(null);
                                    },
                                    null));
                    assertEquals(0, called.get());
                    remote.complete(null);
                    await(active);
                    queue.close();
                    timer.close();
                }
                try (var f = new Fixture(provider)) {
                    var queue =
                            new ZLinkSerialExecutionQueue(
                                    Runnable::run, ZLinkExecutionLanePolicy.spotReturningGate());
                    var execution = f.track(() -> queue.discardApplications());
                    ZLinkSpotCloseCallAccess.executionPolicy(queue, execution);
                    var remote = new CompletableFuture<Void>();
                    var entered = new CompletableFuture<Void>();
                    var resumed = new AtomicInteger();
                    var pending =
                            queue.enqueue(
                                    () -> {
                                        entered.complete(null);
                                        return ZLinkSerialExecutionQueue.manageCurrentInTurn(remote)
                                                .thenRun(resumed::incrementAndGet);
                                    },
                                    null);
                    entered.join();
                    if (isolated) f.isolate();
                    else f.loseLease();
                    remote.complete(null);
                    assertStale(pending);
                    assertEquals(0, resumed.get());
                    queue.close();
                }
            }
        }
    }

    @RepeatedTest(100)
    void expiredTokenCannotBeRenewedByEitherRepository() {
        for (boolean provider : new boolean[] {false, true}) {
            try (var f = new Fixture(provider)) {
                f.at(TTL.toNanos() - 1);
                assertInstanceOf(
                        ZLinkOwnerLeaseRenewed.class,
                        await(f.store.backing.renewOwnerLease(f.original, TTL)));
                f.at(TTL.multipliedBy(2).toNanos() - 1);
                assertInstanceOf(
                        ZLinkOwnerLeaseRenewStale.class,
                        await(f.store.backing.renewOwnerLease(f.original, TTL)));
            }
        }
    }
}
