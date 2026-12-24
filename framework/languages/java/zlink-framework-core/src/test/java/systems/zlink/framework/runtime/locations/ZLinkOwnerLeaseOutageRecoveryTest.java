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
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.actors.ZLinkActorJoinCompletion;
import systems.zlink.framework.actors.ZLinkActorRelocationAdapter;
import systems.zlink.framework.actors.ZLinkRelocationCancellation;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.execution.ZLinkExecutionLanePolicy;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntimeTestAccess;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationMode;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationOutcome;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationResult;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkRequestFailureMapping;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerState;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.*;
import systems.zlink.framework.runtime.spots.ZLinkSpotRuntimeTestAccess;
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
import systems.zlink.framework.spots.ZLinkSpotRelocationAdapter;
import systems.zlink.framework.spots.ZLinkSpotRequestHandler;
import systems.zlink.framework.spots.ZLinkTimerOptions;
import systems.zlink.framework.spots.ZLinkTimerOverrunPolicy;
import systems.zlink.framework.spots.ZLinkTimerTick;
import systems.zlink.framework.testing.ZLinkLocationStoreTestAdapter;
import systems.zlink.framework.testsupport.ZLinkTestRepeat.RepeatTest;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

final class ZLinkOwnerLeaseOutageRecoveryTest {
    private static final Duration TTL = Duration.ofSeconds(30);
    private static final Duration MARGIN = Duration.ofSeconds(5);
    private static final long RECLAIM_AFTER = TTL.plus(MARGIN).toNanos();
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
     * Location runtime §5.1: the commit of Ready decides what an outage retains. The outage begins
     * and ends after that commit and before this host reads the authority back.
     */
    @ParameterizedTest
    @CsvSource({
        "room-1,false",
        "room-1,true",
        "instance-1,false",
        "instance-1,true",
        "lobby-actor,false",
        "lobby-actor,true"
    })
    void recoveryKeepsAnObjectWhoseReadyCommitWasNotReadBack(String id, boolean readFails)
            throws Exception {
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            var readBack = f.holdReadAfterReady(id);
            var created = f.start(id);
            get(readBack.started());
            var ready = f.authorityOf(id);
            f.failRenewal();
            var recovery = f.renewAfterFailure();
            readBack.awaitJudged(recovery);
            if (readFails)
                readBack.release()
                        .completeExceptionally(new IllegalStateException("Store unavailable"));
            else readBack.release().complete(null);
            assertTrue(get(recovery), () -> f.locations.lastError());
            f.awaitOutageEnd();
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
        try (var room = new RetainedHost("source", null, backing)) {
            room.createRoom();
            try (var origin = new RetainedHost("target", room.endpoint(), backing)) {
                for (var host : java.util.List.of(room, origin)) host.awaitPeer();
                String mover = "mover-0";
                for (int next = 0; !origin.isLocal(mover); next++) {
                    assertTrue(next < 8, "no Actor was placed on the second host");
                    mover = "mover-" + next;
                    origin.createActor(mover);
                }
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

    /**
     * Location runtime §5.1: a lost object is discarded and its record is cleaned up after
     * recovery, also when the loss is found before this host reads its own commit back.
     */
    @ParameterizedTest
    @ValueSource(strings = {"room-1", "instance-1", "lobby-actor"})
    void recoveryCleansUpAnObjectLostBeforeItsReadyCommitWasReadBack(String id) throws Exception {
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            var readBack = f.holdReadAfterReady(id);
            var created = f.start(id);
            get(readBack.started());
            var ready = f.authorityOf(id);
            f.failRenewal();
            f.overwriteAsClosing(id);
            var recovery = f.renewAfterFailure();
            readBack.awaitJudged(recovery);
            readBack.release().complete(null);
            assertTrue(get(recovery), () -> f.locations.lastError());
            f.awaitOutageEnd();
            created.exceptionally(lost -> null).get(20, TimeUnit.SECONDS);
            f.awaitDiscardedRecord(id);
            Reply next;
            if (id.equals(RetainedHost.INSTANCE)) {
                // Its lost activation can still be registering the Spot.
                next = f.awaitReplacement(id);
            } else {
                assertFalse(f.isLocal(id));
                next = get(f.start(id));
            }
            assertEquals(1, next.handled());
            assertTrue(f.authorityOf(id).objectGeneration() > ready.objectGeneration());
        }
    }

    /** The host tracks the Ready of a Spot before it registers the Spot for its messages. */
    @Test
    void anInstanceSpotLostBeforeItIsRegisteredDoesNotStay() throws Exception {
        String id = RetainedHost.INSTANCE;
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            var beforeRegistration = f.stopAfterReadyIsTracked(id);
            var created = f.start(id);
            get(beforeRegistration.started());
            var ready = f.authorityOf(id);
            f.failRenewal();
            f.overwriteAsClosing(id);
            f.recover();
            f.awaitDiscardedRecord(id);
            beforeRegistration.release().complete(null);
            assertNotFound(created);
            Reply next = f.awaitReplacement(id);
            assertEquals(1, next.handled());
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

    /** The first renewal finds the relocation still Prepared; the abort ends before the second. */
    @ParameterizedTest
    @ValueSource(strings = {"room-1 member", "lobby-actor"})
    void recoveryWaitsForAnActorWhoseRelocationIsStillPrepared(String objects) throws Exception {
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
                    assertTrue(get(source.renewAfterFailure()), () -> source.locations.lastError());
                    assertNotNull(
                            source.locations.ownerLeaseSnapshot().outageObservedAtNanos(),
                            () ->
                                    "a relocating Actor was opened or discarded: "
                                            + source.describe(ids[ids.length - 1]));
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
            // While Store still holds Ready, recovery takes its turn behind Close.
            if (written) assertTrue(get(recovery));
            reply.complete(null);
            f.state.closing.complete(null);
            assertTrue(get(closed));
            get(recovery);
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

    @Test
    void recoveryDiscardsAnObjectWhoseContentAnotherWriterChanged() throws Exception {
        try (var f = new RetainedHost("source", null, RetainedHost.store())) {
            f.create(RetainedHost.ROOM, RetainedHost.INSTANCE);
            Reply other = f.probe(RetainedHost.INSTANCE);
            f.failRenewal();
            f.overwriteAsClosing(RetainedHost.ROOM);
            f.recover();
            assertThrows(ExecutionException.class, () -> f.probe(RetainedHost.ROOM));
            assertEquals(other.next(), f.probe(RetainedHost.INSTANCE));
        }
    }

    /** Location runtime §5.1: only what was Ready before the outage keeps running. */
    @ParameterizedTest
    @ValueSource(strings = {"lobby-actor", "member", "room-1", "instance-1"})
    void newOwnerTokenDiscardsAnObjectCreatedDuringTheOutage(String created) throws Exception {
        var clock = new MutableClock();
        clock.now = Instant.now();
        try (var f = new RetainedHost("source", null, new ZLinkInMemoryLocationStore(clock))) {
            f.createActor("kept");
            if (created.equals(RetainedHost.MEMBER)) f.createRoom();
            Reply kept = f.probe("kept");
            f.failRenewal();
            f.create(created);
            assertTrue(f.isLocal(created));
            f.replaceOwnerToken(clock);
            RetainedHost.awaitCondition(
                    () -> created + " kept the ended owner token: " + f.describe(created),
                    () -> !f.isLocal(created));
            assertEquals(kept.next(), f.probe("kept"));
            if (created.equals(RetainedHost.MEMBER))
                assertEquals(1, f.probe(RetainedHost.ROOM).handled());
        }
    }

    @Test
    void newOwnerTokenKeepsAnActorThatJoinedAKeptSpotDuringTheOutage() throws Exception {
        var clock = new MutableClock();
        clock.now = Instant.now();
        try (var f = new RetainedHost("source", null, new ZLinkInMemoryLocationStore(clock))) {
            f.createRoom();
            f.createActor("mover");
            Reply room = f.probe(RetainedHost.ROOM);
            Reply mover = f.probe("mover");
            f.failRenewal();
            f.move("mover", RetainedHost.ROOM);
            f.replaceOwnerToken(clock);
            assertEquals(room.next(), f.probe(RetainedHost.ROOM));
            assertEquals(mover.next(), f.probe("mover"));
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

    /** A Store read that waits for {@code release} after it reported {@code started}. */
    private record HeldRead(
            CompletableFuture<Void> started, CompletableFuture<Void> release, AtomicInteger later) {
        HeldRead() {
            this(new CompletableFuture<>(), new CompletableFuture<>(), new AtomicInteger());
        }

        /** Recovery judged the object: it finished, or read the Store twice to reject it. */
        void awaitJudged(CompletionStage<?> recovery) throws Exception {
            RetainedHost.awaitCondition(
                    "recovery did not judge the object",
                    () -> recovery.toCompletableFuture().isDone() || later.get() >= 2);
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
        static ZLinkInMemoryLocationStore store() {
            return new ZLinkInMemoryLocationStore(Clock.fixed(Instant.now(), ZoneOffset.UTC));
        }

        final AtomicLong now = new AtomicLong(1);
        final ZLinkLocationRepository provider;
        final LeaseStore store;
        final RetainedState state = new RetainedState();
        final AtomicInteger refusedCommits = new AtomicInteger();
        final ZLinkLocationRuntime locations;
        final ZLinkFrameworkRuntime host;
        volatile StoreCalls calls = PASS;

        RetainedHost(String name, String peer, ZLinkInMemoryLocationStore backing)
                throws Exception {
            provider = new ZLinkProviderLocationRepository(backing, now::get, MARGIN);
            store = new LeaseStore(provider);
            var options = outageOptions(backing);
            var mesh = options.addRouteMesh(OUTAGE_MESH).listen("tcp://127.0.0.1:0");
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
                                        return calls.invoke(
                                                this,
                                                method.getName(),
                                                arguments,
                                                () ->
                                                        (CompletionStage<?>)
                                                                invoke(
                                                                        provider, method,
                                                                        arguments));
                                    });
            var registered = ZLinkRegisteredLocationStores.fromUnified(repository);
            locations =
                    new ZLinkLocationRuntime(
                            registered,
                            "retained-" + name,
                            TTL,
                            Duration.ofSeconds(5),
                            Duration.ofSeconds(3),
                            MARGIN,
                            now::get,
                            new ZLinkLocationFirstHeartbeatTest.RecordingScheduler(),
                            new ZLinkStateLane(Runnable::run));
            host =
                    ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                            options,
                            new ZLinkJavaBackendAdapterFactory(),
                            ZLinkHandlerActivator.services().add(RetainedState.class, state),
                            null,
                            new ZLinkFrameworkRuntimeTestAccess.Construction()
                                    .locationRuntime(locations)
                                    .locationStores(registered));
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

        /** Creates the object and sends it its first request. */
        CompletableFuture<Reply> start(String id) {
            CompletionStage<?> created =
                    id.equals(ROOM)
                            ? host.spotManager().getOrCreate(ROOM, "room").submit()
                            : id.equals(INSTANCE)
                                    ? CompletableFuture.completedFuture(null)
                                    : host.actorManager().create(id, "player").submit();
            return created.thenApplyAsync(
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
            long until = System.nanoTime() + WAIT.toNanos();
            while (true) {
                var started = start(id);
                if (get(started.handle((reply, failure) -> failure == null))) return started.join();
                assertNotFound(started);
                assertTrue(System.nanoTime() < until, "the lost Spot kept its ID");
                Thread.sleep(5);
            }
        }

        /** Stops the activation in the read that directly follows the tracking of its Ready. */
        HeldRead stopAfterReadyIsTracked(String id) {
            var held = holdReadAfterReady(id);
            StoreCalls holding = calls;
            calls =
                    (host, method, arguments, call) -> {
                        boolean first = !held.started().isDone();
                        var result = holding.invoke(host, method, arguments, call);
                        if (first && held.started().isDone()) held.release().join();
                        return result;
                    };
            return held;
        }

        /** Holds the first read of the authority after the Store applied its steady Ready. */
        HeldRead holdReadAfterReady(String id) {
            var held = new HeldRead();
            String key = key(id);
            calls =
                    (ignored, method, arguments, call) -> {
                        if (!method.equals("read")
                                || !arguments[0].equals(key)
                                || !(provider.read(key, () -> false).toCompletableFuture().join()
                                        instanceof ZLinkAuthoritySnapshot stored)
                                || !stored.steadyReady()) return call.get();
                        if (held.started().complete(null))
                            return held.release().thenCompose(released -> call.get());
                        return call.get()
                                .whenComplete((read, failure) -> held.later().incrementAndGet());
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
                                || !stored.ownerId()
                                        .equals(locations.ownerLeaseSnapshot().token().ownerId())
                                || !running.compareAndSet(false, true)) return call.get();
                        // Recovery can wait for the turn that issued this read, so the read waits
                        // only until recovery has started.
                        return CompletableFuture.runAsync(
                                        () -> {
                                            try {
                                                failRenewal();
                                            } catch (Exception failure) {
                                                throw new CompletionException(failure);
                                            }
                                            outages.incrementAndGet();
                                            renewAfterFailure()
                                                    .whenComplete(
                                                            (done, lost) -> running.set(false));
                                        })
                                .thenCompose(done -> call.get());
                    };
            return outages;
        }

        /** Another writer closes the object, so this host lost it for certain. */
        void overwriteAsClosing(String id) throws Exception {
            var ready = authorityOf(id);
            byte[] closing;
            if (ready.decodedAuthority().actor() != null) {
                var actor = ready.requireActor(id);
                closing =
                        new ZLinkActorAuthorityPayloadCodec()
                                .encode(
                                        ZLinkActorAuthorityPayloadCodec.State.CLOSING,
                                        actor.stableType(),
                                        actor.actorId(),
                                        actor.currentSpotId(),
                                        actor.currentSpotGeneration(),
                                        actor.currentSpotKind(),
                                        actor.ownerId(),
                                        actor.ownerLeaseGeneration(),
                                        actor.meshName(),
                                        actor.nodeRid(),
                                        actor.nodeGeneration());
            } else {
                var spot = ready.requireSpot(id);
                var codec = new ZLinkServiceAuthorityPayloadCodec();
                var state = ZLinkServiceAuthorityPayloadCodec.State.CLOSING;
                closing =
                        id.equals(ROOM)
                                ? codec.encodeUser(
                                        state,
                                        spot.stableType(),
                                        spot.spotId(),
                                        ready.ownerId(),
                                        ready.ownerLeaseGeneration(),
                                        spot.meshName(),
                                        spot.nodeRid(),
                                        spot.nodeGeneration())
                                : codec.encodeInstance(
                                        state,
                                        spot.stableType(),
                                        spot.spotId(),
                                        ready.ownerId(),
                                        ready.ownerLeaseGeneration(),
                                        spot.meshName(),
                                        spot.nodeRid(),
                                        spot.nodeGeneration());
            }
            // Written past this host, so no writer reports it to the record.
            assertInstanceOf(
                    ZLinkAuthorityStored.class,
                    get(
                            provider.compareExchange(
                                    key(id),
                                    new ZLinkAuthorityExpectFound(ready.storeVersion()),
                                    new ZLinkAuthorityPut(closing),
                                    () -> false)));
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
            var lastSuccess = locations.ownerLeaseSnapshot().lastSuccessfulRequestStartedNanos();
            now.set(lastSuccess + Duration.ofSeconds(5).toNanos());
            store.renew =
                    CompletableFuture.failedFuture(new IllegalStateException("Store unavailable"));
            assertFalse(get(locations.renewOwnerLeaseOnce()));
            assertNotNull(locations.ownerLeaseSnapshot().outageObservedAtNanos());
        }

        CompletionStage<Boolean> renewAfterFailure() {
            var token = locations.ownerLeaseSnapshot().token();
            store.renew = null;
            now.incrementAndGet();
            var renewal = locations.renewOwnerLeaseOnce();
            assertEquals(token, locations.ownerLeaseSnapshot().token());
            return renewal;
        }

        void recover() throws Exception {
            assertTrue(get(renewAfterFailure()), () -> locations.lastError());
            awaitOutageEnd();
        }

        /** A member finishes after its Spot, outside the renewal. */
        void awaitOutageEnd() throws Exception {
            awaitCondition(
                    "an object was neither confirmed nor discarded",
                    () -> locations.ownerLeaseSnapshot().outageObservedAtNanos() == null);
        }

        /** Lets the owner lease end at the Store and claims the next token. */
        void replaceOwnerToken(MutableClock clock) throws Exception {
            var ended = locations.ownerLeaseSnapshot();
            var expiry = TTL.plus(MARGIN);
            now.set(ended.lastSuccessfulRequestStartedNanos() + expiry.toNanos());
            clock.now = clock.now.plus(expiry);
            store.renew = null;
            assertTrue(get(locations.renewOwnerLeaseOnce()), () -> locations.lastError());
            assertNotEquals(ended.token(), locations.ownerLeaseSnapshot().token());
            awaitCondition(
                    "an object was neither rebound nor discarded",
                    () -> locations.ownerLeaseSnapshot().outageObservedAtNanos() == null);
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
                    + "; owner="
                    + locations.ownerLeaseSnapshot()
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

        private systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode node() {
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
                                provider.read(key, () -> false).toCompletableFuture().join()
                                                instanceof ZLinkAuthoritySnapshot snapshot
                                        && (snapshot.steadyReady()
                                                || id.equals(MEMBER)
                                                        && snapshot.relocation() != null
                                                        && snapshot.relocation().prepared())
                                        && snapshot.aggregateGeneration() == 0
                                        && snapshot.allocation().descriptor().rid().equals(rid));
            }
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
            return CompletableFuture.completedFuture(new RetainedActor(context, state));
        }
    }

    public static final class RetainedLobby implements ZLinkEntrySpot<RetainedActor> {
        private final ZLinkEntrySpotContext context;

        public RetainedLobby(ZLinkEntrySpotContext context) {
            this.context = context;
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
        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            return CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.accept());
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

    public static final class RetainedInstance extends Counted implements ZLinkInstanceSpot {
        private final ZLinkInstanceSpotContext context;

        public RetainedInstance(ZLinkInstanceSpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkInstanceSpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addPacket(RetainedInstanceProbe.class);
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

    public static final class LobbyProbe
            implements ZLinkEntrySpotActorRequestHandler<
                    RetainedLobby, RetainedActor, RetainedProbe, String> {
        @Override
        public CompletionStage<String> handle(
                RetainedLobby spot,
                RetainedActor actor,
                ZLinkMessageContext context,
                RetainedProbe request) {
            return actor.reply();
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

    public static final class RoomActorProbe
            implements ZLinkSpotActorRequestHandler<
                    RetainedRoom, RetainedActor, RetainedProbe, String> {
        @Override
        public CompletionStage<String> handle(
                RetainedRoom spot,
                RetainedActor actor,
                ZLinkMessageContext context,
                RetainedProbe request) {
            return actor.reply();
        }
    }

    public static final class RoomProbe
            implements ZLinkSpotRequestHandler<RetainedRoom, RetainedProbe, String> {
        @Override
        public CompletionStage<String> handle(RetainedRoom spot, RetainedProbe request) {
            return spot.reply();
        }
    }

    public static final class RetainedInstanceProbe
            implements ZLinkSpotRequestHandler<RetainedInstance, RetainedProbe, String> {
        @Override
        public CompletionStage<String> handle(RetainedInstance spot, RetainedProbe request) {
            return spot.reply();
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

    private static DefaultZLinkFrameworkOptions outageOptions(ZLinkInMemoryLocationStore backing) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(backing);
        options.configureLocations().setStoreOutageRetention(true);
        options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
        return options;
    }

    private static final class OutageHost implements AutoCloseable {
        final ZLinkInMemoryLocationStore backing = new ZLinkInMemoryLocationStore();
        final AtomicLong now = new AtomicLong(1);
        final ZLinkLocationRepository provider =
                new ZLinkProviderLocationRepository(backing, now::get, MARGIN);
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
                            MARGIN,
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
            var lastSuccess = locations.ownerLeaseSnapshot().lastSuccessfulRequestStartedNanos();
            now.set(lastSuccess + Duration.ofSeconds(5).toNanos());
            store.renew =
                    CompletableFuture.failedFuture(new IllegalStateException("Store unavailable"));
            assertFalse(get(locations.renewOwnerLeaseOnce()));
            assertNotNull(locations.ownerLeaseSnapshot().outageObservedAtNanos());
        }

        void expireAdmission() {
            now.set(locations.ownerAdmissionDeadlineNanos + 1);
            assertFalse(locations.isOwnerAdmissionOpen());
            assertFalse(locations.ownerLeaseSnapshot().outageDiscarded());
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
        final AtomicLong clockReads = new AtomicLong();
        final ZLinkLocationFirstHeartbeatTest.RecordingScheduler scheduler =
                new ZLinkLocationFirstHeartbeatTest.RecordingScheduler();
        final LeaseStore store;
        final ZLinkLocationRuntime runtime;
        final AtomicInteger disposed = new AtomicInteger();
        final AtomicInteger collected = new AtomicInteger();
        final ZLinkLocationRuntime.Execution execution;
        final ZLinkLocationOwnerToken original;

        Fixture(boolean provider, boolean retention) {
            store =
                    new LeaseStore(
                            provider
                                    ? new ZLinkProviderLocationRepository(
                                            new ZLinkInMemoryProviderLocationStore(clock))
                                    : new ZLinkInMemoryLocationStore(clock));
            runtime =
                    new ZLinkLocationRuntime(
                            ZLinkRegisteredLocationStores.fromUnified(store),
                            "owner",
                            TTL,
                            Duration.ofSeconds(5),
                            Duration.ofSeconds(3),
                            MARGIN,
                            () -> {
                                clockReads.incrementAndGet();
                                return now.get();
                            },
                            scheduler,
                            new ZLinkStateLane(Runnable::run));
            runtime.setStoreOutageRetention(retention);
            await(runtime.start(RoutingId.from("node")));
            original = runtime.currentOwnerToken();
            execution =
                    runtime.execution(
                            () -> {
                                collected.incrementAndGet();
                                return true;
                            },
                            disposed::incrementAndGet);
            await(execution.ready());
        }

        void at(long nanos) {
            now.set(nanos);
            clock.now = Instant.EPOCH.plusNanos(nanos);
        }

        void outage() {
            store.renew =
                    CompletableFuture.failedFuture(new IllegalStateException("Store unavailable"));
            assertFalse(await(runtime.renewOwnerLeaseOnce()));
            store.renew = CompletableFuture.completedFuture(new ZLinkOwnerLeaseRenewStale());
        }

        long cutoff() {
            return runtime.ownerLeaseSnapshot().outageCutoffNanos();
        }

        public void close() {
            runtime.close();
        }
    }

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void discardedEpisodeDoesNotBlockSecondOutage(boolean provider, boolean retention) {
        try (var f = new Fixture(provider, retention)) {
            f.outage();
            long firstCutoff = f.cutoff();
            f.at(firstCutoff);
            for (var task : java.util.List.copyOf(f.scheduler.tasks))
                if (!task.isCancelled()
                        && task.getDelay(TimeUnit.NANOSECONDS) > Duration.ofSeconds(5).toNanos())
                    task.run();
            assertTrue(f.runtime.ownerLeaseSnapshot().outageDiscarded());
            assertEquals(1, f.disposed.get());
            assertStale(CompletableFuture.runAsync(() -> f.execution.check(true), Runnable::run));

            f.at(Math.max(firstCutoff, RECLAIM_AFTER) + 1);
            assertTrue(
                    await(f.runtime.renewOwnerLeaseOnce()),
                    "provider="
                            + provider
                            + ", retention="
                            + retention
                            + ", snapshot="
                            + f.runtime.ownerLeaseSnapshot());
            assertNotEquals(f.original, f.runtime.currentOwnerToken());
            var disposed = new AtomicInteger();
            var second = f.runtime.execution(() -> true, disposed::incrementAndGet);
            await(second.ready());
            second.check(true);
            long basis = f.runtime.ownerLeaseSnapshot().lastSuccessfulRequestStartedNanos();
            f.at(f.now.get() + 1);
            f.outage();
            long secondCutoff = basis + Duration.ofSeconds(retention ? 40 : 25).toNanos();
            assertEquals(f.now.get(), f.runtime.ownerLeaseSnapshot().outageObservedAtNanos());
            assertEquals(secondCutoff, f.cutoff());
            assertFalse(f.runtime.ownerLeaseSnapshot().outageDiscarded());
            f.at(secondCutoff - 1);
            second.check(true);
            assertEquals(0, disposed.get());
            assertStale(CompletableFuture.runAsync(() -> f.execution.check(true), Runnable::run));
            f.at(secondCutoff);
            for (var task : java.util.List.copyOf(f.scheduler.tasks))
                if (!task.isCancelled()
                        && task.getDelay(TimeUnit.NANOSECONDS) > Duration.ofSeconds(5).toNanos())
                    task.run();
            assertTrue(f.runtime.ownerLeaseSnapshot().outageDiscarded());
            assertEquals(1, disposed.get());
            assertStale(CompletableFuture.runAsync(() -> second.check(true), Runnable::run));
            assertStale(CompletableFuture.runAsync(() -> f.execution.check(true), Runnable::run));
        }
    }

    private static <T> T await(CompletionStage<T> stage) {
        return stage.toCompletableFuture().join();
    }

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void deadlineLatchHoldsAcceptedWorkUntilRenewal(boolean provider, boolean actor)
            throws Exception {
        try (var f = new Fixture(provider, true)) {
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
            f.at(Duration.ofSeconds(25).toNanos());
            for (var task : java.util.List.copyOf(f.scheduler.tasks))
                if (!task.isCancelled()
                        && task.getDelay(TimeUnit.NANOSECONDS) == Duration.ofSeconds(25).toNanos())
                    task.run();
            assertTrue(f.execution.paused(), "the deadline latch temporarily closes execution");
            while (!scheduled.isEmpty()) scheduled.remove().run();
            assertFalse(
                    accepted.isDone(), "accepted work waits while the deadline latch is closed");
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

    @RepeatedTest(100)
    void staleDuringOutageNeedsLocalExpiryAndExactEvidence() {
        for (boolean provider : new boolean[] {false, true}) {
            for (boolean retention : new boolean[] {false, true}) {
                try (var f = new Fixture(provider, retention)) {
                    f.outage();
                    long cutoff = f.cutoff();
                    assertFalse(
                            await(f.runtime.renewOwnerLeaseOnce()),
                            "live token cannot be replaced on stale alone");
                    assertEquals(1, f.store.claims, "only the startup claim");
                    assertEquals(f.original, f.runtime.ownerLeaseSnapshot().token());
                    assertFalse(
                            f.runtime.isOwnerAdmissionOpen(), "a refused token closes the host");
                    assertEquals(0, f.disposed.get());
                    f.execution.check(true);
                    f.at(RECLAIM_AFTER - 1);
                    f.store.exact = CompletableFuture.completedFuture(new ZLinkOwnerLeaseMissing());
                    assertFalse(
                            await(f.runtime.renewOwnerLeaseOnce()),
                            "Missing alone cannot shorten the monotonic wait");
                    assertEquals(1, f.store.claims);
                    f.at(RECLAIM_AFTER);
                    f.store.exact =
                            CompletableFuture.completedFuture(
                                    new ZLinkOwnerLeaseFound(
                                            f.original, f.clock.now.plus(TTL), f.clock.now));
                    assertFalse(
                            await(f.runtime.renewOwnerLeaseOnce()),
                            "monotonic expiry alone cannot replace a live exact lease");
                    assertEquals(1, f.store.claims);
                    f.store.exact = null;
                    assertTrue(await(f.runtime.renewOwnerLeaseOnce()));
                    assertEquals(2, f.store.claims);
                    assertNotEquals(f.original, f.runtime.currentOwnerToken());
                    assertEquals(cutoff, f.cutoff(), "new claim preserves the original T");
                }
                try (var f = new Fixture(provider, retention)) {
                    f.outage();
                    f.at(RECLAIM_AFTER);
                    f.store.exact =
                            CompletableFuture.completedFuture(
                                    new ZLinkOwnerLeaseFound(f.original, f.clock.now, f.clock.now));
                    assertTrue(
                            await(f.runtime.renewOwnerLeaseOnce()),
                            "exact expiration at StoreNow also allows claim");
                    assertEquals(2, f.store.claims);
                }
            }
        }
    }

    @RepeatedTest(100)
    void definitiveForeignTokenDiscardsButReadFailureDoesNot() {
        for (boolean provider : new boolean[] {false, true}) {
            try (var f = new Fixture(provider, true)) {
                f.outage();
                long cutoff = f.cutoff();
                f.at(RECLAIM_AFTER);
                f.store.exact =
                        CompletableFuture.failedFuture(
                                new IllegalStateException("exact read unavailable"));
                assertFalse(await(f.runtime.renewOwnerLeaseOnce()));
                assertEquals(0, f.disposed.get());
                assertEquals(1, f.store.claims);
                f.store.exact =
                        CompletableFuture.completedFuture(
                                new ZLinkOwnerLeaseFound(
                                        new ZLinkLocationOwnerToken(
                                                "owner", f.original.leaseGeneration() + 1),
                                        f.clock.now.plus(TTL),
                                        f.clock.now));
                assertFalse(await(f.runtime.renewOwnerLeaseOnce()));
                assertEquals(1, f.disposed.get());
                assertTrue(f.runtime.ownerLeaseSnapshot().outageDiscarded());
                assertEquals(cutoff, f.cutoff());
                assertEquals(
                        1, f.store.claims, "foreign token must not enter claim/conflict adoption");
            }
        }
    }

    @RepeatedTest(100)
    void claimConflictCannotAdoptAnotherIncarnationDuringEpisode() {
        for (boolean provider : new boolean[] {false, true}) {
            try (var f = new Fixture(provider, true)) {
                f.outage();
                f.at(RECLAIM_AFTER);
                f.store.exact = CompletableFuture.completedFuture(new ZLinkOwnerLeaseMissing());
                f.store.claim =
                        CompletableFuture.completedFuture(new ZLinkOwnerLeaseClaimConflict());
                f.store.onClaim =
                        () ->
                                f.store.exact =
                                        CompletableFuture.completedFuture(
                                                new ZLinkOwnerLeaseFound(
                                                        new ZLinkLocationOwnerToken(
                                                                "owner",
                                                                f.original.leaseGeneration() + 1),
                                                        f.clock.now.plus(TTL),
                                                        f.clock.now));
                assertFalse(await(f.runtime.renewOwnerLeaseOnce()));
                assertEquals(f.original, f.runtime.ownerLeaseSnapshot().token());
                assertEquals(1, f.disposed.get());
                assertTrue(f.runtime.ownerLeaseSnapshot().outageDiscarded());
                assertEquals(
                        2,
                        f.store.claims,
                        "one recovery attempt followed by a definitive conflict");
            }
        }
    }

    @RepeatedTest(100)
    void exactReadCannotOvertakeSuccessfulRenewalOrShutdown() {
        for (boolean provider : new boolean[] {false, true}) {
            try (var f = new Fixture(provider, true)) {
                f.outage();
                f.at(RECLAIM_AFTER);
                var exact = new CompletableFuture<ZLinkOwnerLeaseReadResult>();
                f.store.exact = exact;
                var stale = f.runtime.renewOwnerLeaseOnce();
                assertFalse(stale.toCompletableFuture().isDone());
                // A state-lane diagnostic turn completes while Store IO is pending.
                assertEquals(f.original, f.runtime.ownerLeaseSnapshot().token());
                f.store.renew =
                        CompletableFuture.completedFuture(
                                new ZLinkOwnerLeaseRenewed(f.clock.now.plus(TTL), f.clock.now));
                assertTrue(await(f.runtime.renewOwnerLeaseOnce()));
                exact.complete(new ZLinkOwnerLeaseMissing());
                assertFalse(await(stale));
                assertEquals(1, f.store.claims);
                assertEquals(f.original, f.runtime.currentOwnerToken());
                assertEquals(0, f.disposed.get());
            }
            try (var f = new Fixture(provider, true)) {
                f.outage();
                f.at(RECLAIM_AFTER);
                var exact = new CompletableFuture<ZLinkOwnerLeaseReadResult>();
                f.store.exact = exact;
                var stale = f.runtime.renewOwnerLeaseOnce();
                f.runtime.close();
                exact.complete(new ZLinkOwnerLeaseMissing());
                assertFalse(await(stale));
                assertEquals(1, f.store.claims);
            }
        }
    }

    @RepeatedTest(100)
    void exactReadAndClaimShareTheExistingRenewTimeout() {
        for (boolean provider : new boolean[] {false, true}) {
            try (var f = new Fixture(provider, true)) {
                f.outage();
                f.at(RECLAIM_AFTER);
                var exact = new CompletableFuture<ZLinkOwnerLeaseReadResult>();
                f.store.exact = exact;
                var stale = f.runtime.renewOwnerLeaseOnce();
                assertFalse(stale.toCompletableFuture().isDone());
                f.at(RECLAIM_AFTER + Duration.ofSeconds(3).toNanos());
                exact.complete(new ZLinkOwnerLeaseMissing());
                assertFalse(await(stale));
                assertEquals(
                        1,
                        f.store.claims,
                        "a completed read cannot allocate a fresh claim timeout");
                assertEquals(0, f.disposed.get());
            }
        }
    }

    @RepeatedTest(100)
    void latePreOutageResponseCannotConfirmRecoveryAndOutsideEpisodeStillClaims() {
        for (boolean provider : new boolean[] {false, true}) {
            try (var f = new Fixture(provider, true)) {
                var late = new CompletableFuture<ZLinkOwnerLeaseRenewResult>();
                f.store.renew = late;
                var pending = f.runtime.renewOwnerLeaseOnce();
                f.at(1);
                f.outage();
                long cutoff = f.cutoff();
                late.complete(new ZLinkOwnerLeaseRenewed(Instant.EPOCH.plus(TTL), Instant.EPOCH));
                assertFalse(await(pending));
                assertEquals(cutoff, f.cutoff());
                assertEquals(0, f.disposed.get());
            }
            try (var f = new Fixture(provider, false)) {
                f.store.renew = CompletableFuture.completedFuture(new ZLinkOwnerLeaseRenewStale());
                f.store.onClaim = () -> assertEquals(1, f.disposed.get(), "terminal before claim");
                assertTrue(await(f.runtime.renewOwnerLeaseOnce()));
                assertEquals(2, f.store.claims, "stale outside an episode keeps immediate claim");
                assertNull(f.runtime.ownerLeaseSnapshot().outageCutoffNanos());
            }
            try (var f = new Fixture(provider, true)) {
                f.outage();
                f.at(1);
                f.store.renew = null;
                assertTrue(await(f.runtime.renewOwnerLeaseOnce()));
                assertEquals(1, f.store.claims, "live lease resumes with the same token");
                assertEquals(f.original, f.runtime.currentOwnerToken());
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void staleOutsideEpisodePermanentlyDiscardsQueuedWorkAndTimers(
            boolean provider, boolean retention) {
        var queue = new ZLinkSerialExecutionQueue(Runnable::run, ZLinkExecutionLanePolicy.spot());
        var timer = ZLinkSerialExecutionQueue.spotTimer(Runnable::run, queue);
        try (var f = new Fixture(provider, retention)) {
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
                    f.runtime.execution(
                            () -> false,
                            () -> {
                                queue.discardApplications();
                                timer.discardApplications();
                                disposed.incrementAndGet();
                            });
            await(execution.ready());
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
            f.runtime.setOwnerLeaseRecoveryListener(
                    admissionWasOpen -> {
                        assertFalse(admissionWasOpen);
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
                        assertNull(f.runtime.ownerLeaseSnapshot().outageCutoffNanos());
                    };
            f.at(RECLAIM_AFTER);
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
            await(execution.ready());
            assertStale(queue.enqueue(callback, null));
            assertEquals(0, called.get());
            assertEquals(1, disposed.get());
            var fresh = f.runtime.execution(() -> true, () -> {});
            await(fresh.ready());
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

    @RepeatTest(100)
    void fiveThousandRetainedExecutionsHaveConstantChecksAndSingleCollection() {
        for (boolean provider : new boolean[] {false, true}) {
            try (var f = new Fixture(provider, true)) {
                for (int i = 1; i < 5000; i++)
                    await(
                            f.runtime
                                    .execution(
                                            () -> {
                                                f.collected.incrementAndGet();
                                                return true;
                                            },
                                            f.disposed::incrementAndGet)
                                    .ready());
                long reads = f.clockReads.get();
                for (int i = 0; i < 5000; i++) f.execution.check(true);
                assertEquals(reads, f.clockReads.get(), "ordinary execution uses no clock");
                assertEquals(0, f.collected.get());
                f.outage();
                assertEquals(5000, f.collected.get(), "one visit per collected execution");
                f.at(Duration.ofSeconds(25).toNanos());
                reads = f.clockReads.get();
                for (int i = 0; i < 5000; i++) f.execution.check(true);
                assertEquals(
                        reads + 10000,
                        f.clockReads.get(),
                        "two local deadline reads per retained check");
                assertEquals(
                        5000, f.collected.get(), "execution checks do not enumerate other owners");
                assertFalse(await(f.runtime.renewOwnerLeaseOnce()));
                assertEquals(
                        5000, f.collected.get(), "reclaim exclusion does not recollect owners");
                assertEquals(1, f.store.claims);
                assertEquals(
                        0, f.store.reads, "reclaim before local expiration submits no exact read");
            }
        }
    }

    /** The caller of a request to a lost object gets NOT_FOUND, here or from the wire. */
    private static void assertNotFound(CompletionStage<?> request) throws Exception {
        Throwable failure = get(request.handle((reply, lost) -> lost));
        while ((failure instanceof CompletionException || failure instanceof ExecutionException)
                && failure.getCause() != null) failure = failure.getCause();
        assertEquals(
                ZLinkFrameworkErrorKind.NOT_FOUND,
                assertInstanceOf(ZLinkFrameworkException.class, failure).kind());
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
    void cutoffAndDefinitiveLossEndPendingAndResumedWorkWithStaleRoute() {
        for (boolean provider : new boolean[] {false, true}) {
            for (boolean cutoff : new boolean[] {false, true}) {
                try (var f = new Fixture(provider, true)) {
                    var queue =
                            new ZLinkSerialExecutionQueue(
                                    Runnable::run, ZLinkExecutionLanePolicy.spot());
                    var timer = ZLinkSerialExecutionQueue.spotTimer(Runnable::run, queue);
                    var execution =
                            f.runtime.execution(
                                    () -> true,
                                    () -> {
                                        queue.discardApplications();
                                        timer.discardApplications();
                                    });
                    await(execution.ready());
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
                    f.outage();
                    if (cutoff) {
                        f.at(f.cutoff());
                        for (var task : java.util.List.copyOf(f.scheduler.tasks))
                            if (!task.isCancelled()
                                    && task.getDelay(TimeUnit.NANOSECONDS)
                                            > Duration.ofSeconds(5).toNanos()) task.run();
                    } else execution.discard();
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
                try (var f = new Fixture(provider, true)) {
                    var queue =
                            new ZLinkSerialExecutionQueue(
                                    Runnable::run, ZLinkExecutionLanePolicy.spotReturningGate());
                    var execution =
                            f.runtime.execution(() -> true, () -> queue.discardApplications());
                    await(execution.ready());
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
                    f.outage();
                    if (cutoff) {
                        f.at(f.cutoff());
                        for (var task : java.util.List.copyOf(f.scheduler.tasks))
                            if (!task.isCancelled()
                                    && task.getDelay(TimeUnit.NANOSECONDS)
                                            > Duration.ofSeconds(5).toNanos()) task.run();
                    } else execution.discard();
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
            try (var f = new Fixture(provider, true)) {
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
