package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.*;

import static systems.zlink.framework.runtime.spots.ZLinkRemoteSpotRequestFixture.intercept;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.ActorRef;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorCallbackCancellation;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.actors.ZLinkActorManager;
import systems.zlink.framework.actors.ZLinkSessionBindingIdentity;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntimeTestAccess;
import systems.zlink.framework.runtime.actors.ZLinkSessionDisconnected;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.execution.ZLinkHandlerTurn;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityDelete;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityExpectation;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMutation;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReservationRequest;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkRegisteredLocationStores;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotActorRequestHandler;
import systems.zlink.framework.spots.ZLinkEntrySpotActorSendHandler;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotSubscriptionHandler;
import systems.zlink.framework.spots.ZLinkSpotTimerHandler;
import systems.zlink.framework.spots.ZLinkTimerTick;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.Stream;

/** Actor destroy called in a handler turn (Actor model §6.5 and §6.8, handler turn §2). */
@Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
final class ZLinkActorDestroyTurnContractTest {
    private static final String TARGET = "turn-target";
    private static final String OTHER = "turn-other";
    private static final String ACTOR_TYPE = "player";
    private static final String MESH = "destroy-turn";
    private static final String CHANNEL = "turns";
    private static final String TOPIC = "run";

    // The work that the next callback of the selected place runs inside its turn.
    private static final AtomicReference<Supplier<CompletionStage<Void>>> WORK =
            new AtomicReference<>();
    private static volatile CompletableFuture<Void> targetDisconnected;

    static Stream<Arguments> entrySpotTurnsAndCalls() {
        return Arrays.stream(Turn.values())
                .filter(turn -> turn != Turn.ACTOR_HANDLER)
                .flatMap(
                        turn ->
                                Arrays.stream(DestroyCall.values())
                                        .map(call -> Arguments.of(turn, call)));
    }

    static Stream<Arguments> allTurnsAndCalls() {
        return Arrays.stream(Turn.values())
                .flatMap(
                        turn ->
                                Arrays.stream(DestroyCall.values())
                                        .map(call -> Arguments.of(turn, call)));
    }

    static Stream<Arguments> createKindsAndCalls() {
        return Stream.of(false, true)
                .flatMap(
                        getOrCreate ->
                                Arrays.stream(DestroyCall.values())
                                        .map(call -> Arguments.of(getOrCreate, call)));
    }

    @ParameterizedTest
    @MethodSource("entrySpotTurnsAndCalls")
    void destroyInAnEntrySpotTurnReturnsBeforeTheDisconnectCallbackOfThatActor(
            Turn turn, DestroyCall call) throws Exception {
        try (var host = new Host()) {
            var returned = new CompletableFuture<Object>();
            var endTurn = new CompletableFuture<Void>();
            turn.run(
                    host,
                    () -> {
                        host.disconnect(host.target);
                        return report(call.destroy(host), returned).thenCompose(value -> endTurn);
                    });
            CompletableFuture<Void> terminal;
            try {
                await(returned);
                assertFalse(targetDisconnected.isDone(), "the callback waits for the Spot gate");
                terminal = host.teardown();
                assertFalse(terminal.isDone());
            } finally {
                endTurn.complete(null);
            }
            await(targetDisconnected);
            await(terminal);
            assertTrue(await(host.manager.find(TARGET)).isEmpty());
        }
    }

    @Test
    void entrySpotClosingTurn() throws Exception {
        try (var host = new Host()) {
            var returned = new CompletableFuture<Object>();
            var endTurn = new CompletableFuture<Void>();
            WORK.set(
                    () ->
                            report(host.entry.destroyActor(host.target), returned)
                                    .thenCompose(value -> endTurn));
            var closing =
                    host.spots
                            .entrySpotActivationFor(host.entry.spotId())
                            .closingStage(java.time.Instant.now().plusSeconds(30));
            try {
                await(returned);
                assertTrue(host.store.targetRecord().actorClosing());
                await(
                        host.targetQueues()
                                .executeActorLifecycle(
                                        TARGET, () -> CompletableFuture.completedFuture(null)));
                assertFalse(host.store.deleteReached.isDone());
            } finally {
                endTurn.complete(null);
            }
            await(closing);
            await(host.store.deleteReached);
        }
    }

    @ParameterizedTest
    @MethodSource("entrySpotTurnsAndCalls")
    void theRestOfTheDestroyStartsAfterTheTurnThatStartedIt(Turn turn, DestroyCall call)
            throws Exception {
        try (var host = new Host()) {
            var returned = new CompletableFuture<Object>();
            var endTurn = new CompletableFuture<Void>();
            turn.run(
                    host, () -> report(call.destroy(host), returned).thenCompose(value -> endTurn));
            try {
                await(returned);
                assertTrue(host.store.targetRecord().actorClosing());
                // The teardown is a lifecycle item of the Actor queue. An item that is queued now
                // runs after a teardown that was already queued.
                await(
                        host.targetQueues()
                                .executeActorLifecycle(
                                        TARGET, () -> CompletableFuture.completedFuture(null)));
                assertFalse(host.store.deleteReached.isDone(), "the turn has not ended");
            } finally {
                endTurn.complete(null);
            }
            await(host.store.deleteReached);
        }
    }

    @ParameterizedTest
    @EnumSource(DestroyCall.class)
    void destroyThatJoinsInATurnReturnsOnClosingAndDoesNotDelayTheRest(DestroyCall call)
            throws Exception {
        try (var host = new Host()) {
            var closing = host.store.holdClosing();
            var deletion = host.store.holdDelete();
            var joined = new CompletableFuture<Void>();
            var returned = new CompletableFuture<Object>();
            var endTurn = new CompletableFuture<Void>();
            var started = host.manager.destroy(host.targetRef).toCompletableFuture();
            try {
                await(host.store.closingReached);
                host.store.holdTargetReads();
                Turn.SPOT_HANDLER.run(
                        host,
                        () -> {
                            var destroy = report(call.destroy(host), returned);
                            joined.complete(null);
                            return destroy.thenCompose(value -> endTurn);
                        });
                await(joined);
                host.deliverTargetReads();
                assertFalse(returned.isDone(), "the Closing CAS has not completed");
                closing.complete(null);
                await(returned);
                assertTrue(await(started));
                var terminal = host.teardown();
                assertFalse(terminal.isDone(), "the destroy has not ended");
                deletion.complete(null);
                await(terminal); // The joining turn has not ended.
                assertEquals(1, host.store.closingWrites.get(), "both calls share one Closing CAS");
            } finally {
                closing.complete(null);
                deletion.complete(null);
                endTurn.complete(null);
            }
        }
    }

    @ParameterizedTest
    @EnumSource(DestroyCall.class)
    void destroyThatJoinsInATurnGetsTheClosingFailureAndTheActorContinues(DestroyCall call)
            throws Exception {
        try (var host = new Host()) {
            var closing = host.store.holdClosing();
            var failure = new IllegalStateException("injected Actor Closing CAS failure");
            var joined = new CompletableFuture<Void>();
            var returned = new CompletableFuture<Object>();
            var started = host.manager.destroy(host.targetRef).toCompletableFuture();
            try {
                await(host.store.closingReached);
                host.store.holdTargetReads();
                Turn.SPOT_HANDLER.run(
                        host,
                        () -> {
                            var destroy = report(call.destroy(host), returned);
                            joined.complete(null);
                            return destroy.handle((value, refused) -> null);
                        });
                await(joined);
                host.deliverTargetReads();
            } finally {
                closing.completeExceptionally(failure);
            }
            assertSame(failure, rootCause(failureOf(returned)));
            assertSame(failure, rootCause(failureOf(started)));
            assertEquals(1, host.store.closingWrites.get(), "both calls share one Closing CAS");
            assertEquals(
                    host.targetRef.objectGeneration(),
                    await(
                            host.runtime
                                    .actorClient()
                                    .requestToActor(TARGET, new ReadGeneration())
                                    .submit(Long.class)));
        }
    }

    @ParameterizedTest
    @MethodSource("createKindsAndCalls")
    void createAttachedToTheDestroyIsRejectedBeforeTheStore(boolean getOrCreate, DestroyCall call)
            throws Exception {
        try (var host = new Host()) {
            var closing = host.store.holdClosing();
            var attached = new CompletableFuture<Void>();
            var rejected = new CompletableFuture<Object>();
            var storeCalls = new AtomicInteger(-1);
            Turn.SPOT_HANDLER.run(
                    host,
                    () -> {
                        var created =
                                call.destroy(host)
                                        .thenCompose(
                                                value -> {
                                                    host.store.targetCalls.set(0);
                                                    return host.create(getOrCreate);
                                                })
                                        .whenComplete(
                                                (value, failure) ->
                                                        storeCalls.set(
                                                                host.store.targetCalls.get()));
                        attached.complete(null);
                        return report(created, rejected).handle((value, failure) -> null);
                    });
            await(attached);
            closing.complete(null);

            assertDestroyedInThisTurn(getOrCreate, failureOf(rejected));
            assertEquals(0, storeCalls.get());
            // The turn has ended, so the ActorId can be created again.
            assertTrue(
                    assertInstanceOf(ZLinkActorCreateResult.Created.class, await(host.create(true)))
                                    .actor()
                                    .objectGeneration()
                            > host.targetRef.objectGeneration());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void createInATurnThatJoinedTheDestroyIsRejected(boolean getOrCreate) throws Exception {
        try (var host = new Host()) {
            var deletion = host.store.holdDelete();
            var rejected = new CompletableFuture<Object>();
            var started = host.manager.destroy(host.targetRef).toCompletableFuture();
            try {
                await(host.store.deleteReached);
                Turn.SPOT_HANDLER.run(
                        host,
                        () ->
                                report(
                                                host.manager
                                                        .destroy(host.targetRef)
                                                        .thenCompose(
                                                                value -> host.create(getOrCreate)),
                                                rejected)
                                        .handle((value, failure) -> null));
                assertDestroyedInThisTurn(getOrCreate, failureOf(rejected));
                assertFalse(host.teardown().isDone());
            } finally {
                deletion.complete(null);
            }
            assertTrue(await(started));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void createBeforeTheDestroyIsAcceptedFollowsTheClosingResult(boolean closingFails)
            throws Exception {
        try (var host = new Host()) {
            var closing = host.store.holdClosing();
            var creating = new CompletableFuture<CompletableFuture<ZLinkActorCreateResult>>();
            Turn.SPOT_HANDLER.run(
                    host,
                    () -> {
                        var destroy = DestroyCall.ENTRY_CONTEXT.destroy(host);
                        var created = host.create(true).toCompletableFuture();
                        creating.complete(created);
                        return destroy.handle((value, failure) -> null)
                                .thenCompose(value -> created.handle((result, failure) -> null));
                    });
            var created = await(creating);
            assertFalse(created.isDone(), "the Closing CAS has not completed");
            if (closingFails) {
                closing.completeExceptionally(
                        new IllegalStateException("injected Actor Closing CAS failure"));
                assertEquals(
                        host.targetRef,
                        assertInstanceOf(ZLinkActorCreateResult.Existing.class, await(created))
                                .actor());
            } else {
                closing.complete(null);
                assertDestroyedInThisTurn(true, failureOf(created));
            }
        }
    }

    @Test
    void getOrCreateInATurnThatDidNotDestroyWaitsForTheNextIncarnation() throws Exception {
        try (var host = new Host()) {
            var deletion = host.store.holdDelete();
            var creating = new CompletableFuture<CompletableFuture<ZLinkActorCreateResult>>();
            var started = host.manager.destroy(host.targetRef).toCompletableFuture();
            try {
                await(host.store.deleteReached);
                Turn.SPOT_HANDLER.run(
                        host,
                        () -> {
                            creating.complete(host.create(true).toCompletableFuture());
                            return CompletableFuture.completedFuture(null);
                        });
                var created = await(creating);
                assertThrows(TimeoutException.class, () -> created.get(100, TimeUnit.MILLISECONDS));
            } finally {
                deletion.complete(null);
            }
            assertTrue(await(started));
            assertInstanceOf(ZLinkActorCreateResult.Created.class, await(await(creating)));
        }
    }

    @ParameterizedTest
    @EnumSource(DestroyCall.class)
    void destroyInNoTurnReturnsOnClosingAndTheRestFollowsAtOnce(DestroyCall call) throws Exception {
        try (var host = new Host()) {
            var closing = host.store.holdClosing();
            var deletion = host.store.holdDelete();
            var destroy = call.destroy(host).toCompletableFuture();
            try {
                await(host.store.closingReached);
                assertFalse(destroy.isDone(), "the Closing CAS has not completed");
                closing.complete(null);
                await(destroy);
                assertTrue(host.store.targetRecord().actorClosing());
                await(host.store.deleteReached);
                // A call that joins after the Closing CAS returns too.
                await(call.destroy(host));
                assertFalse(host.teardown().isDone(), "the destroy has not ended");
                assertEquals(1, host.store.closingWrites.get(), "both calls share one Closing CAS");
            } finally {
                closing.complete(null);
                deletion.complete(null);
            }
            assertInstanceOf(ZLinkActorCreateResult.Created.class, await(host.create(true)));
        }
    }

    @ParameterizedTest
    @EnumSource(DestroyCall.class)
    void failureAfterClosingIsReportedOnceAndReachesNoDestroyCall(DestroyCall call)
            throws Exception {
        var failure = new IllegalStateException("injected-actor-delete-failure");
        try (var reports = new FailureReports()) {
            var host = new Host();
            boolean destroyFailed = false;
            try {
                var deletion = host.store.holdDelete();
                await(call.destroy(host));
                var terminal = host.teardown();
                deletion.completeExceptionally(failure);
                assertSame(failure, rootCause(failureOf(terminal)));
                destroyFailed = true;

                // The destroy was accepted, so a later call returns too.
                await(call.destroy(host));
                assertTrue(host.store.targetRecord().actorClosing());
                assertTrue(await(host.manager.find(TARGET)).isEmpty());
                await(reports.first);
            } finally {
                host.store.delete.completeExceptionally(failure);
                if (destroyFailed) {
                    // The stop joins the destroy and waits for its terminal.
                    var stop = assertThrows(RuntimeException.class, host::close);
                    assertSame(failure, stop.getCause());
                } else {
                    host.close();
                }
            }
            ZLinkTelemetryTestFence.awaitIdle();
            assertEquals(1, reports.lines.size(), reports.lines::toString);
            var report = reports.lines.getFirst();
            assertTrue(report.contains("error_type=IllegalStateException"), report);
            assertTrue(report.contains(failure.getMessage()), report);
        }
    }

    @ParameterizedTest
    @EnumSource(DestroyCall.class)
    void getOrCreateAfterADestroyInTheTurnOfAnotherActorWaitsForTheNextIncarnation(DestroyCall call)
            throws Exception {
        try (var host = new Host()) {
            var created = new CompletableFuture<Object>();
            WORK.set(
                    () ->
                            report(
                                            call.destroy(host)
                                                    .thenCompose(value -> host.create(true)),
                                            created)
                                    .handle((value, failure) -> null));
            await(host.runtime.actorClient().sendToActor(OTHER, new Run(1)).submit());
            assertInstanceOf(ZLinkActorCreateResult.Created.class, await(created));
        }
    }

    @ParameterizedTest
    @EnumSource(DestroyCall.class)
    void destroyInNoTurnGetsTheClosingFailure(DestroyCall call) throws Exception {
        try (var host = new Host()) {
            var closing = host.store.holdClosing();
            var failure = new IllegalStateException("injected Actor Closing CAS failure");
            var destroy = call.destroy(host).toCompletableFuture();
            await(host.store.closingReached);
            closing.completeExceptionally(failure);
            assertSame(failure, rootCause(failureOf(destroy)));
        }
    }

    @ParameterizedTest
    @EnumSource(DestroyCall.class)
    void stopDuringADestroyWhoseClosingFailsStillEndsTheActor(DestroyCall call) throws Exception {
        try (var host = new Host()) {
            var closing = host.store.holdClosing();
            var failure = new IllegalStateException("injected Actor Closing CAS failure");
            var actors = host.spots.actorSessions().runtime();
            var destroy = call.destroy(host).toCompletableFuture();
            CompletableFuture<Void> stop;
            try {
                await(host.store.closingReached);
                stop = actors.closeAsync().toCompletableFuture();
                assertFalse(stop.isDone(), "the Closing CAS has not completed");
            } finally {
                closing.completeExceptionally(failure);
            }
            await(stop);
            assertTrue(actors.localActor(TARGET).isEmpty());
            assertSame(failure, rootCause(failureOf(destroy)));
            assertFalse(host.store.deleteReached.isDone(), "the stop does not write the authority");
        }
    }

    @ParameterizedTest
    @MethodSource("allTurnsAndCalls")
    void handlerThatAwaitsADestroyAfterAnOutsideCompletionEnds(Turn turn, DestroyCall call)
            throws Exception {
        try (var host = new Host();
                var outside = Executors.newSingleThreadExecutor()) {
            var result = new CompletableFuture<Void>();
            var attached = new CompletableFuture<Void>();
            var ended = new CompletableFuture<Void>();
            turn.run(
                    host,
                    () -> {
                        ZLinkSpotCloseCallAccess.currentHandlerTurn()
                                .ended()
                                .thenAccept(ended::complete);
                        var destroy =
                                result.thenCompose(
                                        value -> call.destroy(host).thenAccept(returned -> {}));
                        attached.complete(null);
                        return destroy;
                    });
            await(attached);
            outside.execute(() -> result.complete(null));
            await(ended);
            assertInstanceOf(ZLinkActorCreateResult.Created.class, await(host.create(true)));
        }
    }

    @ParameterizedTest
    @EnumSource(DestroyCall.class)
    void destroyAwaitedInOnSessionBoundReturns(DestroyCall call) throws Exception {
        try (var host = new Host();
                var outside = Executors.newSingleThreadExecutor()) {
            var returned = new CompletableFuture<Object>();
            var committed = new CompletableFuture<Void>();
            var committing = new CompletableFuture<Void>();
            var identity = new ZLinkSessionBindingIdentity(RoutingId.from("session"), 1, 1);
            WORK.set(() -> report(call.destroy(host), returned).thenAccept(value -> {}));
            var actors = host.spots.actorSessions().runtime();
            var bound =
                    actors.applyRemoteSessionBindingAsync(
                            null,
                            actors.currentRef(host.target),
                            binding ->
                                    binding.acceptBinding(
                                            identity,
                                            RoutingId.from("session"),
                                            applied -> {
                                                var notified =
                                                        committed
                                                                .thenCompose(
                                                                        value ->
                                                                                applied
                                                                                        .sessionBound(
                                                                                                identity,
                                                                                                Duration
                                                                                                        .ofSeconds(
                                                                                                                5)))
                                                                .thenApply(value -> true);
                                                committing.complete(null);
                                                return notified;
                                            }));
            await(committing);
            // The binding commit completes on a thread that runs no turn.
            outside.execute(() -> committed.complete(null));
            assertTrue(await(bound));
            await(returned);
            assertInstanceOf(ZLinkActorCreateResult.Created.class, await(host.create(true)));
        }
    }

    @ParameterizedTest
    @MethodSource("allTurnsAndCalls")
    void destroyInWorkThatOutlivedItsTurnIsNotACallOfThatTurn(Turn turn, DestroyCall call)
            throws Exception {
        try (var host = new Host()) {
            var left = new CompletableFuture<ZLinkSuspendInvocationContext.Snapshot>();
            var ended = new CompletableFuture<Void>();
            turn.run(
                    host,
                    () -> {
                        ZLinkSpotCloseCallAccess.currentHandlerTurn()
                                .ended()
                                .thenAccept(ended::complete);
                        left.complete(ZLinkSuspendInvocationContext.snapshot());
                        return CompletableFuture.completedFuture(null);
                    });
            var context = await(left);
            await(ended);
            var deletion = host.store.holdDelete();
            try {
                CompletionStage<?> destroy = inContext(context, () -> call.destroy(host));
                await(destroy);
                await(host.store.deleteReached);
                // A create call of the turn that destroyed the Actor would be rejected.
                var created = inContext(context, () -> host.create(true)).toCompletableFuture();
                deletion.complete(null);
                assertInstanceOf(ZLinkActorCreateResult.Created.class, await(created));
            } finally {
                deletion.complete(null);
            }
        }
    }

    private static <T> T inContext(
            ZLinkSuspendInvocationContext.Snapshot context, Supplier<T> call) {
        var outside = ZLinkSuspendInvocationContext.snapshot();
        ZLinkSuspendInvocationContext.restore(context);
        try {
            return call.get();
        } finally {
            ZLinkSuspendInvocationContext.restore(outside);
        }
    }

    @ParameterizedTest
    @EnumSource(LifecycleCall.class)
    void workAttachedToALifecycleResultRunsInTheCallingTurn(LifecycleCall call) throws Exception {
        try (var host = new Host()) {
            var calledIn = new CompletableFuture<ZLinkHandlerTurn>();
            var attachedRanIn = new CompletableFuture<ZLinkHandlerTurn>();
            var pending = new CompletableFuture<CompletableFuture<Void>>();
            Turn.SPOT_HANDLER.run(
                    host,
                    () -> {
                        var results = host.store.holdResults();
                        calledIn.complete(ZLinkSpotCloseCallAccess.currentHandlerTurn());
                        var attached =
                                call.submit(host)
                                        .thenAccept(
                                                value ->
                                                        attachedRanIn.complete(
                                                                ZLinkSpotCloseCallAccess
                                                                        .currentHandlerTurn()));
                        pending.complete(results);
                        return attached;
                    });
            await(pending).complete(null);
            assertNotNull(await(calledIn));
            assertSame(await(calledIn), await(attachedRanIn));
        }
    }

    private static void assertDestroyedInThisTurn(boolean getOrCreate, Throwable failure) {
        var rejected = ZLinkActorDestroyContractTest.frameworkFailure(failure);
        assertEquals(
                getOrCreate
                        ? ZLinkFrameworkErrorKind.INVALID_OPERATION
                        : ZLinkFrameworkErrorKind.ALREADY_EXISTS,
                rejected.kind());
        assertEquals(
                "Actor was destroyed in this turn and can be created after the turn ends: "
                        + TARGET,
                rejected.getMessage());
    }

    private static <T> CompletionStage<T> report(
            CompletionStage<T> stage, CompletableFuture<Object> result) {
        return stage.whenComplete(
                (value, failure) -> {
                    if (failure == null) result.complete(value);
                    else result.completeExceptionally(failure);
                });
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(10, TimeUnit.SECONDS);
    }

    private static Throwable failureOf(CompletableFuture<?> stage) {
        return assertThrows(ExecutionException.class, () -> await(stage)).getCause();
    }

    private static Throwable rootCause(Throwable failure) {
        var cause = failure;
        while (cause instanceof CompletionException && cause.getCause() != null) {
            cause = cause.getCause();
        }
        return cause;
    }

    private static CompletionStage<Void> runWork() {
        var work = WORK.getAndSet(null);
        return work == null ? CompletableFuture.completedFuture(null) : work.get();
    }

    /** The handler turns that call the destroy. */
    enum Turn {
        SPOT_HANDLER {
            @Override
            void start(Host host) throws Exception {
                await(host.entry.outbound().publish(CHANNEL, TOPIC, new Run(1)).submit());
            }
        },
        SPOT_TIMER {
            @Override
            void start(Host host) throws Exception {
                await(host.entry.addTimer("run", Duration.ofMillis(1), RunTimer.class, null));
            }
        },
        LIFECYCLE_CALLBACK {
            @Override
            void start(Host host) {
                host.disconnect(host.other);
            }
        },
        ACTOR_HANDLER {
            @Override
            void start(Host host) throws Exception {
                await(host.runtime.actorClient().sendToActor(TARGET, new Run(1)).submit());
            }
        };

        abstract void start(Host host) throws Exception;

        void run(Host host, Supplier<CompletionStage<Void>> work) throws Exception {
            WORK.set(work);
            start(host);
        }
    }

    enum DestroyCall {
        ENTRY_CONTEXT {
            @Override
            CompletionStage<?> destroy(Host host) {
                return host.entry.destroyActor(host.target);
            }
        },
        ACTOR_MANAGER {
            @Override
            CompletionStage<?> destroy(Host host) {
                return host.manager.destroy(host.targetRef);
            }
        };

        abstract CompletionStage<?> destroy(Host host);
    }

    enum LifecycleCall {
        FIND {
            @Override
            CompletionStage<?> submit(Host host) {
                return host.manager.find(TARGET);
            }
        },
        FIND_SPOT {
            @Override
            CompletionStage<?> submit(Host host) {
                return host.manager.findSpot(TARGET);
            }
        },
        GET_OR_CREATE {
            @Override
            CompletionStage<?> submit(Host host) {
                return host.create(true);
            }
        },
        MANAGER_DESTROY {
            @Override
            CompletionStage<?> submit(Host host) {
                return DestroyCall.ACTOR_MANAGER.destroy(host);
            }
        },
        CONTEXT_DESTROY {
            @Override
            CompletionStage<?> submit(Host host) {
                return DestroyCall.ENTRY_CONTEXT.destroy(host);
            }
        };

        abstract CompletionStage<?> submit(Host host);
    }

    /** One Host with an Entry Spot that owns the target Actor and another Actor. */
    private static final class Host implements AutoCloseable {
        final Store store = new Store();
        final ZLinkFrameworkRuntime runtime;
        final ZLinkSpotRuntime spots;
        final ZLinkActorManager manager;
        final ActorRef targetRef;
        final Player target;
        final Player other;
        final ZLinkEntrySpotContext entry;

        Host() throws Exception {
            WORK.set(null);
            targetDisconnected = new CompletableFuture<>();
            var options = new DefaultZLinkFrameworkOptions();
            options.addLocationStore(store.locations);
            var node =
                    options.addRouteMesh(MESH)
                            .listen("inproc://" + MESH + "-" + System.nanoTime())
                            .setActorCapacity(2);
            node.channelName(CHANNEL).server();
            var objects = node.objects().server();
            objects.addEntrySpot(Lobby.class);
            objects.addActorFactory(
                    ACTOR_TYPE,
                    Player.class,
                    Factory.class,
                    factory -> factory.disableRelocation());
            runtime =
                    ZLinkFrameworkRuntimeTestAccess.startHostWithConstruction(
                            options,
                            new ZLinkJavaBackendAdapterFactory(),
                            ZLinkHandlerActivator.reflection(),
                            null,
                            new ZLinkFrameworkRuntimeTestAccess.Construction()
                                    .locationStores(
                                            ZLinkRegisteredLocationStores.fromUnified(
                                                    store.repository)));
            try {
                await(ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime));
                assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)));
                spots = ZLinkFrameworkRuntimeTestAccess.spots(runtime);
                manager = runtime.actorManager();
                targetRef = createActor(TARGET);
                createActor(OTHER);
                target = localActor(TARGET);
                other = localActor(OTHER);
                entry = ((Lobby) spots.localActorSpotSurface(target)).context();
            } catch (Exception | Error failure) {
                runtime.close();
                throw failure;
            }
        }

        private ActorRef createActor(String actorId) throws Exception {
            return assertInstanceOf(
                            ZLinkActorCreateResult.Created.class,
                            await(manager.create(actorId, ACTOR_TYPE).submit()))
                    .actor();
        }

        private Player localActor(String actorId) {
            return (Player) spots.actorSessions().localActor(actorId).orElseThrow();
        }

        CompletionStage<ZLinkActorCreateResult> create(boolean getOrCreate) {
            return getOrCreate
                    ? manager.getOrCreate(TARGET, ACTOR_TYPE).submit()
                    : manager.create(TARGET, ACTOR_TYPE).submit();
        }

        /** The end of the target's running destroy. */
        CompletableFuture<Void> teardown() {
            return ZLinkActorRuntimeTestAccess.awaitTeardown(
                            spots.actorSessions().runtime(), TARGET)
                    .toCompletableFuture();
        }

        /**
         * Delivers the held reads of the target's record. A destroy call that waited for one has
         * joined the running destroy, or started its own, when this returns.
         */
        void deliverTargetReads() throws Exception {
            for (var read : store.heldReads) await(read);
            store.targetReads.complete(null);
            await(
                    ZLinkActorRuntimeTestAccess.dispatchLane(spots.actorSessions().runtime())
                            .runAsync(() -> null));
        }

        void disconnect(Player actor) {
            spots.actorSessions()
                    .runtime()
                    .notifyDisconnected(
                            actor, new ZLinkSessionDisconnected(RoutingId.from("session"), 1, 1));
        }

        ZLinkSpotSerialExecutor targetQueues() {
            return (ZLinkSpotSerialExecutor)
                    ((DefaultEntrySpotContext) entry).actorDispatchTarget();
        }

        @Override
        public void close() {
            store.targetReads.complete(null);
            runtime.close();
        }
    }

    /** The dispatch error records that name the target Actor. */
    private static final class FailureReports extends Handler implements AutoCloseable {
        final List<String> lines = new CopyOnWriteArrayList<>();
        final CompletableFuture<Void> first = new CompletableFuture<>();
        private final Logger logger = Logger.getLogger(ZLinkMessageFlowTracer.class.getName());

        FailureReports() {
            ZLinkTelemetryTestFence.awaitIdle();
            logger.addHandler(this);
        }

        @Override
        public void publish(LogRecord record) {
            String line = record.getMessage();
            if (line != null
                    && line.contains("event_id=zlink.dispatch_error")
                    && line.contains("actor=" + TARGET)) {
                lines.add(line);
                first.complete(null);
            }
        }

        @Override
        public void flush() {}

        @Override
        public void close() {
            logger.removeHandler(this);
        }
    }

    /** The Location Store of the Host, with a hold on each step of the target's destroy. */
    private static final class Store {
        final ZLinkInMemoryLocationRepository locations = new ZLinkInMemoryLocationRepository();
        final CompletableFuture<Void> closingReached = new CompletableFuture<>();
        final AtomicInteger closingWrites = new AtomicInteger();
        final CompletableFuture<Void> deleteReached = new CompletableFuture<>();
        final AtomicInteger targetCalls = new AtomicInteger();
        private final String targetKey = ZLinkAuthorityKeyCodec.actor(TARGET);
        private final ZLinkLocationRepository provider =
                new ZLinkProviderLocationRepository(locations);
        final ZLinkLocationRepository repository = observed(held(provider));
        private volatile CompletableFuture<Void> closing = CompletableFuture.completedFuture(null);
        private volatile CompletableFuture<Void> delete = CompletableFuture.completedFuture(null);
        private volatile CompletableFuture<Void> results = CompletableFuture.completedFuture(null);
        private final Queue<CompletionStage<?>> heldReads = new ConcurrentLinkedQueue<>();
        private volatile CompletableFuture<Void> targetReads =
                CompletableFuture.completedFuture(null);

        CompletableFuture<Void> holdClosing() {
            return closing = new CompletableFuture<>();
        }

        CompletableFuture<Void> holdDelete() {
            return delete = new CompletableFuture<>();
        }

        /** Holds the result of each read of the target's record. */
        void holdTargetReads() {
            targetReads = new CompletableFuture<>();
        }

        /** Holds the result of every store operation. */
        CompletableFuture<Void> holdResults() {
            return results = new CompletableFuture<>();
        }

        ZLinkAuthoritySnapshot targetRecord() throws Exception {
            return assertInstanceOf(
                    ZLinkAuthoritySnapshot.class, await(provider.read(targetKey, () -> false)));
        }

        private ZLinkLocationRepository held(ZLinkLocationRepository delegate) {
            return intercept(
                    delegate,
                    "compareExchange",
                    args -> {
                        if (!targetKey.equals(args[0])) return null;
                        var mutation = (ZLinkAuthorityMutation) args[2];
                        CompletableFuture<Void> proceed;
                        if (mutation instanceof ZLinkAuthorityDelete) {
                            deleteReached.complete(null);
                            proceed = delete;
                        } else if (ZLinkActorDestroyContractTest.isClosingPut(mutation)) {
                            closingWrites.incrementAndGet();
                            closingReached.complete(null);
                            proceed = closing;
                        } else {
                            return null;
                        }
                        return proceed.thenCompose(
                                ignored ->
                                        delegate.compareExchange(
                                                targetKey,
                                                (ZLinkAuthorityExpectation) args[1],
                                                mutation,
                                                (ZLinkStoreCancellation) args[3]));
                    });
        }

        private ZLinkLocationRepository observed(ZLinkLocationRepository delegate) {
            var type = ZLinkLocationRepository.class;
            return type.cast(
                    Proxy.newProxyInstance(
                            type.getClassLoader(),
                            new Class<?>[] {type},
                            (proxy, method, args) -> {
                                if (args != null && namesTarget(args[0])) {
                                    targetCalls.incrementAndGet();
                                }
                                Object result;
                                try {
                                    result = method.invoke(delegate, args);
                                } catch (InvocationTargetException failure) {
                                    throw failure.getCause();
                                }
                                if (!(result instanceof CompletionStage<?> stage)) return result;
                                if (method.getName().equals("read") && targetKey.equals(args[0])) {
                                    if (!targetReads.isDone()) heldReads.add(stage);
                                    stage = after(targetReads, stage);
                                }
                                return after(results, stage);
                            }));
        }

        private static <T> CompletionStage<T> after(
                CompletableFuture<Void> hold, CompletionStage<T> stage) {
            return hold.isDone() ? stage : hold.thenCompose(ignored -> stage);
        }

        private boolean namesTarget(Object argument) {
            return targetKey.equals(argument)
                    || argument instanceof ZLinkObjectReservationRequest request
                            && targetKey.equals(request.authorityKey());
        }
    }

    public record Run(int value) {}

    public record ReadGeneration() {}

    public record Player(ZLinkActorContext context) implements ZLinkActor {
        @Override
        public CompletionStage<Void> onSessionBound(
                ZLinkSessionBindingIdentity incoming, ZLinkActorCallbackCancellation cancellation) {
            return runWork();
        }
    }

    public static final class Factory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new Player(context));
        }
    }

    public record Lobby(ZLinkEntrySpotContext context) implements ZLinkEntrySpot<Player> {
        @Override
        public CompletionStage<Void> onInitialize() {
            assertNotNull(
                    systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                            .currentSerialExecutionTurn());
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onClosing() {
            return runWork();
        }

        @Override
        public void configure() {
            context.handlers().addSubscribe(RunHandler.class, CHANNEL, TOPIC);
            context.handlers().addHandler(RunActorHandler.class);
            context.handlers().addHandler(ReadGenerationHandler.class);
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onDisconnectActor(Player actor) {
            if (OTHER.equals(actor.context().actorId())) return runWork();
            targetDisconnected.complete(null);
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class RunHandler implements ZLinkSpotSubscriptionHandler<Lobby, Run> {
        @Override
        public CompletionStage<Void> handle(Lobby spot, Run message) {
            return runWork();
        }
    }

    public static final class RunTimer implements ZLinkSpotTimerHandler<ZLinkSpot<?>> {
        @Override
        public CompletionStage<Void> handle(ZLinkSpot<?> spot, ZLinkTimerTick tick) {
            return runWork();
        }
    }

    public static final class RunActorHandler
            implements ZLinkEntrySpotActorSendHandler<Lobby, Player, Run> {
        @Override
        public CompletionStage<Void> handle(
                Lobby spot, Player actor, ZLinkMessageContext context, Run message) {
            return runWork();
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
}
