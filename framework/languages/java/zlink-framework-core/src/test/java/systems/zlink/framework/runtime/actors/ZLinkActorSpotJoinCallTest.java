package systems.zlink.framework.runtime.actors;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ZlinkRequestException;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.actors.ZLinkActorJoinCompletion;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.locations.ZLinkLocationOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.execution.ZLinkHandlerTurn;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.spots.SpotTransportAddress;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;
import systems.zlink.framework.spots.ZLinkSpotActorJoinResult;
import systems.zlink.framework.spots.ZLinkSpotKind;
import systems.zlink.framework.streams.ZLinkStreamCodec;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.LongSupplier;

final class ZLinkActorSpotJoinCallTest {
    @Test
    void deadlineSaturationDoesNotTreatNegativeNanoTimeAsOverflow() {
        assertEquals(
                Long.MIN_VALUE + 50L,
                ZLinkActorSpotJoinCall.saturatedDeadline(Long.MIN_VALUE, 50L));
        assertEquals(
                Long.MAX_VALUE, ZLinkActorSpotJoinCall.saturatedDeadline(Long.MAX_VALUE - 1L, 2L));
    }

    @Test
    void notConnectedRoutedJoinSubmitRejectCompletesUnavailable() {
        assertEquals(
                ZLinkFrameworkErrorKind.UNAVAILABLE,
                ZLinkActorSpotJoinCall.completionFailureKind(
                        new CompletionException(
                                new ZlinkRequestException(RequestResult.NOT_CONNECTED, 109))));
        assertEquals(
                ZLinkFrameworkErrorKind.UNAVAILABLE,
                ZLinkActorSpotJoinCall.completionFailureKind(
                        new ZlinkSubmitException(SubmitResult.NOT_CONNECTED, 109)));
        assertEquals(
                ZLinkFrameworkErrorKind.INTERNAL_FAILURE,
                ZLinkActorSpotJoinCall.completionFailureKind(
                        new IllegalStateException("unclassified join failure")));
    }

    /**
     * The Join barrier of an idle Actor starts while the handler that deferred the Join still runs,
     * so the Join starts and ends outside the Actor's turn. The callback still runs in that turn
     * (handler turn §2).
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    @Timeout(value = 30, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void onJoinCompletedRunsInTheActorTurnWhenTheJoinEndsOutsideIt(boolean accepted)
            throws Exception {
        var node = RoutingId.from("node-a");
        var laneExecutor = new LaneExecutor();
        var outside = Executors.newSingleThreadExecutor();
        try {
            var actors = actorRuntime(node, laneExecutor);
            var actor =
                    (JoiningActor)
                            await(actors.getOrCreateLocalActor("actor-1", JoiningActor.class))
                                    .orElseThrow();
            var ref =
                    ZLinkActorRuntime.toPublicActorRef(actors.currentRef(actor), actors.meshName());
            var actorQueue = await(actors.dispatches.relocationLaneAsync("actor-1"));
            var joinStartedIn = new CompletableFuture<Optional<ZLinkHandlerTurn>>();
            var outcome = new CompletableFuture<ZLinkSpotActorJoinResult>();
            actors.setLocalActorJoiner(
                    (joining, spotId, request, deadline) -> {
                        joinStartedIn.complete(
                                Optional.ofNullable(ZLinkSpotCloseCallAccess.currentHandlerTurn()));
                        return outcome;
                    });
            var completedIn = new CompletableFuture<Optional<ZLinkHandlerTurn>>();
            var completed = new CompletableFuture<ZLinkActorJoinCompletion>();
            var destroyed = new CompletableFuture<Boolean>();
            actor.onCompleted =
                    completion -> {
                        completedIn.complete(
                                Optional.ofNullable(ZLinkSpotCloseCallAccess.currentHandlerTurn()));
                        completed.complete(completion);
                        // The callback awaits both destroy calls inside the turn that they need.
                        return actors.destroyFromEntrySpot(node, actor)
                                .thenCompose(ignored -> actors.destroy(ref))
                                .thenAccept(destroyed::complete);
                    };

            // The task that ran the creation of the Actor can still take the next queue item. The
            // barrier gets a task of its own only after that task has ended.
            await(CompletableFuture.runAsync(() -> {}, laneExecutor));
            var handlerEnds = new CompletableFuture<Void>();
            var barrierStarted = laneExecutor.nextTask();
            ZLinkDeferredActorJoinHandlerScope.run(
                    actors,
                    "actor-1"::equals,
                    () -> {
                        joinCall(actor, node).defer();
                        return handlerEnds;
                    });
            await(barrierStarted);
            handlerEnds.complete(null);
            assertEquals(
                    Optional.empty(), await(joinStartedIn), "the Join starts outside the turn");
            outside.execute(
                    () -> {
                        if (accepted) outcome.complete(ZLinkSpotActorJoinResult.accept());
                        else outcome.completeExceptionally(new IllegalStateException("join"));
                    });

            var turn = await(completedIn);
            assertTrue(turn.isPresent(), "the callback runs in a live turn");
            assertTrue(turn.orElseThrow().belongsTo(actorQueue), "the turn of this Actor");
            Class<? extends ZLinkActorJoinCompletion> result =
                    accepted
                            ? ZLinkActorJoinCompletion.Accepted.class
                            : ZLinkActorJoinCompletion.Failed.class;
            assertInstanceOf(result, await(completed));
            assertTrue(await(destroyed));
            await(actors.dispatches.awaitTeardown("actor-1"));
            assertTrue(actors.localActor("actor-1").isEmpty());
        } finally {
            outside.shutdownNow();
            laneExecutor.shutdownNow();
        }
    }

    @Test
    void deferredJoinDeliversOneCompletionInMailboxOrder() throws Exception {
        var reads = new AtomicInteger();
        verifyDeferredCompletion(
                () -> {
                    if (reads.incrementAndGet() == 3) throw new IllegalStateException("clock");
                    return 0L;
                },
                ZLinkFrameworkErrorKind.INTERNAL_FAILURE);
    }

    @ParameterizedTest
    @ValueSource(ints = {3, 4})
    void deferredJoinUsesTheRegistrationDeadline(int deadlineRead) throws Exception {
        var reads = new AtomicInteger();
        // Registration, activation, admission and predecessor completion read the same clock.
        verifyDeferredCompletion(
                () -> reads.incrementAndGet() >= deadlineRead ? TimeUnit.SECONDS.toNanos(10) : 0L,
                ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED);
    }

    private static void verifyDeferredCompletion(
            LongSupplier clock, ZLinkFrameworkErrorKind expected) throws Exception {
        var node = RoutingId.from("node-a");
        var laneExecutor = new LaneExecutor();
        try {
            var actors = actorRuntime(node, laneExecutor, clock);
            var actor =
                    (JoiningActor)
                            await(actors.getOrCreateLocalActor("actor-1", JoiningActor.class))
                                    .orElseThrow();
            var completions = new LinkedBlockingQueue<ZLinkActorJoinCompletion>();
            actor.onCompleted =
                    completion -> {
                        completions.add(completion);
                        return CompletableFuture.completedFuture(null);
                    };
            await(
                    ZLinkDeferredActorJoinHandlerScope.run(
                            actors,
                            "actor-1"::equals,
                            () -> {
                                joinCall(actor, node).defer();
                                return CompletableFuture.completedFuture(null);
                            }));
            var turn = await(actors.dispatches.prepareAsync("actor-1"));
            await(
                    actors.dispatches.enqueue(
                            turn,
                            () -> {
                                var context =
                                        (ZLinkActorRuntime.DefaultActorContext) actor.context();
                                Object claim = new Object();
                                assertTrue(context.tryClaimDeferredJoin(claim));
                                context.releaseDeferredJoin(claim);
                                assertEquals(1, completions.size());
                                var result =
                                        assertInstanceOf(
                                                ZLinkActorJoinCompletion.Failed.class,
                                                completions.remove());
                                assertEquals(expected, result.kind());
                                return CompletableFuture.completedFuture(null);
                            }));
            assertTrue(completions.isEmpty());
        } finally {
            laneExecutor.shutdownNow();
        }
    }

    private static ZLinkActorSpotJoinCall joinCall(ZLinkActor actor, RoutingId node) {
        var context = (ZLinkActorRuntime.DefaultActorContext) actor.context();
        Function<Duration, CompletionStage<SpotTransportAddress>> target =
                remaining ->
                        CompletableFuture.completedFuture(
                                new SpotTransportAddress(
                                        "channel", node, "room", 1L, ZLinkSpotKind.USER));
        return new ZLinkActorSpotJoinCall(
                context,
                target,
                ZLinkActorSpotJoinCall.Request.empty(),
                Duration.ofSeconds(10),
                context.spotJoinServices(),
                false);
    }

    private static ZLinkActorRuntime actorRuntime(RoutingId node, LaneExecutor laneExecutor) {
        return actorRuntime(node, laneExecutor, System::nanoTime);
    }

    private static ZLinkActorRuntime actorRuntime(
            RoutingId node, LaneExecutor laneExecutor, LongSupplier clock) {
        var type = ZLinkInternalSpotNode.class;
        var spotNode =
                type.cast(
                        Proxy.newProxyInstance(
                                type.getClassLoader(),
                                new Class<?>[] {type},
                                (proxy, method, arguments) ->
                                        switch (method.getName()) {
                                            case "routingId" -> node;
                                            case "createActor" -> {
                                                ((Message) arguments[1]).close();
                                                yield new ZLinkBackendActorRef(
                                                        node, (String) arguments[0], 1);
                                            }
                                            case "destroyActor" ->
                                                    CompletableFuture.completedFuture(null);
                                            case "boundSessionRoute" -> Optional.empty();
                                            default -> {
                                                var result = method.getReturnType();
                                                if (result == boolean.class) yield false;
                                                yield result == long.class ? 0L : null;
                                            }
                                        }));
        return new ZLinkActorRuntime(
                spotNode,
                Map.of("joining", JoiningActorFactory.class),
                Map.of(),
                Duration.ofSeconds(5),
                Duration.ofSeconds(5),
                new ZLinkLocationOptions(),
                new ZLinkJsonMessageSerializer(),
                ZLinkHandlerActivator.reflection(),
                ZLinkStreamCodec.JSON,
                (object, key) -> (admitted, release) -> CompletableFuture.completedFuture(null),
                laneExecutor,
                clock);
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(10, TimeUnit.SECONDS);
    }

    /** Runs the Actor queue and tells when the next task handed to it has run. */
    private static final class LaneExecutor extends ThreadPoolExecutor {
        private volatile CompletableFuture<Void> next;

        LaneExecutor() {
            super(1, 1, 0, TimeUnit.SECONDS, new LinkedBlockingQueue<>());
        }

        CompletableFuture<Void> nextTask() {
            return next = new CompletableFuture<>();
        }

        @Override
        public void execute(Runnable task) {
            var ran = next;
            super.execute(
                    () -> {
                        task.run();
                        if (ran != null) ran.complete(null);
                    });
        }
    }

    public static final class JoiningActor implements ZLinkActor {
        private final ZLinkActorContext context;
        private volatile Function<ZLinkActorJoinCompletion, CompletionStage<Void>> onCompleted;

        JoiningActor(ZLinkActorContext context) {
            this.context = context;
        }

        @Override
        public ZLinkActorContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onJoinCompleted(ZLinkActorJoinCompletion completion) {
            return onCompleted.apply(completion);
        }
    }

    public static final class JoiningActorFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new JoiningActor(context));
        }
    }
}
