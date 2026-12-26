package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.configuration.ZLinkSpotRelocationCoordinationMode;
import systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.execution.ZLinkExecutionLanePolicy;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.handlers.ZLinkPacket;
import systems.zlink.framework.handlers.ZLinkSpotSubscription;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpot;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotDispatchEvent;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotDispatchInfo;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendTopicMessage;
import systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls;
import systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkSpotRelocationReadyCompletion;
import systems.zlink.framework.spots.ZLinkSpotRequestHandler;
import systems.zlink.framework.spots.ZLinkSpotSubscriptionHandler;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;

final class ZLinkSpotSubscriptionTurnTest {
    private static final String MESH = "sub-turn";
    private static final String CHANNEL = "sub-turn-events";
    private static final String TOPIC = "rounds";
    private static final String PACKET = "TurnStep";
    private static final String PING_PACKET = "TurnPing";
    private static final String STABLE_TYPE = "turn-room";
    private static final long WAIT_SECONDS = 5;

    @ZLinkPacket(PACKET)
    public record Step(int value) {}

    @ZLinkPacket(PING_PACKET)
    public record Ping(String value) {}

    @Test
    void applicationSignaledSubscriptionDeferRunsCompletionBeforeNextWork() throws Exception {
        var probe = new Probe();
        try (var fixture =
                new Fixture(
                        ZLinkUserSpotExecutionMode.SPOT_WIDE,
                        ZLinkSpotRelocationCoordinationMode.APPLICATION_SIGNALED,
                        probe)) {
            probe.action =
                    spot -> {
                        probe.events.add("sub:entered");
                        spot.context().relocationReady().defer();
                        probe.entered.complete(null);
                        return probe.release;
                    };

            fixture.postTopic(1);
            await(probe.entered);
            assertNull(probe.failure.get(), "subscription handler failed unexpectedly");

            var nextRan = new CompletableFuture<Void>();
            var next =
                    fixture.context.enqueueDispatch(
                            () -> {
                                probe.events.add("next");
                                nextRan.complete(null);
                                return CompletableFuture.completedFuture(null);
                            });

            probe.release.complete(null);
            await(nextRan);
            await(next);

            assertNull(probe.failure.get(), "subscription handler failed unexpectedly");
            assertEquals(
                    List.of("sub:entered", "ready:CONTINUED", "next"), List.copyOf(probe.events));
        } finally {
            probe.release.complete(null);
        }
    }

    @Test
    void frameworkManagedSubscriptionDeferFailsWithInvalidOperation() throws Exception {
        var probe = new Probe();
        try (var fixture =
                new Fixture(
                        ZLinkUserSpotExecutionMode.SPOT_WIDE,
                        ZLinkSpotRelocationCoordinationMode.FRAMEWORK_MANAGED,
                        probe)) {
            var observed = new AtomicReference<ZLinkFrameworkException>();
            probe.action =
                    spot -> {
                        var error =
                                assertThrows(
                                        ZLinkFrameworkException.class,
                                        () -> spot.context().relocationReady().defer());
                        observed.set(error);
                        probe.entered.complete(null);
                        return CompletableFuture.completedFuture(null);
                    };

            fixture.postTopic(1);
            await(probe.entered);
            var afterTurn = new CompletableFuture<Void>();
            await(
                    fixture.context.enqueueDispatch(
                            () -> {
                                afterTurn.complete(null);
                                return CompletableFuture.completedFuture(null);
                            }));
            await(afterTurn);

            assertNull(probe.failure.get(), () -> String.valueOf(probe.failure.get()));
            var error = observed.get();
            assertNotNull(error);
            assertEquals(ZLinkFrameworkErrorKind.INVALID_OPERATION, error.kind());
            assertTrue(
                    probe.events.stream().noneMatch(e -> e.startsWith("ready:")),
                    "onRelocationReadyCompleted must not run for rejected defer");
        }
    }

    @Test
    void spotWideSubscriptionOpensDeferredJoinScopeAndChecksSelfSpotRequest() throws Exception {
        var probe = new Probe();
        try (var fixture =
                new Fixture(
                        ZLinkUserSpotExecutionMode.SPOT_WIDE,
                        ZLinkSpotRelocationCoordinationMode.APPLICATION_SIGNALED,
                        probe)) {
            var hasJoinScope = new AtomicReference<Boolean>();
            var selfRequestError = new AtomicReference<ZLinkFrameworkException>();
            probe.action =
                    spot -> {
                        hasJoinScope.set(
                                ZLinkSuspendInvocationContext.currentDeferredActorJoin() != null);
                        selfRequestError.set(
                                assertThrows(
                                        ZLinkFrameworkException.class,
                                        () ->
                                                ZLinkSuspendInvocationContext.validateSpotRequest(
                                                        spot.context().spotId(), false)));
                        probe.entered.complete(null);
                        return CompletableFuture.completedFuture(null);
                    };

            fixture.postTopic(1);
            await(probe.entered);

            assertNull(probe.failure.get(), () -> String.valueOf(probe.failure.get()));
            assertEquals(Boolean.TRUE, hasJoinScope.get());
            assertEquals(ZLinkFrameworkErrorKind.INVALID_OPERATION, selfRequestError.get().kind());
        }
    }

    @Test
    void perActorSubscriptionEntersTurnAndRejectsDeferWithInvalidOperation() throws Exception {
        var probe = new Probe();
        try (var fixture =
                new Fixture(
                        ZLinkUserSpotExecutionMode.PER_ACTOR,
                        ZLinkSpotRelocationCoordinationMode.FRAMEWORK_MANAGED,
                        probe)) {
            var hasExecution = new AtomicReference<Boolean>();
            var hasJoinScope = new AtomicReference<Boolean>();
            var deferError = new AtomicReference<ZLinkFrameworkException>();
            probe.action =
                    spot -> {
                        hasExecution.set(
                                ZLinkSuspendInvocationContext.currentApplicationExecution()
                                        != null);
                        hasJoinScope.set(
                                ZLinkSuspendInvocationContext.currentDeferredActorJoin() != null);
                        deferError.set(
                                assertThrows(
                                        ZLinkFrameworkException.class,
                                        () -> spot.context().relocationReady().defer()));
                        probe.entered.complete(null);
                        return CompletableFuture.completedFuture(null);
                    };

            fixture.postTopic(1);
            await(probe.entered);

            assertNull(probe.failure.get(), () -> String.valueOf(probe.failure.get()));
            assertEquals(Boolean.TRUE, hasExecution.get());
            assertEquals(Boolean.TRUE, hasJoinScope.get());
            assertEquals(ZLinkFrameworkErrorKind.INVALID_OPERATION, deferError.get().kind());
        }
    }

    @Test
    void pendingOneWayContinuationRestoresSpotTurnForDefer() throws Exception {
        var probe = new Probe();
        try (var fixture =
                new Fixture(
                        ZLinkUserSpotExecutionMode.SPOT_WIDE,
                        ZLinkSpotRelocationCoordinationMode.APPLICATION_SIGNALED,
                        probe)) {
            var physical = new CompletableFuture<Void>();
            var handlerStarted = new CompletableFuture<Void>();
            var physicalDone = new CompletableFuture<Void>();
            var continuationRan = new CompletableFuture<Void>();
            var continuationThread = new AtomicReference<Thread>();
            var completerThread = new AtomicReference<Thread>();

            var completer =
                    Thread.ofPlatform()
                            .name("oneway-completer")
                            .start(
                                    () -> {
                                        completerThread.set(Thread.currentThread());
                                        try {
                                            handlerStarted.get(WAIT_SECONDS, TimeUnit.SECONDS);
                                            physical.complete(null);
                                        } catch (Exception ignored) {
                                        } finally {
                                            physicalDone.complete(null);
                                        }
                                    });

            try {
                var first =
                        fixture.context.enqueueDispatch(
                                () -> {
                                    probe.events.add("start");
                                    CompletionStage<Void> push =
                                            ZLinkOneWayCalls.adaptBoundSession(physical, -1);
                                    CompletionStage<Void> stage =
                                            push.thenRun(
                                                    () -> {
                                                        continuationThread.set(
                                                                Thread.currentThread());
                                                        probe.events.add("cont");
                                                        fixture.context.relocationReady().defer();
                                                        continuationRan.complete(null);
                                                    });
                                    handlerStarted.complete(null);
                                    try {
                                        physicalDone.get(WAIT_SECONDS, TimeUnit.SECONDS);
                                    } catch (Exception ex) {
                                        return CompletableFuture.failedFuture(ex);
                                    }
                                    return stage;
                                });
                var next =
                        fixture.context.enqueueDispatch(
                                () -> {
                                    probe.events.add("next");
                                    return CompletableFuture.completedFuture(null);
                                });

                await(first);
                await(continuationRan);
                await(next);
            } finally {
                handlerStarted.complete(null);
                physical.complete(null);
                physicalDone.complete(null);
                completer.join(TimeUnit.SECONDS.toMillis(WAIT_SECONDS));
            }

            assertNotSame(completerThread.get(), continuationThread.get());
            assertEquals(
                    List.of("start", "cont", "ready:CONTINUED", "next"), List.copyOf(probe.events));
        }
    }

    @Test
    void unawaitedOneWayInReturningGateLaneDoesNotHoldNextWorkOrQuiescence() throws Exception {
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var queue =
                    new ZLinkSerialExecutionQueue(
                            executor, ZLinkExecutionLanePolicy.spotReturningGate());
            var pending = new CompletableFuture<Void>();
            var firstDone = new CompletableFuture<Void>();
            var secondDone = new CompletableFuture<Void>();
            var events = new CopyOnWriteArrayList<String>();
            ZLinkSerialExecutionQueue.RelocationBoundary boundary = null;
            try {
                CompletionStage<Void> first =
                        queue.enqueue(
                                () -> {
                                    ZLinkOneWayCalls.adaptBoundSession(pending, -1);
                                    events.add("first");
                                    firstDone.complete(null);
                                    return CompletableFuture.completedFuture(null);
                                },
                                null);
                await(firstDone);
                await(first);

                CompletionStage<Void> second =
                        queue.enqueue(
                                () -> {
                                    events.add("second");
                                    secondDone.complete(null);
                                    return CompletableFuture.completedFuture(null);
                                },
                                null);
                await(secondDone);
                await(second);

                boundary = queue.reserveRelocationTurnBoundary().orElseThrow();
                await(boundary.reached());
                var seal = await(queue.trySealRelocation(boundary)).orElseThrow();
                assertTrue(await(queue.abortRelocation(seal)));
                boundary.release();
                await(boundary.finished());
                await(queue.awaitQuiescence(ZLinkSerialExecutionQueue.Quiescence.ALL));

                assertFalse(pending.isDone());
                assertEquals(List.of("first", "second"), List.copyOf(events));
            } finally {
                if (boundary != null) boundary.release();
                pending.complete(null);
                queue.close();
            }
        }
    }

    @Test
    void postTopicAndDirectMessagesRunSequentiallyAndDeferCompletesBeforeNext() throws Exception {
        verifySubscriptionOrdering(false);
    }

    @Test
    void polledSubscriptionAndDirectMessagesRunSequentiallyAndDeferCompletesBeforeNext()
            throws Exception {
        verifySubscriptionOrdering(true);
    }

    private void verifySubscriptionOrdering(boolean polled) throws Exception {
        var probe = new Probe();
        var direct1Entered = new CompletableFuture<Void>();
        var direct1Release = new CompletableFuture<Void>();
        var sub1Entered = new CompletableFuture<Void>();
        var sub1Release = new CompletableFuture<Void>();
        var direct2Started = new CompletableFuture<Void>();
        var sub2Entered = new CompletableFuture<Void>();
        var direct3Done = new CompletableFuture<Void>();
        try (var fixture =
                new Fixture(
                        ZLinkUserSpotExecutionMode.SPOT_WIDE,
                        ZLinkSpotRelocationCoordinationMode.APPLICATION_SIGNALED,
                        probe)) {
            probe.stepAction =
                    (spot, step) -> {
                        if (step.value() == 1) {
                            probe.events.add("sub:1");
                            spot.context().relocationReady().defer();
                            sub1Entered.complete(null);
                            return sub1Release;
                        }
                        probe.events.add("sub:2");
                        sub2Entered.complete(null);
                        return CompletableFuture.completedFuture(null);
                    };

            var direct1 =
                    fixture.context.enqueueDispatch(
                            () -> {
                                probe.events.add("direct:1");
                                direct1Entered.complete(null);
                                return direct1Release;
                            });
            await(direct1Entered);

            CompletionStage<Void> polled1 =
                    polled
                            ? fixture.dispatchPolledTopic(1)
                            : CompletableFuture.completedFuture(null);
            if (!polled) {
                fixture.postTopic(1);
                await(ZLinkSpotRuntimeTesting.retainsApplicationAfterPublication(fixture.context));
            }
            var direct2 =
                    fixture.context.enqueueDispatch(
                            () -> {
                                probe.events.add("direct:2");
                                direct2Started.complete(null);
                                return CompletableFuture.completedFuture(null);
                            });

            direct1Release.complete(null);
            await(direct1);
            await(sub1Entered);
            assertNull(probe.failure.get(), () -> String.valueOf(probe.failure.get()));
            assertFalse(
                    direct2Started.isDone(),
                    "subsequent work must not start while a subscription waits asynchronously");

            if (polled) {
                await(fixture.firstPollDrained);
            }
            CompletionStage<Void> polled2 =
                    polled
                            ? fixture.dispatchPolledTopic(2)
                            : CompletableFuture.completedFuture(null);
            if (!polled) {
                fixture.postTopic(2);
                await(ZLinkSpotRuntimeTesting.retainsApplicationAfterPublication(fixture.context));
            }
            var direct3 =
                    fixture.context.enqueueDispatch(
                            () -> {
                                probe.events.add("direct:3");
                                direct3Done.complete(null);
                                return CompletableFuture.completedFuture(null);
                            });

            sub1Release.complete(null);
            await(polled1);
            await(direct2);
            await(sub2Entered);
            await(polled2);
            await(direct3Done);
            await(direct3);

            assertNull(probe.failure.get(), () -> String.valueOf(probe.failure.get()));
            assertEquals(
                    List.of(
                            "direct:1",
                            "sub:1",
                            "ready:CONTINUED",
                            "direct:2",
                            "sub:2",
                            "direct:3"),
                    List.copyOf(probe.events));
        } finally {
            direct1Release.complete(null);
            sub1Release.complete(null);
        }
    }

    @Test
    void spotWideSubscriptionSelfRequestRejectsNonYieldAllowsYieldAndPeerRequestReplies()
            throws Exception {
        var probe = new Probe();
        var peerSpotId = "turn-peer-" + UUID.randomUUID();
        var selfError = new AtomicReference<ZLinkFrameworkException>();
        var peerReply = new AtomicReference<Ping>();
        var selfYieldReply = new AtomicReference<Ping>();
        var nextRan = new CompletableFuture<Void>();
        try (var fixture =
                new Fixture(
                        ZLinkUserSpotExecutionMode.SPOT_WIDE,
                        ZLinkSpotRelocationCoordinationMode.APPLICATION_SIGNALED,
                        probe)) {
            await(fixture.runtime.spotManager().getOrCreate(peerSpotId, STABLE_TYPE).submit());
            probe.action =
                    spot -> {
                        var selfFailure =
                                assertThrows(
                                        ZLinkFrameworkException.class,
                                        () ->
                                                spot.context()
                                                        .outbound()
                                                        .requestToSpot(
                                                                fixture.spotId, new Ping("self"))
                                                        .timeout(Duration.ofSeconds(WAIT_SECONDS))
                                                        .submit(Ping.class));
                        selfError.set(selfFailure);
                        return spot.context()
                                .outbound()
                                .requestToSpot(peerSpotId, new Ping("peer"))
                                .timeout(Duration.ofSeconds(WAIT_SECONDS))
                                .submit(Ping.class)
                                .thenCompose(
                                        reply -> {
                                            peerReply.set(reply);
                                            return spot.context()
                                                    .outbound()
                                                    .requestToSpot(
                                                            fixture.spotId, new Ping("self-yield"))
                                                    .timeout(Duration.ofSeconds(WAIT_SECONDS))
                                                    .yield(Ping.class);
                                        })
                                .thenAccept(
                                        reply -> {
                                            selfYieldReply.set(reply);
                                            probe.entered.complete(null);
                                        });
                    };

            fixture.postTopic(1);
            await(probe.entered);
            await(
                    fixture.context.enqueueDispatch(
                            () -> {
                                nextRan.complete(null);
                                return CompletableFuture.completedFuture(null);
                            }));
            await(nextRan);

            assertNull(probe.failure.get(), () -> String.valueOf(probe.failure.get()));
            assertEquals(ZLinkFrameworkErrorKind.INVALID_OPERATION, selfError.get().kind());
            assertEquals(new Ping("pong:peer"), peerReply.get());
            assertEquals(new Ping("pong:self-yield"), selfYieldReply.get());
        }
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
    }

    private static final class Probe {
        private static volatile Probe current;
        private final List<String> events = new CopyOnWriteArrayList<>();
        private final CompletableFuture<Void> entered = new CompletableFuture<>();
        private final CompletableFuture<Void> release = new CompletableFuture<>();
        private final AtomicReference<Throwable> failure = new AtomicReference<>();
        private volatile java.util.function.Function<TurnSpot, CompletionStage<Void>> action =
                spot -> CompletableFuture.completedFuture(null);
        private volatile BiFunction<TurnSpot, Step, CompletionStage<Void>> stepAction =
                (spot, step) -> action.apply(spot);
    }

    private static final class Fixture implements AutoCloseable {
        private final String spotId = "turn-room-" + UUID.randomUUID();
        private final ZLinkFrameworkRuntime runtime;
        private final SpotActivation activation;
        private final DefaultSpotContext context;
        private final ConcurrentLinkedQueue<ZLinkBackendTopicMessage> polledTopics =
                new ConcurrentLinkedQueue<>();
        private final CompletableFuture<Void> firstPollDrained = new CompletableFuture<>();
        private final SpotActivation polledActivation;

        private Fixture(
                ZLinkUserSpotExecutionMode executionMode,
                ZLinkSpotRelocationCoordinationMode relocationMode,
                Probe probe)
                throws Exception {
            Probe.current = probe;
            var options = new DefaultZLinkFrameworkOptions();
            options.addLocationStore(new ZLinkInMemoryLocationStore());
            var mesh = options.addRouteMesh(MESH).listen("inproc://" + spotId);
            mesh.channelName(CHANNEL).server();
            mesh.objects()
                    .server()
                    .addSpotFactory(
                            STABLE_TYPE,
                            TurnSpot.class,
                            factory -> {
                                factory.executionMode(executionMode);
                                factory.recreateOnRelocation();
                                factory.relocationCoordinationMode(relocationMode);
                            });
            options.validate();
            runtime = ZLinkFrameworkRuntimeTestAccess.start(options);
            try {
                await(ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime));
                await(runtime.spotManager().getOrCreate(spotId, STABLE_TYPE).submit());
                var spots = ZLinkFrameworkRuntimeTestAccess.spots(runtime);
                activation = spots.spotLifecycle().spotActivationFor(spotId);
                assertNotNull(activation);
                context = activation.context;
                ZLinkBackendSpot polledBackend =
                        (ZLinkBackendSpot)
                                Proxy.newProxyInstance(
                                        ZLinkBackendSpot.class.getClassLoader(),
                                        new Class<?>[] {ZLinkBackendSpot.class},
                                        (proxy, method, args) -> {
                                            if ("subscribe".equals(method.getName())) {
                                                ZLinkBackendTopicMessage next = polledTopics.poll();
                                                if (next == null) {
                                                    firstPollDrained.complete(null);
                                                }
                                                return next;
                                            }
                                            return method.invoke(activation.backendSpot, args);
                                        });
                polledActivation =
                        new SpotActivation(
                                activation.host,
                                activation.handlerInvoker,
                                activation.spot(),
                                polledBackend,
                                context);
            } catch (Exception | Error failure) {
                runtime.close();
                throw failure;
            }
        }

        private ZLinkBackendTopicMessage topicMessage(int step) {
            var parts =
                    List.of(
                            ZLinkChannelEnvelope.encodeHeader(
                                    ZLinkChannelEnvelope.create(
                                            ZLinkChannelEnvelope.KIND_PUBLISH,
                                            CHANNEL,
                                            PACKET,
                                            ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                                            TOPIC,
                                            Map.of(),
                                            null)),
                            Message.from("{\"value\":" + step + "}"));
            return new ZLinkBackendTopicMessage(
                    Optional.of(RoutingId.from("publisher-node")),
                    CHANNEL,
                    TOPIC,
                    MetadataFrame.getDefaultInstance(),
                    parts);
        }

        private void postTopic(int step) {
            assertTrue(activation.admitTopic(topicMessage(step)));
        }

        private CompletionStage<Void> dispatchPolledTopic(int step) {
            polledTopics.add(topicMessage(step));
            return polledActivation.handleDispatchEvent(
                    new ZLinkBackendSpotDispatchInfo(
                            ZLinkBackendSpotDispatchEvent.SUBSCRIBE_READABLE, List.of()));
        }

        @Override
        public void close() throws Exception {
            runtime.close();
        }
    }

    public static final class TurnSpot implements ZLinkSpot<ZLinkActor> {
        private final Probe probe = Probe.current;
        private final ZLinkSpotContext context;

        public TurnSpot(ZLinkSpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addHandler(TurnSubscriptionHandler.class);
            context.handlers().addHandler(PingRequestHandler.class);
        }

        @Override
        public CompletionStage<Void> onRelocationReadyCompleted(
                ZLinkSpotRelocationReadyCompletion completion) {
            probe.events.add("ready:" + completion.outcome());
            return CompletableFuture.completedFuture(null);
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

    @ZLinkSpotSubscription(channelName = CHANNEL, topic = TOPIC)
    public static final class TurnSubscriptionHandler
            implements ZLinkSpotSubscriptionHandler<TurnSpot, Step> {
        @Override
        public CompletionStage<Void> handle(TurnSpot spot, Step step) {
            try {
                return spot.probe.stepAction.apply(spot, step);
            } catch (Throwable error) {
                spot.probe.failure.compareAndSet(null, error);
                spot.probe.entered.complete(null);
                return CompletableFuture.failedFuture(error);
            }
        }
    }

    public static final class PingRequestHandler
            implements ZLinkSpotRequestHandler<TurnSpot, Ping, Ping> {
        @Override
        public CompletionStage<Ping> handle(TurnSpot spot, Ping ping) {
            return CompletableFuture.completedFuture(new Ping("pong:" + ping.value()));
        }
    }
}
