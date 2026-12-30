package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.channels.ZLinkRequestCall;
import systems.zlink.framework.channels.ZLinkSendCall;
import systems.zlink.framework.configuration.ZLinkSpotRelocationCoordinationMode;
import systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.execution.ZLinkExecutionLanePolicy;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.execution.ZLinkWorkerPool;
import systems.zlink.framework.runtime.actors.ZLinkActorDispatchTarget;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.handlers.ZLinkScannedHandlerCatalog;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpot;
import systems.zlink.framework.runtime.internal.execution.ZLinkQueuedWireRecord;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerInstanceOwner;
import systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.stream.Stream;

final class ZLinkDefaultSpotContextTest {
    private static final int CLOSE_ADMISSION_WAIT_SECONDS = 3;

    private enum CloseOutcome {
        COMMITTED,
        CONFLICT,
        ABORTED
    }

    private static Stream<Arguments> closingAdmissionCases() {
        return Stream.of(ZLinkUserSpotExecutionMode.values())
                .flatMap(
                        mode ->
                                Stream.of(false, true)
                                        .flatMap(
                                                started ->
                                                        Stream.of(CloseOutcome.values())
                                                                .map(
                                                                        outcome ->
                                                                                Arguments.of(
                                                                                        mode,
                                                                                        started,
                                                                                        outcome))));
    }

    @ParameterizedTest
    @MethodSource("closingAdmissionCases")
    void joinAdmissionKeepsItsIncarnationCloseOwner(
            ZLinkUserSpotExecutionMode mode, boolean started, CloseOutcome outcome)
            throws Exception {
        var executor = new CloseAdmissionExecutor();
        var host = new TestHost(executor);
        var queue = new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        var context =
                new DefaultSpotContext(
                        host,
                        null,
                        null,
                        "mesh-a",
                        RoutingId.from("node-a"),
                        host.backendSpot,
                        queue,
                        mode,
                        false);
        systems.zlink.framework.spots.ZLinkSpot<ZLinkActor> spot =
                new systems.zlink.framework.spots.ZLinkSpot<ZLinkActor>() {
                    @Override
                    public systems.zlink.framework.spots.ZLinkSpotContext context() {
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
                };
        var activation = new SpotActivation(null, null, spot, host.backendSpot, context);
        var cas = new CompletableFuture<Boolean>();
        var casEntered = new CompletableFuture<Void>();
        var closingEntered = new CompletableFuture<Void>();
        var releaseClosing = new CompletableFuture<Void>();
        var closingFailure = new AtomicReference<Throwable>();
        var calls = new AtomicInteger();
        var abort = new IllegalStateException("authority commit aborted");
        var coordinator =
                new ZLinkSpotCloseCoordinator(
                        () -> {
                            casEntered.complete(null);
                            return cas;
                        },
                        List.of(
                                ZLinkSpotCloseCoordinator.Step.operation(
                                        queue::commitLifecycleTransition),
                                ZLinkSpotCloseCoordinator.Step.onClosing(
                                        () -> {
                                            closingEntered.complete(null);
                                            return releaseClosing;
                                        })),
                        closingFailure::set);
        try {
            var close =
                    queue.enqueueLifecycleTransition(
                                    () ->
                                            activation
                                                    .closeCoordinator(() -> coordinator)
                                                    .close()
                                                    .thenApply(ignored -> null),
                                    ignored -> CompletableFuture.completedFuture(null),
                                    () ->
                                            activation.existingCloseCoordinator() != null
                                                    && activation
                                                            .existingCloseCoordinator()
                                                            .committed(),
                                    ignored -> false)
                            .toCompletableFuture();
            if (started) executor.runUntil(casEntered);
            // This call synchronously registers the Join on the actual target queue;
            // completion being pending alone would not prove registration.
            var join =
                    context.enqueueJoinLifecycle(
                                    () -> {
                                        calls.incrementAndGet();
                                        return CompletableFuture.completedFuture(null);
                                    })
                            .toCompletableFuture();
            assertFalse(join.isDone());
            if (!started) executor.runUntil(casEntered);
            if (outcome == CloseOutcome.ABORTED) cas.completeExceptionally(abort);
            else cas.complete(outcome == CloseOutcome.COMMITTED);
            if (outcome == CloseOutcome.COMMITTED) {
                executor.runUntil(closingEntered);
                assertTrue(coordinator.committed());
                assertFalse(close.isDone());
                assertFalse(join.isDone());
                var duringClosing =
                        context.enqueueJoinLifecycle(
                                        () -> {
                                            calls.incrementAndGet();
                                            return CompletableFuture.completedFuture(null);
                                        })
                                .toCompletableFuture();
                assertCloseNotFound(duringClosing);
            }
            releaseClosing.complete(null);
            executor.runUntil(
                    CompletableFuture.allOf(
                            close.handle((ignored, failure) -> null),
                            join.handle((ignored, failure) -> null)));
            if (outcome == CloseOutcome.ABORTED) {
                assertSame(
                        abort,
                        assertThrows(
                                        ExecutionException.class,
                                        () ->
                                                close.get(
                                                        CLOSE_ADMISSION_WAIT_SECONDS,
                                                        TimeUnit.SECONDS))
                                .getCause());
            } else close.get(CLOSE_ADMISSION_WAIT_SECONDS, TimeUnit.SECONDS);
            assertNull(closingFailure.get());
            if (outcome == CloseOutcome.COMMITTED) {
                assertCloseNotFound(join);
                // The lifecycle entry has completed, but this reference still names the old owner.
                var afterClose =
                        context.enqueueJoinLifecycle(
                                        () -> {
                                            calls.incrementAndGet();
                                            return CompletableFuture.completedFuture(null);
                                        })
                                .toCompletableFuture();
                executor.runUntil(afterClose.handle((ignored, failure) -> null));
                assertCloseNotFound(afterClose);
                assertEquals(0, calls.get());
            } else {
                join.get(CLOSE_ADMISSION_WAIT_SECONDS, TimeUnit.SECONDS);
                assertEquals(1, calls.get());
                activation.clearUncommittedClose(coordinator);
                var afterAbort =
                        context.enqueueJoinLifecycle(
                                        () -> {
                                            calls.incrementAndGet();
                                            return CompletableFuture.completedFuture(null);
                                        })
                                .toCompletableFuture();
                executor.runUntil(afterAbort);
                afterAbort.get(CLOSE_ADMISSION_WAIT_SECONDS, TimeUnit.SECONDS);
                assertEquals(2, calls.get());
                var retryCoordinator =
                        new ZLinkSpotCloseCoordinator(
                                () -> CompletableFuture.completedFuture(true),
                                List.of(
                                        ZLinkSpotCloseCoordinator.Step.operation(
                                                queue::commitLifecycleTransition)),
                                closingFailure::set);
                var retryClose =
                        queue.enqueueLifecycleTransition(
                                        () ->
                                                activation
                                                        .closeCoordinator(() -> retryCoordinator)
                                                        .close()
                                                        .thenApply(ignored -> null),
                                        ignored -> CompletableFuture.completedFuture(null),
                                        retryCoordinator::committed,
                                        ignored -> false)
                                .toCompletableFuture();
                executor.runUntil(retryClose);
                retryClose.get(CLOSE_ADMISSION_WAIT_SECONDS, TimeUnit.SECONDS);
                var afterRetryClose =
                        context.enqueueJoinLifecycle(
                                        () -> {
                                            calls.incrementAndGet();
                                            return CompletableFuture.completedFuture(null);
                                        })
                                .toCompletableFuture();
                executor.runUntil(afterRetryClose.handle((ignored, failure) -> null));
                assertCloseNotFound(afterRetryClose);
                assertEquals(2, calls.get());
                assertNull(closingFailure.get());
            }
            var nextContext = host.userContext(mode);
            systems.zlink.framework.spots.ZLinkSpot<ZLinkActor> nextSpot =
                    new systems.zlink.framework.spots.ZLinkSpot<ZLinkActor>() {
                        @Override
                        public systems.zlink.framework.spots.ZLinkSpotContext context() {
                            return nextContext;
                        }

                        @Override
                        public CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
                            return CompletableFuture.completedFuture(null);
                        }

                        @Override
                        public CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
                            return CompletableFuture.completedFuture(null);
                        }
                    };
            new SpotActivation(null, null, nextSpot, host.backendSpot, nextContext);
            var nextJoin =
                    nextContext
                            .enqueueJoinLifecycle(
                                    () -> {
                                        calls.incrementAndGet();
                                        return CompletableFuture.completedFuture(null);
                                    })
                            .toCompletableFuture();
            executor.runUntil(nextJoin);
            nextJoin.get(CLOSE_ADMISSION_WAIT_SECONDS, TimeUnit.SECONDS);
            assertEquals(outcome == CloseOutcome.COMMITTED ? 1 : 3, calls.get());
        } finally {
            cas.complete(false);
            releaseClosing.complete(null);
            queue.close();
        }
    }

    private static void assertCloseNotFound(CompletableFuture<Void> join) {
        var failure =
                assertThrows(
                        ExecutionException.class,
                        () -> join.get(CLOSE_ADMISSION_WAIT_SECONDS, TimeUnit.SECONDS));
        assertEquals(
                ZLinkFrameworkErrorKind.NOT_FOUND,
                assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
    }

    private static final class CloseAdmissionExecutor implements Executor {
        private final LinkedBlockingQueue<Runnable> pending = new LinkedBlockingQueue<>();

        @Override
        public void execute(Runnable command) {
            pending.add(command);
        }

        private void runUntil(CompletableFuture<?> completion) throws Exception {
            completion.whenComplete((ignored, failure) -> execute(() -> {}));
            long deadline =
                    System.nanoTime() + TimeUnit.SECONDS.toNanos(CLOSE_ADMISSION_WAIT_SECONDS);
            while (!completion.isDone()) {
                long remaining = deadline - System.nanoTime();
                assertTrue(remaining > 0, "target gate must make progress");
                Runnable task = pending.poll(remaining, TimeUnit.NANOSECONDS);
                assertTrue(task != null, "target gate must have a scheduled turn");
                task.run();
            }
        }
    }

    @Test
    void contextCloseReturnsTheFinalHostResult() throws Exception {
        assertEquals(
                CompletionStage.class,
                systems.zlink.framework.spots.ZLinkSpotContext.class
                        .getMethod("close")
                        .getReturnType());
        assertEquals(
                CompletionStage.class,
                systems.zlink.framework.spots.ZLinkInstanceSpotContext.class
                        .getMethod("close")
                        .getReturnType());

        TestHost host = new TestHost();
        CompletableFuture<Boolean> closeResult = new CompletableFuture<>();
        host.userCloseResult = closeResult;
        DefaultSpotContext context = host.userContext(ZLinkUserSpotExecutionMode.PER_ACTOR);
        AtomicReference<CompletionStage<Boolean>> requested = new AtomicReference<>();
        context.enqueueActorDispatch(
                        "first",
                        () -> {
                            requested.set(context.close());
                            return CompletableFuture.completedFuture(null);
                        },
                        null,
                        null,
                        null)
                .toCompletableFuture()
                .join();
        host.userCloseSeen.join();
        assertEquals(1, host.userCloseRequests.get());
        assertEquals(1L, host.userCloseGeneration.get());
        assertFalse(requested.get().toCompletableFuture().isDone());
        closeResult.complete(false);
        assertFalse(requested.get().toCompletableFuture().join());

        try (ZLinkWorkerPool workers = new ZLinkWorkerPool(1, 1, Duration.ofSeconds(5))) {
            var backend = new ZLinkJavaBackendAdapterFactory();
            var adapterOptions = new ZLinkBackendAdapterOptions(Duration.ofSeconds(5));
            var options = new DefaultZLinkFrameworkOptions();
            options.addRouteMesh("mesh-a");
            try (var backendContext = backend.createChannelAdapter(adapterOptions).createContext();
                    var mesh =
                            backend.createMeshAdapter(adapterOptions)
                                    .createMeshNode(backendContext, "mesh-a")) {
                var spotRuntime =
                        new ZLinkSpotRuntime(
                                backend,
                                adapterOptions,
                                options.registration(),
                                null,
                                backendContext,
                                new systems.zlink.framework.runtime.messaging
                                        .ZLinkStringMessageSerializer(),
                                ZLinkHandlerActivator.reflection(),
                                null,
                                java.util.Map.of("mesh-a", mesh));
                try {
                    DefaultInstanceSpotContext instance =
                            host.instanceContext(workers, spotRuntime);
                    assertTrue(instance.close().toCompletableFuture().join());
                    assertEquals(1, host.instanceCloseRequests.get());
                } finally {
                    spotRuntime.closeAsync().toCompletableFuture().join();
                }
            }
        }
    }

    @Test
    void blockingTerminalsFailInsideSpotCallbacks() {
        TestHost host = new TestHost();
        try (Message sendPayload = Message.from("send");
                Message requestPayload = Message.from("request");
                ZLinkWorkerPool workers = new ZLinkWorkerPool(1, 1, Duration.ofSeconds(5))) {
            ZLinkSendCall send =
                    () -> {
                        sendPayload.close();
                        throw new AssertionError("blocking call reached submission");
                    };
            ZLinkRequestCall request =
                    new ZLinkRequestCall() {
                        public ZLinkRequestCall timeout(Duration timeout) {
                            return this;
                        }

                        public <T> systems.zlink.framework.channels.ZLinkRequestStage<T> submit(
                                Class<T> replyType) {
                            requestPayload.close();
                            throw new AssertionError("blocking call reached submission");
                        }

                        public <T> CompletionStage<T> yield(Class<T> replyType) {
                            throw new AssertionError("blocking call reached yield");
                        }
                    };
            Supplier<CompletionStage<Void>> callback =
                    () -> {
                        assertEquals(
                                ZLinkFrameworkErrorKind.INVALID_OPERATION,
                                assertThrows(ZLinkFrameworkException.class, send::submit_sync)
                                        .kind());
                        assertEquals(
                                ZLinkFrameworkErrorKind.INVALID_OPERATION,
                                assertThrows(
                                                ZLinkFrameworkException.class,
                                                () -> request.submit_sync(String.class))
                                        .kind());
                        assertFalse(sendPayload.empty());
                        assertFalse(requestPayload.empty());
                        return CompletableFuture.completedFuture(null);
                    };

            host.userContext(ZLinkUserSpotExecutionMode.SPOT_WIDE)
                    .runLifecycleExecution(callback)
                    .toCompletableFuture()
                    .join();
            host.userContext(ZLinkUserSpotExecutionMode.PER_ACTOR)
                    .enqueueActorDispatch("actor", callback, null, null, null)
                    .toCompletableFuture()
                    .join();
            host.entryContext()
                    .enqueueActorDispatch("actor", callback, null, null, null)
                    .toCompletableFuture()
                    .join();
            host.instanceContext(workers)
                    .runLifecycleExecution(callback)
                    .toCompletableFuture()
                    .join();
        }
    }

    @Test
    void lifecycleYieldIsLimitedToSharedSpotExecutions() {
        assertTrue(lifecycleYieldAllowed(ZLinkUserSpotExecutionMode.SPOT_WIDE, false));
        assertFalse(lifecycleYieldAllowed(ZLinkUserSpotExecutionMode.PER_ACTOR, false));
        assertTrue(lifecycleYieldAllowed(ZLinkUserSpotExecutionMode.PER_ACTOR, true));
    }

    /** Only a callback that the calling turn waits for may join that turn. */
    @Test
    void postedLifecycleRunsAfterTheCallingTurn() throws Exception {
        DefaultSpotContext context =
                new TestHost().userContext(ZLinkUserSpotExecutionMode.SPOT_WIDE);
        List<String> events = new CopyOnWriteArrayList<>();
        CompletableFuture<Void> posted = new CompletableFuture<>();

        context.enqueueDispatch(
                () -> {
                    context.postLifecycle(
                            () -> {
                                events.add("posted");
                                posted.complete(null);
                                return CompletableFuture.completedFuture(null);
                            });
                    context.enqueueLifecycle(
                            () -> {
                                events.add("awaited");
                                return CompletableFuture.completedFuture(null);
                            });
                    events.add("turn-end");
                    return CompletableFuture.completedFuture(null);
                });

        posted.get(CLOSE_ADMISSION_WAIT_SECONDS, TimeUnit.SECONDS);
        assertEquals(List.of("awaited", "turn-end", "posted"), events);
    }

    @Test
    void lifecycleRelocationReadyFollowsSpotFactoryPolicy() {
        assertTrue(
                DefaultSpotContext.relocationReadyAllowed(
                        ZLinkUserSpotExecutionMode.SPOT_WIDE,
                        ZLinkSpotRelocationCoordinationMode.APPLICATION_SIGNALED,
                        false));
        assertFalse(
                DefaultSpotContext.relocationReadyAllowed(
                        ZLinkUserSpotExecutionMode.SPOT_WIDE,
                        ZLinkSpotRelocationCoordinationMode.FRAMEWORK_MANAGED,
                        false));
        assertFalse(
                DefaultSpotContext.relocationReadyAllowed(
                        ZLinkUserSpotExecutionMode.PER_ACTOR,
                        ZLinkSpotRelocationCoordinationMode.APPLICATION_SIGNALED,
                        false));
        assertFalse(
                DefaultSpotContext.relocationReadyAllowed(
                        ZLinkUserSpotExecutionMode.SPOT_WIDE,
                        ZLinkSpotRelocationCoordinationMode.APPLICATION_SIGNALED,
                        true));
    }

    @Test
    void perActorApplicationPayloadKeepsSameActorFifo() {
        TestHost host = new TestHost();
        DefaultSpotContext context = host.userContext(ZLinkUserSpotExecutionMode.PER_ACTOR);
        CompletableFuture<Void> firstRelease = new CompletableFuture<>();
        CompletableFuture<Void> firstStarted = new CompletableFuture<>();
        CompletableFuture<Void> secondStarted = new CompletableFuture<>();

        CompletionStage<Void> first =
                context.enqueueActorDispatch(
                        "actor-a",
                        () -> {
                            var execution =
                                    ZLinkSuspendInvocationContext.currentApplicationExecution();
                            assertEquals("actor-a", execution.actorId());
                            assertFalse(execution.sharedSpotGate());
                            assertFalse(execution.yieldAllowed());
                            firstStarted.complete(null);
                            return firstRelease;
                        },
                        null,
                        null,
                        null);
        firstStarted.join();
        CompletionStage<Void> second =
                context.enqueueActorDispatch(
                        "actor-a",
                        () -> {
                            secondStarted.complete(null);
                            return CompletableFuture.completedFuture(null);
                        },
                        null,
                        null,
                        null);

        assertFalse(secondStarted.isDone());
        firstRelease.complete(null);
        CompletableFuture.allOf(first.toCompletableFuture(), second.toCompletableFuture()).join();
        assertEquals(2, host.actorDispatchSubmissions.get());
    }

    @Test
    void spotWideApplicationPayloadUsesActorQueueThenSharedGate() {
        TestHost host = new TestHost();
        DefaultSpotContext context = host.userContext(ZLinkUserSpotExecutionMode.SPOT_WIDE);
        CompletableFuture<Void> firstRelease = new CompletableFuture<>();
        CompletableFuture<Void> firstStarted = new CompletableFuture<>();
        CompletableFuture<Void> secondStarted = new CompletableFuture<>();

        CompletionStage<Void> first =
                context.enqueueActorDispatch(
                        "actor-a",
                        () -> {
                            assertEquals(
                                    "actor-a",
                                    ZLinkSuspendInvocationContext.currentActorDispatch());
                            var execution =
                                    ZLinkSuspendInvocationContext.currentApplicationExecution();
                            assertTrue(execution.sharedSpotGate());
                            assertTrue(execution.yieldAllowed());
                            firstStarted.complete(null);
                            return firstRelease;
                        },
                        null,
                        null,
                        null);
        firstStarted.join();
        CompletionStage<Void> second =
                context.enqueueActorDispatch(
                        "actor-b",
                        () -> {
                            secondStarted.complete(null);
                            return CompletableFuture.completedFuture(null);
                        },
                        null,
                        null,
                        null);

        assertFalse(secondStarted.isDone());
        firstRelease.complete(null);
        CompletableFuture.allOf(first.toCompletableFuture(), second.toCompletableFuture()).join();
        assertEquals(2, host.actorDispatchSubmissions.get());
    }

    @Test
    void spotWideActorPayloadReusesSharedGateOwnedByCurrentSpotTurn() {
        TestHost host = new TestHost();
        DefaultSpotContext context = host.userContext(ZLinkUserSpotExecutionMode.SPOT_WIDE);
        CompletableFuture<Void> actorStarted = new CompletableFuture<>();

        CompletionStage<Void> dispatch =
                context.enqueueDispatch(
                        () ->
                                context.enqueueActorDispatch(
                                        "actor-a",
                                        () -> {
                                            var execution =
                                                    ZLinkSuspendInvocationContext
                                                            .currentApplicationExecution();
                                            assertTrue(execution.sharedSpotGate());
                                            assertTrue(execution.yieldAllowed());
                                            actorStarted.complete(null);
                                            return CompletableFuture.completedFuture(null);
                                        },
                                        null,
                                        null,
                                        null));

        dispatch.toCompletableFuture().join();
        assertTrue(actorStarted.isDone());
    }

    @Test
    void spotWideDifferentActorCallbacksDoNotOverlap() throws Exception {
        ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
        try {
            TestHost host = new TestHost(executor);
            DefaultSpotContext context = host.userContext(ZLinkUserSpotExecutionMode.SPOT_WIDE);
            CompletableFuture<Void> firstRelease = new CompletableFuture<>();
            CompletableFuture<Void> firstStarted = new CompletableFuture<>();
            CompletableFuture<Void> secondStarted = new CompletableFuture<>();
            AtomicInteger activeCallbacks = new AtomicInteger();
            AtomicInteger maximumActiveCallbacks = new AtomicInteger();

            CompletionStage<Void> first =
                    context.enqueueActorDispatch(
                            "actor-a",
                            () -> {
                                int active = activeCallbacks.incrementAndGet();
                                maximumActiveCallbacks.accumulateAndGet(active, Math::max);
                                firstStarted.complete(null);
                                return firstRelease.whenComplete(
                                        (ignored, error) -> activeCallbacks.decrementAndGet());
                            },
                            null,
                            null,
                            null);
            firstStarted.get(2, TimeUnit.SECONDS);

            CompletionStage<Void> second =
                    context.enqueueActorDispatch(
                            "actor-b",
                            () -> {
                                int active = activeCallbacks.incrementAndGet();
                                maximumActiveCallbacks.accumulateAndGet(active, Math::max);
                                secondStarted.complete(null);
                                activeCallbacks.decrementAndGet();
                                return CompletableFuture.completedFuture(null);
                            },
                            null,
                            null,
                            null);

            assertEquals(2, host.actorDispatchSubmissions.get());
            assertFalse(secondStarted.isDone());
            firstRelease.complete(null);
            CompletableFuture.allOf(first.toCompletableFuture(), second.toCompletableFuture())
                    .join();
            assertEquals(1, maximumActiveCallbacks.get());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void spotWideLifecycleWaitsForTheSharedSpotGate() throws Exception {
        ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
        try {
            TestHost host = new TestHost(executor);
            DefaultSpotContext context = host.userContext(ZLinkUserSpotExecutionMode.SPOT_WIDE);
            CompletableFuture<Void> applicationRelease = new CompletableFuture<>();
            CompletableFuture<Void> applicationStarted = new CompletableFuture<>();
            CompletableFuture<Void> lifecycleStarted = new CompletableFuture<>();

            CompletionStage<Void> application =
                    context.enqueueDispatch(
                            () -> {
                                applicationStarted.complete(null);
                                return applicationRelease;
                            });
            applicationStarted.get(2, TimeUnit.SECONDS);

            CompletionStage<Void> lifecycle =
                    context.enqueueLifecycle(
                            () -> {
                                lifecycleStarted.complete(null);
                                return CompletableFuture.completedFuture(null);
                            });

            assertFalse(lifecycleStarted.isDone());
            applicationRelease.complete(null);
            CompletableFuture.allOf(
                            application.toCompletableFuture(), lifecycle.toCompletableFuture())
                    .join();
            assertTrue(lifecycleStarted.isDone());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void spotWideLifecycleCanBeEnqueuedFromTheCurrentDispatchTurn() throws Exception {
        ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
        try {
            TestHost host = new TestHost(executor);
            DefaultSpotContext context = host.userContext(ZLinkUserSpotExecutionMode.SPOT_WIDE);
            CompletableFuture<Void> lifecycleStarted = new CompletableFuture<>();

            CompletionStage<Void> dispatch =
                    context.enqueueDispatch(
                            () ->
                                    context.enqueueLifecycle(
                                            () -> {
                                                lifecycleStarted.complete(null);
                                                return CompletableFuture.completedFuture(null);
                                            }));

            dispatch.toCompletableFuture().get(2, TimeUnit.SECONDS);
            assertTrue(lifecycleStarted.isDone());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void spotWideLifecycleYieldsWhenOnlyTheRestoredSerialTurnIsPresent() throws Exception {
        ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
        try {
            TestHost host = new TestHost(executor);
            DefaultSpotContext context = host.userContext(ZLinkUserSpotExecutionMode.SPOT_WIDE);
            CompletableFuture<Void> dispatchRelease = new CompletableFuture<>();
            CompletableFuture<Void> lifecycleStarted = new CompletableFuture<>();

            CompletionStage<Void> dispatch =
                    context.enqueueDispatch(
                            () -> {
                                Object serialTurn =
                                        ZLinkSuspendInvocationContext.currentSerialExecutionTurn();
                                var application =
                                        ZLinkSuspendInvocationContext.currentApplicationExecution();
                                executor.execute(
                                        () -> {
                                            try (var serial =
                                                            ZLinkSuspendInvocationContext
                                                                    .enterSerialExecutionTurn(
                                                                            serialTurn);
                                                    var execution =
                                                            ZLinkSuspendInvocationContext
                                                                    .enterApplicationExecution(
                                                                            application)) {
                                                CompletionStage<Void> lifecycle =
                                                        context.enqueueLifecycle(
                                                                () -> {
                                                                    lifecycleStarted.complete(null);
                                                                    return CompletableFuture
                                                                            .completedFuture(null);
                                                                });
                                                lifecycle.whenComplete(
                                                        (ignored, error) -> {
                                                            if (error == null) {
                                                                dispatchRelease.complete(null);
                                                            } else {
                                                                dispatchRelease
                                                                        .completeExceptionally(
                                                                                error);
                                                            }
                                                        });
                                            } catch (Throwable failure) {
                                                dispatchRelease.completeExceptionally(failure);
                                            }
                                        });
                                return dispatchRelease;
                            });

            dispatch.toCompletableFuture().get(2, TimeUnit.SECONDS);
            assertTrue(lifecycleStarted.isDone());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void lifecycleLaneRunsBeforeAQueuedApplicationTurn() throws Exception {
        ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
        try {
            TestHost host = new TestHost(executor);
            DefaultSpotContext context = host.userContext(ZLinkUserSpotExecutionMode.SPOT_WIDE);
            CompletableFuture<Void> firstRelease = new CompletableFuture<>();
            CompletableFuture<Void> firstStarted = new CompletableFuture<>();
            List<String> order = new CopyOnWriteArrayList<>();

            CompletionStage<Void> first =
                    context.enqueueDispatch(
                            () -> {
                                order.add("first");
                                firstStarted.complete(null);
                                return firstRelease;
                            });
            firstStarted.get(2, TimeUnit.SECONDS);
            CompletionStage<Void> lifecycle =
                    context.enqueueLifecycle(
                            () -> {
                                order.add("lifecycle");
                                return CompletableFuture.completedFuture(null);
                            });
            CompletionStage<Void> second =
                    context.enqueueDispatch(
                            () -> {
                                order.add("second");
                                return CompletableFuture.completedFuture(null);
                            });

            firstRelease.complete(null);
            CompletableFuture.allOf(
                            first.toCompletableFuture(),
                            lifecycle.toCompletableFuture(),
                            second.toCompletableFuture())
                    .join();
            assertEquals(List.of("first", "lifecycle", "second"), order);
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void infrastructureControlProgressesWhileApplicationLaneIsDeferred() throws Exception {
        ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
        try {
            TestHost host = new TestHost(executor);
            DefaultSpotContext context =
                    host.userContext(
                            ZLinkUserSpotExecutionMode.SPOT_WIDE,
                            ZLinkSpotRelocationCoordinationMode.APPLICATION_SIGNALED);
            CompletableFuture<Void> applicationRelease = new CompletableFuture<>();
            CompletableFuture<Void> applicationStarted = new CompletableFuture<>();
            CompletableFuture<Void> infrastructureStarted = new CompletableFuture<>();

            CompletionStage<Void> application =
                    context.enqueueDispatch(
                            () -> {
                                context.relocationReady().defer();
                                applicationStarted.complete(null);
                                return applicationRelease;
                            });
            applicationStarted.get(2, TimeUnit.SECONDS);

            CompletionStage<Void> infrastructure =
                    context.enqueueInfrastructureDispatch(
                            () -> {
                                infrastructureStarted.complete(null);
                                return CompletableFuture.completedFuture(null);
                            });

            infrastructureStarted.get(2, TimeUnit.SECONDS);
            assertFalse(application.toCompletableFuture().isDone());
            infrastructure.toCompletableFuture().join();

            applicationRelease.complete(null);
            application.toCompletableFuture().join();
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void instanceAdmissionFenceIsCompleteBeforeCloseStarts() {
        TestHost host = new TestHost();
        try (var workers = new ZLinkWorkerPool(0, 1, Duration.ofSeconds(1))) {
            var context = host.instanceContext(workers);
            systems.zlink.framework.spots.ZLinkInstanceSpot spot = () -> context;
            var activation =
                    new ZLinkInstanceSpotActivation(null, null, spot, host.backendSpot, context);
            var expected =
                    new systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                            .InstanceRouteFence(
                            context.nodeRid(),
                            Long.MIN_VALUE,
                            context.spotId(),
                            context.objectGeneration(),
                            "owner",
                            7,
                            2,
                            "ready-version");
            activation.setAuthorityFence(expected);

            assertNull(activation.sealedStoreVersion());
            var route = activation.authorityRouteFence();
            assertEquals("owner", route.ownerId());
            assertEquals(Long.MIN_VALUE, route.targetNodeGeneration());
            assertEquals(7, route.authorityOwnerGeneration());
            assertEquals(2, route.leaseGeneration());
            assertSame(expected, route);
            assertEquals("ready-version", route.storeVersion());
            activation.markSealedStoreVersion("closing-version");
            assertEquals("closing-version", activation.sealedStoreVersion());
            assertSame(expected, activation.authorityRouteFence());
        }
    }

    @Test
    void instanceClosingWaitsForAcceptedApplicationAndInfrastructureTurns() throws Exception {
        ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
        try (ZLinkWorkerPool workerPool =
                new ZLinkWorkerPool(0, 1, java.time.Duration.ofSeconds(1))) {
            TestHost host = new TestHost(executor);
            DefaultInstanceSpotContext context = host.instanceContext(workerPool);
            CompletableFuture<Void> applicationRelease = new CompletableFuture<>();
            CompletableFuture<Void> infrastructureRelease = new CompletableFuture<>();
            CompletableFuture<Void> applicationStarted = new CompletableFuture<>();
            CompletableFuture<Void> infrastructureStarted = new CompletableFuture<>();
            CompletableFuture<Void> closingStarted = new CompletableFuture<>();

            context.enqueueDispatch(
                    () -> {
                        applicationStarted.complete(null);
                        return applicationRelease;
                    });
            context.enqueueInfrastructureDispatch(
                    () -> {
                        infrastructureStarted.complete(null);
                        return infrastructureRelease;
                    });
            applicationStarted.get(2, TimeUnit.SECONDS);
            infrastructureStarted.get(2, TimeUnit.SECONDS);

            CompletionStage<Void> closing =
                    context.runClosing(
                            () -> {
                                closingStarted.complete(null);
                                return CompletableFuture.completedFuture(null);
                            });

            assertFalse(closingStarted.isDone());
            applicationRelease.complete(null);
            assertFalse(closingStarted.isDone());
            infrastructureRelease.complete(null);
            closing.toCompletableFuture().get(2, TimeUnit.SECONDS);
            assertTrue(closingStarted.isDone());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void instanceClosingWaitsForYieldedContinuation() throws Exception {
        ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
        try (ZLinkWorkerPool workerPool = new ZLinkWorkerPool(0, 1, Duration.ofSeconds(1))) {
            TestHost host = new TestHost(executor);
            DefaultInstanceSpotContext context = host.instanceContext(workerPool);
            CompletableFuture<Void> started = new CompletableFuture<>();
            CompletableFuture<Void> continuation = new CompletableFuture<>();
            CompletableFuture<Void> probe = new CompletableFuture<>();
            AtomicInteger closingCalls = new AtomicInteger();

            CompletionStage<Void> accepted =
                    context.enqueueDispatch(
                            () -> {
                                started.complete(null);
                                return ZLinkSerialExecutionQueue.yieldCurrent(continuation);
                            });
            started.get(2, TimeUnit.SECONDS);
            CompletionStage<Void> closing =
                    context.runClosing(
                            () -> {
                                closingCalls.incrementAndGet();
                                return CompletableFuture.completedFuture(null);
                            });

            context.enqueueDispatch(
                    () -> {
                        probe.complete(null);
                        return CompletableFuture.completedFuture(null);
                    });
            probe.get(2, TimeUnit.SECONDS);
            assertFalse(closing.toCompletableFuture().isDone());
            assertEquals(0, closingCalls.get());
            continuation.complete(null);
            accepted.toCompletableFuture().get(2, TimeUnit.SECONDS);
            closing.toCompletableFuture().get(2, TimeUnit.SECONDS);
            assertEquals(1, closingCalls.get());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void spotWideYieldReleasesSharedGateButRetainsActorQueueClaim() throws Exception {
        ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
        try {
            TestHost host = new TestHost(executor);
            DefaultSpotContext context = host.userContext(ZLinkUserSpotExecutionMode.SPOT_WIDE);
            CompletableFuture<Void> firstRelease = new CompletableFuture<>();
            CompletableFuture<Void> firstStarted = new CompletableFuture<>();
            CompletableFuture<Void> secondStarted = new CompletableFuture<>();

            CompletionStage<Void> first =
                    context.enqueueDispatch(
                            () ->
                                    context.enqueueActorDispatch(
                                            "actor-a",
                                            () -> {
                                                var execution =
                                                        ZLinkSuspendInvocationContext
                                                                .currentApplicationExecution();
                                                assertTrue(execution.sharedSpotGate());
                                                assertTrue(execution.yieldAllowed());
                                                firstStarted.complete(null);
                                                return ZLinkSerialExecutionQueue.yieldCurrent(
                                                        firstRelease);
                                            },
                                            null,
                                            null,
                                            null));
            firstStarted.get(2, TimeUnit.SECONDS);

            CompletionStage<Void> second =
                    context.enqueueActorDispatch(
                            "actor-b",
                            () -> {
                                secondStarted.complete(null);
                                return CompletableFuture.completedFuture(null);
                            },
                            null,
                            null,
                            null);

            secondStarted.get(2, TimeUnit.SECONDS);
            firstRelease.complete(null);
            CompletableFuture.allOf(first.toCompletableFuture(), second.toCompletableFuture())
                    .join();
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void acceptedActorPacketBehindDeferredTurnCanBeCapturedForRelocation() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            TestHost host = new TestHost(executor);
            DefaultSpotContext context = host.userContext(ZLinkUserSpotExecutionMode.PER_ACTOR);
            CompletableFuture<Void> activeRelease = new CompletableFuture<>();
            CompletableFuture<Void> activeStarted = new CompletableFuture<>();
            AtomicReference<ZLinkSerialExecutionQueue.ActiveTurnSealHandle> handle =
                    new AtomicReference<>();
            byte[] acceptedBytes = {7, 8, 9};
            WireRecord acceptedRecord =
                    ZLinkCanonicalRelocationProtocolTest.opaqueJournal(acceptedBytes);

            CompletionStage<Void> active =
                    context.enqueueActorDispatch(
                            "actor-a",
                            () -> {
                                handle.set(
                                        ZLinkSerialExecutionQueue
                                                .captureCurrentActiveTurnSealHandle()
                                                .orElseThrow());
                                activeStarted.complete(null);
                                return activeRelease;
                            },
                            null,
                            null,
                            null);
            activeStarted.get(2, TimeUnit.SECONDS);
            CompletionStage<Void> pending =
                    context.enqueueActorDispatch(
                            "actor-a",
                            () -> acceptedRecord,
                            acceptedRecord.size(),
                            () -> CompletableFuture.completedFuture(null),
                            () -> {},
                            null,
                            null,
                            null);

            ZLinkSerialExecutionQueue queue = context.actorRelocationLane("actor-a");
            ZLinkQueuedWireRecord.Seal seal =
                    ZLinkSpotCloseCallAccess.trySealActiveRelocation(queue, handle.get())
                            .toCompletableFuture()
                            .join()
                            .orElseThrow();
            assertEquals(1, seal.captured().size());
            assertArrayEquals(acceptedBytes, seal.captured().getFirst().payload().payload());

            assertTrue(
                    ZLinkSpotCloseCallAccess.abortRelocation(queue, seal)
                            .toCompletableFuture()
                            .join());
            activeRelease.complete(null);
            CompletableFuture.allOf(active.toCompletableFuture(), pending.toCompletableFuture())
                    .get(2, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void entrySpotApplicationPayloadUsesActorQueue() {
        TestHost host = new TestHost();
        DefaultEntrySpotContext context = host.entryContext();
        CompletableFuture<Void> firstRelease = new CompletableFuture<>();
        CompletableFuture<Void> firstStarted = new CompletableFuture<>();
        CompletableFuture<Void> secondStarted = new CompletableFuture<>();

        CompletionStage<Void> first =
                context.enqueueActorDispatch(
                        "actor-entry",
                        () -> {
                            var execution =
                                    ZLinkSuspendInvocationContext.currentApplicationExecution();
                            assertFalse(execution.sharedSpotGate());
                            assertFalse(execution.yieldAllowed());
                            firstStarted.complete(null);
                            return firstRelease;
                        },
                        null,
                        null,
                        null);
        firstStarted.join();
        CompletionStage<Void> second =
                context.enqueueActorDispatch(
                        "actor-entry",
                        () -> {
                            secondStarted.complete(null);
                            return CompletableFuture.completedFuture(null);
                        },
                        null,
                        null,
                        null);

        assertFalse(secondStarted.isDone());
        firstRelease.complete(null);
        CompletableFuture.allOf(first.toCompletableFuture(), second.toCompletableFuture()).join();
        assertEquals(2, host.actorDispatchSubmissions.get());
    }

    private static final class TestHost extends ZLinkSpotContextHost {
        private final Executor executor;
        private final AtomicInteger actorDispatchSubmissions = new AtomicInteger();
        private final AtomicInteger userCloseRequests = new AtomicInteger();
        private final AtomicInteger instanceCloseRequests = new AtomicInteger();
        private final CompletableFuture<Void> userCloseSeen = new CompletableFuture<>();
        private CompletionStage<Boolean> userCloseResult = CompletableFuture.completedFuture(true);
        private final CompletableFuture<Void> instanceCloseSeen = new CompletableFuture<>();
        private final java.util.concurrent.atomic.AtomicLong userCloseGeneration =
                new java.util.concurrent.atomic.AtomicLong();
        private final ZLinkBackendSpot backendSpot = backendSpot();

        TestHost() {
            this(Runnable::run);
        }

        TestHost(Executor executor) {
            this.executor = executor;
        }

        DefaultSpotContext userContext(ZLinkUserSpotExecutionMode executionMode) {
            return userContext(
                    executionMode, ZLinkSpotRelocationCoordinationMode.FRAMEWORK_MANAGED);
        }

        DefaultSpotContext userContext(
                ZLinkUserSpotExecutionMode executionMode,
                ZLinkSpotRelocationCoordinationMode relocationCoordinationMode) {
            return new DefaultSpotContext(
                    this,
                    null,
                    null,
                    "mesh-a",
                    RoutingId.from("node-a"),
                    backendSpot,
                    new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot()),
                    executionMode,
                    false,
                    relocationCoordinationMode);
        }

        DefaultEntrySpotContext entryContext() {
            return new DefaultEntrySpotContext(
                    this, null, null, "mesh-a", RoutingId.from("node-a"), backendSpot);
        }

        DefaultInstanceSpotContext instanceContext(ZLinkWorkerPool workerPool) {
            return instanceContext(workerPool, null);
        }

        DefaultInstanceSpotContext instanceContext(
                ZLinkWorkerPool workerPool, ZLinkSpotRuntime spotRuntime) {
            ZLinkScannedHandlerCatalog scannedHandlers = new ZLinkScannedHandlerCatalog(List.of());
            var context =
                    new DefaultInstanceSpotContext(
                            this,
                            workerPool,
                            new ZLinkSpotHandlerLoader(
                                    scannedHandlers,
                                    new ZLinkSpotActorHandlerCatalog(null),
                                    handlerType -> null),
                            "instance-mesh",
                            RoutingId.from("node-a"),
                            backendSpot);
            systems.zlink.framework.spots.ZLinkInstanceSpot spot = () -> context;
            var activation =
                    new ZLinkInstanceSpotActivation(spotRuntime, null, spot, backendSpot, context);
            activation.setAuthorityFence(
                    new systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                            .InstanceRouteFence(
                            context.nodeRid(),
                            1,
                            context.spotId(),
                            context.objectGeneration(),
                            "owner",
                            1,
                            1,
                            "store-version"));
            activation.closeCoordinator(
                    () ->
                            new ZLinkSpotCloseCoordinator(
                                    () ->
                                            closeInstanceSpot(
                                                    context.spotId(), context.objectGeneration()),
                                    List.of(),
                                    ignored -> {}));
            context.bind(spot, activation);
            return context;
        }

        private final AtomicReference<ZLinkSpotCloseCoordinator> retainedClose =
                new AtomicReference<>();

        @Override
        void retainClosingCoordinator(
                String spotId,
                long objectGeneration,
                long ownerGeneration,
                ZLinkSpotCloseCoordinator coordinator) {
            assertTrue(retainedClose.compareAndSet(null, coordinator));
        }

        @Override
        void releaseClosingCoordinator(
                String spotId,
                long objectGeneration,
                long ownerGeneration,
                ZLinkSpotCloseCoordinator coordinator) {
            assertTrue(retainedClose.compareAndSet(coordinator, null));
        }

        @Override
        Executor serialExecutor() {
            return executor;
        }

        @Override
        Executor infrastructureExecutor() {
            return executor;
        }

        @Override
        DefaultSpotOutbound createContextOutbound(
                String meshName, ZLinkBackendSpot backendSpot, RoutingId nodeRid) {
            return null;
        }

        @Override
        ZLinkSpotTimerRegistry createTimerRegistry(
                String spotId,
                ZLinkHandlerInstanceOwner handlers,
                ZLinkSpotTimerRegistry.Dispatch dispatch) {
            return new ZLinkSpotTimerRegistry(spotId, null, handlers, List.of(), "test", dispatch);
        }

        @Override
        ZLinkHandlerInstanceOwner createHandlerInstances() {
            return new ZLinkHandlerInstanceOwner(ZLinkHandlerActivator.reflection());
        }

        @Override
        CompletionStage<Void> destroyActorFromEntry(RoutingId nodeRid, ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        CompletionStage<Void> leaveActor(
                ZLinkActor actor,
                String source,
                boolean joining,
                java.util.function.Supplier<java.util.UUID> joiningRelocationId) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        CompletionStage<Boolean> closeSpot(String spotId, long objectGeneration) {
            userCloseRequests.incrementAndGet();
            userCloseGeneration.set(objectGeneration);
            userCloseSeen.complete(null);
            return userCloseResult;
        }

        @Override
        CompletionStage<Boolean> closeInstanceSpot(String spotId, long objectGeneration) {
            instanceCloseRequests.incrementAndGet();
            instanceCloseSeen.complete(null);
            return CompletableFuture.completedFuture(true);
        }

        @Override
        CompletionStage<Boolean> completeInstanceSpotClose(ZLinkInstanceSpotActivation activation) {
            return CompletableFuture.completedFuture(true);
        }

        @Override
        boolean isActorMember(String spotId, String actorId) {
            return true;
        }

        @Override
        boolean isActorAtSpot(String actorId, String spotId) {
            return true;
        }

        @Override
        Object deferredActorJoinRuntimeScope() {
            return new Object();
        }

        @Override
        <T> CompletionStage<T> runWithOutbound(
                DefaultSpotOutbound outbound, Supplier<CompletionStage<T>> operation) {
            return operation.get();
        }

        @Override
        CompletionStage<Void> runEntryDispatch(
                Object entryContext, Supplier<CompletionStage<Void>> operation) {
            return operation.get();
        }

        @Override
        CompletionStage<Void> runActorTimerDispatch(
                ZLinkActorDispatchTarget target,
                String actorId,
                Supplier<CompletionStage<Void>> operation) {
            return operation.get();
        }

        @Override
        CompletionStage<Void> enqueueActorDispatch(
                ZLinkActorDispatchTarget target,
                String actorId,
                Supplier<CompletionStage<Void>> operation,
                Runnable release,
                CompletableFuture<Void> admission,
                systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorReceived header,
                Message payload) {
            actorDispatchSubmissions.incrementAndGet();
            return target.executeActor(actorId, operation, admission);
        }

        @Override
        CompletionStage<Void> enqueueActorDispatch(
                ZLinkActorDispatchTarget target,
                String actorId,
                Supplier<WireRecord> acceptedJournalRecord,
                long acceptedJournalRecordSizeHint,
                Supplier<CompletionStage<Void>> operation,
                Runnable relocationRelease,
                CompletableFuture<Void> admission,
                systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorReceived header,
                Message payload) {
            actorDispatchSubmissions.incrementAndGet();
            return target.executeActorLazyRecord(
                    actorId,
                    acceptedJournalRecord,
                    acceptedJournalRecordSizeHint,
                    operation,
                    relocationRelease,
                    admission);
        }

        private static ZLinkBackendSpot backendSpot() {
            return (ZLinkBackendSpot)
                    Proxy.newProxyInstance(
                            ZLinkBackendSpot.class.getClassLoader(),
                            new Class<?>[] {ZLinkBackendSpot.class},
                            (proxy, method, arguments) ->
                                    switch (method.getName()) {
                                        case "spotId" -> "spot-a";
                                        case "lifecycleGeneration" -> 1L;
                                        case "name" -> "spot-a";
                                        case "toString" -> "test-backend-spot";
                                        case "hashCode" -> 1;
                                        case "equals" -> proxy == arguments[0];
                                        default -> defaultValue(method.getReturnType());
                                    });
        }

        private static Object defaultValue(Class<?> type) {
            if (!type.isPrimitive()) {
                return null;
            }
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
    }

    private static boolean lifecycleYieldAllowed(
            ZLinkUserSpotExecutionMode executionMode, boolean instanceSpot) {
        return DefaultSpotContext.lifecycleYieldAllowed(executionMode, instanceSpot);
    }
}
