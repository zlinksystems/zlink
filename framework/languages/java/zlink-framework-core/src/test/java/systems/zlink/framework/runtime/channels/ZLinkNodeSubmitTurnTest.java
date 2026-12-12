package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.*;

import static systems.zlink.framework.runtime.channels.ZLinkChannelSubmissionAssertions.assertSubmitFailure;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.channels.ZLinkRequestCall;
import systems.zlink.framework.channels.ZLinkSendCall;
import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendContext;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkChannelBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLaneTestAccess;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.messaging.ZLinkApplicationMetadata;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

final class ZLinkNodeSubmitTurnTest {
    private static final String CHANNEL = "orders";
    private static final RoutingId TARGET = RoutingId.from("target-node");
    private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(30);
    private static final IllegalStateException TERMINAL =
            new IllegalStateException("test terminal");

    private static void assertRemainingRequestBudget(Duration remaining, Duration original) {
        assertTrue(remaining.isPositive());
        assertTrue(remaining.compareTo(original) <= 0);
    }

    @Test
    void blockedLoggerDoesNotDelayPublicSendCompletion() throws Exception {
        var logger =
                java.util.logging.Logger.getLogger(
                        systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer.class
                                .getName());
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var completed = new CountDownLatch(1);
        var failure = new AtomicReference<Throwable>();
        var providerThread = new AtomicReference<Thread>();
        boolean parents = logger.getUseParentHandlers();
        var level = logger.getLevel();
        var handler =
                new java.util.logging.Handler() {
                    public void publish(java.util.logging.LogRecord record) {
                        providerThread.set(Thread.currentThread());
                        entered.countDown();
                        try {
                            release.await();
                        } catch (InterruptedException error) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(error);
                        }
                    }

                    public void flush() {}

                    public void close() {}
                };
        systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence.awaitIdle();
        logger.setUseParentHandlers(false);
        logger.setLevel(java.util.logging.Level.ALL);
        logger.addHandler(handler);
        try (Fixture f = new Fixture(null, true)) {
            f.register(DEFAULT_TIMEOUT);
            NodeProbe node = new NodeProbe(f.lane);
            f.runtime.registerSpotRouterNode(CHANNEL, node.node);
            Thread producer =
                    new Thread(
                            () -> {
                                try {
                                    f.send().submit().toCompletableFuture().join();
                                } catch (Throwable error) {
                                    failure.set(error);
                                } finally {
                                    completed.countDown();
                                }
                            },
                            "public-send-producer");
            try {
                producer.start();
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                assertTrue(
                        completed.await(1, TimeUnit.SECONDS),
                        "public send must complete before provider release");
                assertNull(failure.get());
                assertEquals(1, node.nodeSends.get());
                assertNotSame(producer, providerThread.get());
            } finally {
                release.countDown();
                producer.join(5000);
            }
        } finally {
            release.countDown();
            systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence.awaitIdle();
            logger.removeHandler(handler);
            logger.setUseParentHandlers(parents);
            logger.setLevel(level);
        }
    }

    @Test
    void buildersResolveTheNodeAndTimeoutAtSubmitAndPreserveCallOptions() throws Exception {
        try (Fixture f = new Fixture()) {
            NodeProbe oldNode = new NodeProbe(f.lane);
            NodeProbe newNode = new NodeProbe(f.lane);
            f.register(Duration.ofSeconds(2));
            f.runtime.registerSpotRouterNode(CHANNEL, oldNode.node);

            ZLinkRequestCall request = f.request().metadata("tenant", "blue");
            ZLinkSendCall send = f.send().metadata(Map.of("tenant", "blue"));

            f.register(Duration.ofSeconds(7));
            f.runtime.registerSpotRouterNode(CHANNEL, newNode.node);

            assertTerminal(request.submit(String.class));
            send.submit().toCompletableFuture().join();
            assertEquals(0, oldNode.nodeCalls());
            assertEquals(2, newNode.nodeCalls());
            assertRemainingRequestBudget(newNode.timeout.get(), Duration.ofSeconds(7));
            assertEquals(Map.of("tenant", "blue"), newNode.metadata.get());

            assertTerminal(f.request().timeout(Duration.ofSeconds(3)).submit(String.class));
            assertRemainingRequestBudget(newNode.timeout.get(), Duration.ofSeconds(3));

            assertThrows(
                    CompletionException.class,
                    () -> request.submit(String.class).toCompletableFuture().join());
            assertThrows(
                    CompletionException.class, () -> send.submit().toCompletableFuture().join());
        }
    }

    @Test
    void buildersCanPrecedeNodeRegistrationAndMissingRoutesKeepTheirErrorType() throws Exception {
        try (Fixture f = new Fixture()) {
            ZLinkRequestCall request = f.request();
            ZLinkSendCall send = f.send();
            NodeProbe node = new NodeProbe(f.lane);
            f.runtime.registerSpotRouterNode(CHANNEL, node.node);

            assertTerminal(request.submit(String.class));
            send.submit().toCompletableFuture().join();
            assertEquals(2, node.nodeCalls());
            assertRemainingRequestBudget(node.timeout.get(), DEFAULT_TIMEOUT);

            ZLinkRequestCall missingRequest = f.runtime.requestToNode("missing", TARGET, "request");
            ZLinkSendCall missingSend = f.runtime.sendToNode("missing", TARGET, "send");
            assertSubmitFailure(
                    ZLinkConfigurationException.class, () -> missingRequest.submit(String.class));
            assertSubmitFailure(ZLinkConfigurationException.class, missingSend::submit);
        }
    }

    @Test
    void routeAndMetadataRejectionReleaseTheSingleUsePayload() throws Exception {
        for (boolean configuredRouter : new boolean[] {false, true}) {
            try (Fixture f = new Fixture()) {
                if (configuredRouter) {
                    RouterProbe router = new RouterProbe(f.lane);
                    f.sockets.registerRouteRouter(CHANNEL, router.router);
                }
                ZLinkSendCall send = f.send().metadata(Map.of());
                ZLinkRequestCall request = f.request().metadata(Map.of());
                Message sendPayload = payloadMessage(send);
                Message requestPayload = payloadMessage(request);
                if (configuredRouter) {
                    assertSubmitFailure(UnsupportedOperationException.class, send::submit);
                    assertInstanceOf(
                            UnsupportedOperationException.class,
                            assertThrows(
                                            CompletionException.class,
                                            () ->
                                                    request.submit(String.class)
                                                            .toCompletableFuture()
                                                            .join())
                                    .getCause());
                } else {
                    assertSubmitFailure(ZLinkConfigurationException.class, send::submit);
                    assertSubmitFailure(
                            ZLinkConfigurationException.class, () -> request.submit(String.class));
                }
                assertTrue(
                        sendPayload.empty(),
                        "terminal send rejection must release encoded payload");
                assertTrue(
                        requestPayload.empty(),
                        "terminal request rejection must release encoded payload");
                assertThrows(
                        CompletionException.class,
                        () -> send.submit().toCompletableFuture().join());
                assertThrows(
                        CompletionException.class,
                        () -> request.submit(String.class).toCompletableFuture().join());
            }
        }
    }

    @Test
    void missingChannelReleasesSendAndRequestPayloadBeforeTerminalFailure() throws Exception {
        try (Fixture fixture = new Fixture()) {
            var send = fixture.runtime.sendToChannel("missing", "send");
            var request = fixture.runtime.requestToChannel("missing", "request");
            Message sendPayload = payloadMessage(send);
            Message requestPayload = payloadMessage(request);
            // Missing-route validation runs in the Registry submit turn; its stage retains the
            // original configuration exception and releases the encoded payload.
            assertSubmitFailure(ZLinkConfigurationException.class, send::submit);
            assertSubmitFailure(
                    ZLinkConfigurationException.class, () -> request.submit(String.class));
            assertTrue(sendPayload.empty());
            assertTrue(requestPayload.empty());
        }
    }

    @Test
    void explicitNullTimeoutIsRejectedWithoutSubmittingToBinding() throws Exception {
        try (Fixture f = new Fixture();
                Message part = Message.from("spot")) {
            NodeProbe node = new NodeProbe(f.lane);
            f.runtime.registerSpotRouterNode(CHANNEL, node.node);
            assertThrows(NullPointerException.class, () -> f.request().timeout(null));
            assertInstanceOf(
                    NullPointerException.class,
                    assertThrows(
                                    CompletionException.class,
                                    () ->
                                            f.runtime
                                                    .requestToSpotViaRouterChannel(
                                                            CHANNEL,
                                                            TARGET,
                                                            "target-spot",
                                                            List.of(part),
                                                            null,
                                                            null)
                                                    .toCompletableFuture()
                                                    .join())
                            .getCause());
            assertEquals(0, node.nodeCalls());
            assertEquals(0, node.spotCalls());
        }
    }

    @Test
    void nodeRequestAndSendStartBindingInTheRegistryTurnIncludingAnExistingTurn() throws Exception {
        for (boolean alreadyOnLane : new boolean[] {false, true}) {
            try (Fixture f = new Fixture()) {
                NodeProbe node = new NodeProbe(f.lane);
                node.onNodeBinding = () -> assertSame(f.lane, ZLinkStateLane.current());
                f.runtime.registerSpotRouterNode(CHANNEL, node.node);

                CompletionStage<String> reply =
                        alreadyOnLane
                                ? f.lane.runAsync(() -> f.request().submit(String.class))
                                        .toCompletableFuture()
                                        .join()
                                : f.request().submit(String.class);
                CompletionStage<Void> admission =
                        alreadyOnLane
                                ? f.lane.runAsync(() -> f.send().submit())
                                        .toCompletableFuture()
                                        .join()
                                : f.send().submit();

                assertTerminal(reply);
                admission.toCompletableFuture().join();
                assertEquals(2, node.nodeCalls());
            }
        }
    }

    @Test
    void requestAndSendToAnotherSourceOwnerSubmitBeforeCallerLaneReturns() throws Exception {
        for (boolean request : new boolean[] {false, true}) {
            var sourceExecutor = new HeldExecutor();
            var sourceOwner = new ZLinkStateLane(sourceExecutor);
            try (Fixture f = new Fixture(null, false, sourceOwner)) {
                NodeProbe node = new NodeProbe(sourceOwner);
                f.runtime.registerSpotRouterNode(CHANNEL, node.node);

                try {
                    CompletionStage<?> submission =
                            f.lane.runAsync(
                                            () -> {
                                                CompletionStage<?> submitted =
                                                        request
                                                                ? f.request().submit(String.class)
                                                                : f.send().submit();
                                                assertEquals(
                                                        1,
                                                        node.nodeCalls(),
                                                        "the source owner must start the binding submission before return");
                                                return submitted;
                                            })
                                    .toCompletableFuture()
                                    .join();
                    if (request) assertTerminal(submission);
                    else submission.toCompletableFuture().join();
                } finally {
                    sourceExecutor.release();
                }
            }
        }
    }

    @Test
    void contendedSourceSubmissionsDrainTogetherAndFinishBindingBeforeReturning() throws Exception {
        var sourceExecutor = new HeldExecutor();
        var onExecutor = new ThreadLocal<Boolean>();
        var sourceOwner =
                new ZLinkStateLane(
                        command ->
                                sourceExecutor.execute(
                                        () -> {
                                            onExecutor.set(true);
                                            try {
                                                command.run();
                                            } finally {
                                                onExecutor.remove();
                                            }
                                        }));
        var hold = new CompletableFuture<Void>();
        var bindingOrder = new java.util.concurrent.CopyOnWriteArrayList<Integer>();
        var bindingExecutionContexts = new java.util.concurrent.CopyOnWriteArrayList<Boolean>();
        var completions = new AtomicInteger();
        try (Fixture f = new Fixture(null, false, sourceOwner);
                var callers = Executors.newFixedThreadPool(8)) {
            NodeProbe node = new NodeProbe(sourceOwner);
            node.onNodeBinding =
                    () -> {
                        assertSame(sourceOwner, ZLinkStateLane.current());
                        bindingExecutionContexts.add(Boolean.TRUE.equals(onExecutor.get()));
                        bindingOrder.add(Integer.valueOf(node.metadata.get().get("sequence")));
                    };
            f.runtime.registerSpotRouterNode(CHANNEL, node.node);
            assertTrue(sourceOwner.tryPost(() -> hold));
            sourceExecutor.pending.remove().run();
            var submitted = new java.util.ArrayList<java.util.concurrent.Future<?>>();
            try {
                for (int index = 0; index < 8; index++) {
                    int sequence = index;
                    submitted.add(
                            callers.submit(
                                    () -> {
                                        var call =
                                                f.send()
                                                        .metadata(
                                                                "sequence",
                                                                Integer.toString(sequence));
                                        var result = call.submit();
                                        assertTrue(
                                                bindingOrder.contains(sequence),
                                                "the caller must observe its binding attempt before return");
                                        result.whenComplete(
                                                        (value, failure) ->
                                                                completions.incrementAndGet())
                                                .toCompletableFuture()
                                                .join();
                                    }));
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                    while (ZLinkStateLaneTestAccess.queuedTurnCount(sourceOwner) < index + 1
                            && System.nanoTime() < deadline) Thread.yield();
                    assertEquals(index + 1, ZLinkStateLaneTestAccess.queuedTurnCount(sourceOwner));
                    assertFalse(submitted.getLast().isDone());
                }
                hold.complete(null);
                sourceExecutor.release();
                for (var result : submitted) result.get(5, TimeUnit.SECONDS);
                assertEquals(java.util.stream.IntStream.range(0, 8).boxed().toList(), bindingOrder);
                assertEquals(8, completions.get(), "each caller completes once");
                assertEquals(8, node.nodeSends.get());
                assertEquals(
                        java.util.Collections.nCopies(8, true),
                        bindingExecutionContexts,
                        "queued source work must progress on the owner executor");
            } finally {
                hold.complete(null);
                sourceExecutor.release();
                callers.shutdown();
                assertTrue(callers.awaitTermination(5, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    void busyRegistryLaneFinishesFirstBindingAttemptBeforeSubmitReturns() throws Exception {
        for (boolean request : new boolean[] {false, true}) {
            try (Fixture f = new Fixture();
                    var workers = Executors.newVirtualThreadPerTaskExecutor()) {
                NodeProbe node = new NodeProbe(f.lane);
                f.runtime.registerSpotRouterNode(CHANNEL, node.node);
                CountDownLatch turnEntered = new CountDownLatch(1);
                CountDownLatch releaseTurn = new CountDownLatch(1);
                CompletionStage<Void> occupied =
                        f.lane.runAsync(
                                () -> {
                                    turnEntered.countDown();
                                    await(releaseTurn);
                                });
                try {
                    await(turnEntered);
                    var submission =
                            workers.submit(
                                    () ->
                                            request
                                                    ? f.request().submit(String.class)
                                                    : f.send().submit());
                    awaitQueued(f.lane);
                    assertFalse(
                            submission.isDone(), "submit must wait for its first binding attempt");
                    assertEquals(0, node.nodeCalls());
                    releaseTurn.countDown();
                    CompletionStage<?> completion = submission.get(5, TimeUnit.SECONDS);
                    assertEquals(1, node.nodeCalls());
                    if (request) assertTerminal(completion);
                    else completion.toCompletableFuture().join();
                } finally {
                    releaseTurn.countDown();
                    occupied.toCompletableFuture().join();
                }
            }
        }
    }

    @Test
    void laneRejectionPreservesItsCauseForCallbackAndReturnedStage() throws Exception {
        try (Fixture f = new Fixture()) {
            var rejection = new ZLinkConfigurationException("rejection callback failed");
            var callbackFailure = new AtomicReference<Throwable>();
            var callbacks = new AtomicInteger();
            CompletionStage<Void> result =
                    f.sockets.submitToNode(
                            "missing",
                            null,
                            DEFAULT_TIMEOUT,
                            (router, timeout) -> CompletableFuture.completedFuture(null),
                            (node, timeout) -> CompletableFuture.completedFuture(null),
                            failure -> {
                                if (callbacks.incrementAndGet() == 1) throw rejection;
                                callbackFailure.set(failure);
                            });

            assertEquals(2, callbacks.get());
            assertSame(rejection, callbackFailure.get());
            assertSame(
                    rejection,
                    assertThrows(
                                    CompletionException.class,
                                    () -> result.toCompletableFuture().join())
                            .getCause());
        }
    }

    @Test
    void nodeAndDirectSpotSubmissionsUseExactlyOneRegistryTurn() throws Exception {
        for (boolean alreadyOnLane : new boolean[] {false, true}) {
            CountingDirectExecutor executor = new CountingDirectExecutor();
            try (Fixture f = new Fixture(executor);
                    Message requestPart = Message.from("spot-request");
                    Message sendPart = Message.from("spot-send")) {
                NodeProbe node = new NodeProbe(f.lane);
                node.onNodeBinding = () -> assertSame(f.lane, ZLinkStateLane.current());
                node.onSpotBinding = () -> assertSame(f.lane, ZLinkStateLane.current());
                f.runtime.registerSpotRouterNode(CHANNEL, node.node);

                CompletionStage<String> nodeReply =
                        submitAndAssertOneRegistryTurn(
                                f,
                                executor,
                                alreadyOnLane,
                                "requestToNode",
                                () -> f.request().submit(String.class));
                assertTerminal(nodeReply);

                CompletionStage<Void> nodeAdmission =
                        submitAndAssertOneRegistryTurn(
                                f, executor, alreadyOnLane, "sendToNode", () -> f.send().submit());
                nodeAdmission.toCompletableFuture().join();

                CompletionStage<List<Message>> spotReply =
                        submitAndAssertOneRegistryTurn(
                                f,
                                executor,
                                alreadyOnLane,
                                "requestToSpotViaRouterChannel",
                                () ->
                                        f.runtime.requestToSpotViaRouterChannel(
                                                CHANNEL,
                                                TARGET,
                                                "target-spot",
                                                List.of(requestPart),
                                                Duration.ofSeconds(3),
                                                null));
                assertTerminal(spotReply);

                CompletionStage<Void> spotAdmission =
                        submitAndAssertOneRegistryTurn(
                                f,
                                executor,
                                alreadyOnLane,
                                "sendToSpotViaRouterChannel",
                                () ->
                                        f.runtime.sendToSpotViaRouterChannel(
                                                CHANNEL,
                                                TARGET,
                                                "target-spot",
                                                0L,
                                                0L,
                                                List.of(sendPart)));
                spotAdmission.toCompletableFuture().join();
                assertEquals(2, node.nodeCalls());
                assertEquals(1, node.spotRequests.get());
                assertEquals(1, node.spotSends.get());
            }
        }
    }

    @Test
    void routeRouterKeepsPriorityAndSubmitsSynchronously() throws Exception {
        try (Fixture f = new Fixture()) {
            NodeProbe node = new NodeProbe(f.lane);
            RouterProbe router = new RouterProbe(f.lane);
            f.register(Duration.ofSeconds(4));
            f.runtime.registerSpotRouterNode(CHANNEL, node.node);
            f.sockets.registerRouteRouter(CHANNEL, router.router);

            assertTerminal(f.request().submit(String.class));
            f.send().submit().toCompletableFuture().join();

            assertEquals(0, node.nodeCalls());
            assertEquals(1, router.requests.get());
            assertEquals(1, router.sends.get());
            assertRemainingRequestBudget(router.timeout.get(), Duration.ofSeconds(4));
        }
    }

    @Test
    void nodeReplacementCannotInterleaveBetweenSelectionAndBindingSubmit() throws Exception {
        for (boolean request : new boolean[] {false, true}) {
            try (Fixture f = new Fixture();
                    var workers = Executors.newVirtualThreadPerTaskExecutor()) {
                CountDownLatch bindingEntered = new CountDownLatch(1);
                CountDownLatch releaseBinding = new CountDownLatch(1);
                NodeProbe oldNode = new NodeProbe(f.lane);
                NodeProbe newNode = new NodeProbe(f.lane);
                oldNode.onNodeBinding =
                        () -> {
                            assertSame(f.lane, ZLinkStateLane.current());
                            bindingEntered.countDown();
                            await(releaseBinding);
                        };
                f.register(Duration.ofSeconds(2));
                f.runtime.registerSpotRouterNode(CHANNEL, oldNode.node);

                var submission =
                        workers.submit(
                                () ->
                                        request
                                                ? f.request().submit(String.class)
                                                : f.send().submit());
                try {
                    await(bindingEntered);
                    var replacement =
                            workers.submit(
                                    () -> {
                                        f.register(Duration.ofSeconds(7));
                                        f.runtime.registerSpotRouterNode(CHANNEL, newNode.node);
                                    });
                    awaitQueued(f.lane);
                    assertFalse(replacement.isDone());
                    releaseBinding.countDown();

                    CompletionStage<?> completion = submission.get(5, TimeUnit.SECONDS);
                    if (request) {
                        assertTerminal(completion);
                    } else {
                        completion.toCompletableFuture().join();
                    }
                    replacement.get(5, TimeUnit.SECONDS);
                    if (request) {
                        assertRemainingRequestBudget(oldNode.timeout.get(), Duration.ofSeconds(2));
                    }
                    assertTerminal(f.request().submit(String.class));
                    assertRemainingRequestBudget(newNode.timeout.get(), Duration.ofSeconds(7));
                    assertEquals(1, oldNode.nodeCalls());
                    assertEquals(1, newNode.nodeCalls());
                } finally {
                    releaseBinding.countDown();
                }
            }
        }
    }

    @Test
    void unfinishedNodeRequestDoesNotHoldTheRegistryLane() throws Exception {
        try (Fixture f = new Fixture();
                var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            NodeProbe oldNode = new NodeProbe(f.lane);
            NodeProbe newNode = new NodeProbe(f.lane);
            oldNode.pendingNodeRequest = true;
            f.runtime.registerSpotRouterNode(CHANNEL, oldNode.node);

            CompletionStage<String> request = f.request().submit(String.class);
            CompletableFuture<ZLinkBackendReceived> binding = oldNode.pendingBinding.get();
            assertNotNull(binding);
            assertFalse(request.toCompletableFuture().isDone());

            var replacement =
                    workers.submit(() -> f.runtime.registerSpotRouterNode(CHANNEL, newNode.node));
            replacement.get(5, TimeUnit.SECONDS);
            f.send().submit().toCompletableFuture().join();
            assertEquals(1, newNode.nodeCalls());

            binding.completeExceptionally(TERMINAL);
            assertTerminal(request);
        }
    }

    @Test
    void directSpotRequestAndSendStartBindingInTheRegistryTurnIncludingAnExistingTurn()
            throws Exception {
        for (boolean alreadyOnLane : new boolean[] {false, true}) {
            try (Fixture f = new Fixture();
                    Message requestPart = Message.from("spot-request");
                    Message sendPart = Message.from("spot-send")) {
                NodeProbe node = new NodeProbe(f.lane);
                node.onSpotBinding = () -> assertSame(f.lane, ZLinkStateLane.current());
                f.runtime.registerSpotRouterNode(CHANNEL, node.node);

                CompletionStage<List<Message>> reply =
                        alreadyOnLane
                                ? f.lane.runAsync(
                                                () ->
                                                        f.runtime.requestToSpotViaRouterChannel(
                                                                CHANNEL,
                                                                TARGET,
                                                                "target-spot",
                                                                List.of(requestPart),
                                                                Duration.ofSeconds(3),
                                                                null))
                                        .toCompletableFuture()
                                        .join()
                                : f.runtime.requestToSpotViaRouterChannel(
                                        CHANNEL,
                                        TARGET,
                                        "target-spot",
                                        List.of(requestPart),
                                        Duration.ofSeconds(3),
                                        null);
                CompletionStage<Void> admission =
                        alreadyOnLane
                                ? f.lane.runAsync(
                                                () ->
                                                        f.runtime.sendToSpotViaRouterChannel(
                                                                CHANNEL,
                                                                TARGET,
                                                                "target-spot",
                                                                0L,
                                                                0L,
                                                                List.of(sendPart)))
                                        .toCompletableFuture()
                                        .join()
                                : f.runtime.sendToSpotViaRouterChannel(
                                        CHANNEL, TARGET, "target-spot", 0L, 0L, List.of(sendPart));

                assertTerminal(reply);
                admission.toCompletableFuture().join();
                assertEquals(1, node.spotRequests.get());
                assertEquals(1, node.spotSends.get());
                assertRemainingRequestBudget(node.timeout.get(), Duration.ofSeconds(3));
            }
        }
    }

    @Test
    void spotNodeReplacementCannotInterleaveBetweenSelectionAndBindingSubmit() throws Exception {
        for (boolean request : new boolean[] {false, true}) {
            try (Fixture f = new Fixture();
                    var workers = Executors.newVirtualThreadPerTaskExecutor();
                    Message part = Message.from("spot")) {
                CountDownLatch bindingEntered = new CountDownLatch(1);
                CountDownLatch releaseBinding = new CountDownLatch(1);
                NodeProbe oldNode = new NodeProbe(f.lane);
                NodeProbe newNode = new NodeProbe(f.lane);
                oldNode.onSpotBinding =
                        () -> {
                            assertSame(f.lane, ZLinkStateLane.current());
                            bindingEntered.countDown();
                            await(releaseBinding);
                        };
                f.runtime.registerSpotRouterNode(CHANNEL, oldNode.node);

                var submission =
                        workers.submit(
                                () ->
                                        request
                                                ? f.runtime.requestToSpotViaRouterChannel(
                                                        CHANNEL,
                                                        TARGET,
                                                        "target-spot",
                                                        List.of(part),
                                                        Duration.ofSeconds(3),
                                                        null)
                                                : f.runtime.sendToSpotViaRouterChannel(
                                                        CHANNEL,
                                                        TARGET,
                                                        "target-spot",
                                                        0L,
                                                        0L,
                                                        List.of(part)));
                try {
                    await(bindingEntered);
                    var replacement =
                            workers.submit(
                                    () -> f.runtime.registerSpotRouterNode(CHANNEL, newNode.node));
                    awaitQueued(f.lane);
                    assertFalse(replacement.isDone());
                    releaseBinding.countDown();

                    CompletionStage<?> completion = submission.get(5, TimeUnit.SECONDS);
                    if (request) {
                        assertTerminal(completion);
                    } else {
                        completion.toCompletableFuture().join();
                    }
                    replacement.get(5, TimeUnit.SECONDS);
                    try (Message next = Message.from("next")) {
                        f.runtime
                                .sendToSpotViaRouterChannel(
                                        CHANNEL, TARGET, "target-spot", 0L, 0L, List.of(next))
                                .toCompletableFuture()
                                .join();
                    }
                    assertEquals(1, oldNode.spotCalls());
                    assertEquals(1, newNode.spotCalls());
                } finally {
                    releaseBinding.countDown();
                }
            }
        }
    }

    private static void assertTerminal(CompletionStage<?> stage) {
        assertSame(
                TERMINAL,
                assertThrows(CompletionException.class, () -> stage.toCompletableFuture().join())
                        .getCause());
    }

    private static <T> T submitAndAssertOneRegistryTurn(
            Fixture fixture,
            CountingDirectExecutor executor,
            boolean alreadyOnLane,
            String operation,
            Supplier<T> submission) {
        int before = executor.turns();
        T result =
                alreadyOnLane
                        ? fixture.lane.runAsync(submission).toCompletableFuture().join()
                        : submission.get();
        // 01-execution/06-state-ownership-and-lanes.ko.md:149: selection and binding submit share
        // the owner gate.
        // An idle lane claims inline; only the outer runAsync schedules an executor turn.
        assertEquals(before + (alreadyOnLane ? 1 : 0), executor.turns(), operation);
        return result;
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(5, TimeUnit.SECONDS));
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new AssertionError(failure);
        }
    }

    private static void awaitQueued(ZLinkStateLane lane) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        do {
            if (ZLinkStateLaneTestAccess.queuedTurnCount(lane) > 0) break;
            Thread.yield();
        } while (System.nanoTime() < deadline);
        assertTrue(
                ZLinkStateLaneTestAccess.queuedTurnCount(lane) > 0,
                "the replacement must be queued behind the submission turn");
    }

    private static Message payloadMessage(Object call) throws Exception {
        ZLinkFrameworkMultipartView payload;
        if (call instanceof RouteSendCall send) payload = send.payload;
        else if (call instanceof RouteRequestCall request) payload = request.payload;
        else if (call instanceof ChannelSendCall send) payload = send.payload;
        else if (call instanceof ChannelRequestCall request) payload = request.payload;
        else throw new AssertionError("unexpected channel call " + call.getClass().getName());
        return payload.getFirst();
    }

    private static Object defaultValue(Class<?> type) {
        if (type == void.class) {
            return null;
        }
        if (!type.isPrimitive()) {
            return null;
        }
        if (type == boolean.class) {
            return false;
        }
        if (type == int.class) {
            return 0;
        }
        if (type == long.class) {
            return 0L;
        }
        throw new AssertionError("unexpected primitive proxy method: " + type);
    }

    private static final class Fixture implements AutoCloseable {
        final ZLinkChannelRuntime runtime;
        final ZLinkChannelSocketRegistry sockets;
        final ZLinkStateLane lane;

        Fixture() throws Exception {
            this(null);
        }

        Fixture(Executor laneExecutor) throws Exception {
            this(laneExecutor, false);
        }

        Fixture(Executor laneExecutor, boolean trace) throws Exception {
            this(laneExecutor, trace, null);
        }

        Fixture(Executor laneExecutor, boolean trace, ZLinkStateLane operationOwner)
                throws Exception {
            DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
            if (trace)
                options.configureDispatch()
                        .messageFlow(
                                systems.zlink.framework.configuration.ZLinkMessageFlowLogMode
                                        .NORMAL);
            options.setDefaultRequestTimeout(DEFAULT_TIMEOUT);
            lane = laneExecutor == null ? new ZLinkStateLane() : new ZLinkStateLane(laneExecutor);
            runtime =
                    new ZLinkChannelRuntime(
                            new EmptyBackend(),
                            options.registration(),
                            new ZLinkJsonMessageSerializer(),
                            operationOwner == null ? lane : operationOwner);
            sockets = runtime.sockets;
        }

        void register(Duration timeout) {
            ChannelRegistration registration =
                    new ChannelRegistration(CHANNEL, ChannelKind.ROUTE_MESH);
            registration.setDefaultRequestTimeout(timeout);
            sockets.registerChannel(registration);
        }

        ZLinkRequestCall request() {
            return runtime.requestToNode(CHANNEL, TARGET, "request");
        }

        ZLinkSendCall send() {
            return runtime.sendToNode(CHANNEL, TARGET, "send");
        }

        @Override
        public void close() {
            runtime.close();
        }
    }

    private static final class CountingDirectExecutor implements Executor {
        private final AtomicInteger turns = new AtomicInteger();
        private final ThreadLocal<Integer> depth = ThreadLocal.withInitial(() -> 0);

        @Override
        public void execute(Runnable command) {
            int currentDepth = depth.get();
            // A completed lane item schedules its drain continuation recursively.
            // Both executor calls belong to the same externally submitted turn.
            if (currentDepth == 0) {
                turns.incrementAndGet();
            }
            depth.set(currentDepth + 1);
            try {
                command.run();
            } finally {
                if (currentDepth == 0) {
                    depth.remove();
                } else {
                    depth.set(currentDepth);
                }
            }
        }

        int turns() {
            return turns.get();
        }
    }

    private static final class HeldExecutor implements Executor {
        private final Queue<Runnable> pending = new ConcurrentLinkedQueue<>();
        private volatile boolean released;

        @Override
        public void execute(Runnable command) {
            if (released) {
                command.run();
                return;
            }
            pending.add(command);
            if (released && pending.remove(command)) command.run();
        }

        void release() {
            released = true;
            Runnable command;
            while ((command = pending.poll()) != null) command.run();
        }
    }

    private static final class NodeProbe {
        private static final RoutingId SOURCE = RoutingId.from("source-node");
        final AtomicInteger nodeRequests = new AtomicInteger();
        final AtomicInteger nodeSends = new AtomicInteger();
        final AtomicInteger spotRequests = new AtomicInteger();
        final AtomicInteger spotSends = new AtomicInteger();
        final AtomicReference<Duration> timeout = new AtomicReference<>();
        final AtomicReference<Map<String, String>> metadata = new AtomicReference<>();
        final AtomicReference<CompletableFuture<ZLinkBackendReceived>> pendingBinding =
                new AtomicReference<>();
        final ZLinkInternalSpotNode node;
        Runnable onNodeBinding = () -> {};
        Runnable onSpotBinding = () -> {};
        boolean pendingNodeRequest;

        NodeProbe(ZLinkStateLane lane) {
            Object spot =
                    Proxy.newProxyInstance(
                            getClass().getClassLoader(),
                            new Class<?>[] {
                                systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpot
                                        .class
                            },
                            (proxy, method, args) -> {
                                if (method.getName().equals("sendToSpot") && args.length == 5) {
                                    spotSends.incrementAndGet();
                                    onSpotBinding.run();
                                    return CompletableFuture.completedFuture(null);
                                }
                                if (method.getName().equals("requestToSpot")) {
                                    var operations = (ZLinkServiceOperationRegistry) args[6];
                                    var operation =
                                            (ZLinkServiceOperationRegistry.Operation<?>) args[7];
                                    timeout.set(operations.remainingTimeout(operation.id()));
                                    assertEquals(1, operations.pendingCount());
                                    spotRequests.incrementAndGet();
                                    onSpotBinding.run();
                                    return CompletableFuture.failedFuture(TERMINAL);
                                }
                                return defaultValue(method.getReturnType());
                            });
            node =
                    (ZLinkInternalSpotNode)
                            Proxy.newProxyInstance(
                                    getClass().getClassLoader(),
                                    new Class<?>[] {ZLinkInternalSpotNode.class},
                                    (proxy, method, args) -> {
                                        switch (method.getName()) {
                                            case "routingId":
                                                return SOURCE;
                                            case "sourceTransportLane":
                                                return lane;
                                            case "classifyNodeSendTarget":
                                                return Optional.empty();
                                            case "entrySpot":
                                                return spot;
                                            case "sendToNode":
                                                if (args.length == 3) {
                                                    metadata.set(
                                                            ZLinkApplicationMetadata.values(
                                                                    (MetadataFrame) args[1]));
                                                    nodeSends.incrementAndGet();
                                                    onNodeBinding.run();
                                                    return CompletableFuture.completedFuture(null);
                                                }
                                                break;
                                            case "requestToNode":
                                                if (args.length == 8) {
                                                    timeout.set((Duration) args[3]);
                                                    metadata.set(
                                                            ZLinkApplicationMetadata.values(
                                                                    (MetadataFrame) args[1]));
                                                    ZLinkServiceOperationRegistry operations =
                                                            (ZLinkServiceOperationRegistry) args[4];
                                                    UUID operationId = (UUID) args[5];
                                                    operations.<ZLinkBackendReceived>submitTerminal(
                                                            operationId,
                                                            (Duration) args[3],
                                                            terminal -> {
                                                                assertEquals(
                                                                        1,
                                                                        operations.pendingCount());
                                                                nodeRequests.incrementAndGet();
                                                                onNodeBinding.run();
                                                                if (pendingNodeRequest) {
                                                                    CompletableFuture<
                                                                                    ZLinkBackendReceived>
                                                                            pending =
                                                                                    new CompletableFuture<>();
                                                                    pendingBinding.set(pending);
                                                                    pending.whenComplete(terminal);
                                                                    return pending;
                                                                }
                                                                terminal.accept(null, TERMINAL);
                                                                return null;
                                                            },
                                                            ZLinkBackendReceived::close,
                                                            (ZLinkServiceOperationRegistry
                                                                                    .Operation<
                                                                            ?>)
                                                                    args[7]);
                                                    return null;
                                                }
                                                break;
                                            default:
                                                break;
                                        }
                                        return defaultValue(method.getReturnType());
                                    });
        }

        int nodeCalls() {
            return nodeRequests.get() + nodeSends.get();
        }

        int spotCalls() {
            return spotRequests.get() + spotSends.get();
        }
    }

    private static final class RouterProbe {
        final AtomicInteger requests = new AtomicInteger();
        final AtomicInteger sends = new AtomicInteger();
        final AtomicReference<Duration> timeout = new AtomicReference<>();
        final ZLinkBackendRouterSocket router;

        RouterProbe(ZLinkStateLane lane) {
            router =
                    (ZLinkBackendRouterSocket)
                            Proxy.newProxyInstance(
                                    getClass().getClassLoader(),
                                    new Class<?>[] {ZLinkBackendRouterSocket.class},
                                    (proxy, method, args) -> {
                                        if (method.isDefault()
                                                && method.getName().equals("requestTo"))
                                            return java.lang.reflect.InvocationHandler
                                                    .invokeDefault(proxy, method, args);
                                        if (method.getName().equals("send")) {
                                            assertNull(ZLinkStateLane.current());
                                            sends.incrementAndGet();
                                            return CompletableFuture.completedFuture(null);
                                        }
                                        if (method.getName().equals("request")) {
                                            // This fixture uses the registry lane as request owner.
                                            assertSame(lane, ZLinkStateLane.current());
                                            requests.incrementAndGet();
                                            timeout.set((Duration) args[2]);
                                            return CompletableFuture.failedFuture(TERMINAL);
                                        }
                                        if (method.getName().equals("name")) {
                                            return "test-router";
                                        }
                                        return defaultValue(method.getReturnType());
                                    });
        }
    }

    private static final class EmptyBackend implements ZLinkChannelBackendAdapter {
        private final ZLinkBackendContext context =
                (ZLinkBackendContext)
                        Proxy.newProxyInstance(
                                getClass().getClassLoader(),
                                new Class<?>[] {ZLinkBackendContext.class},
                                (proxy, method, args) ->
                                        method.getName().equals("name")
                                                ? "test-context"
                                                : defaultValue(method.getReturnType()));

        @Override
        public ZLinkBackendContext createContext() {
            return context;
        }

        @Override
        public systems.zlink.framework.runtime.internal.backend.ZLinkBackendDealerSocket
                createDealerSocket(ZLinkBackendContext context) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkBackendRouterSocket createRouterSocket(ZLinkBackendContext context) {
            throw new UnsupportedOperationException();
        }

        @Override
        public systems.zlink.framework.runtime.internal.backend.ZLinkBackendPublisherSocket
                createPublisherSocket(ZLinkBackendContext context, Duration sendTimeout) {
            throw new UnsupportedOperationException();
        }

        @Override
        public systems.zlink.framework.runtime.internal.backend.ZLinkBackendSubscriberSocket
                createSubscriberSocket(ZLinkBackendContext context) {
            throw new UnsupportedOperationException();
        }
    }
}
