package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.channels.ZLinkRequestCall;
import systems.zlink.framework.channels.ZLinkSendCall;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendDealerSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLaneTestAccess;
import systems.zlink.framework.runtime.internal.locations.ZLinkClientServerServerDescriptor;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

final class ZLinkChannelSubmitTurnTest {
    private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(30);
    private static final IllegalStateException TERMINAL =
            new IllegalStateException("test terminal");

    @Test
    void buildersUseTheRegistrationNodeAndDefaultTimeoutAtSubmit() throws Exception {
        try (Fixture f = new Fixture()) {
            AtomicInteger oldCalls = new AtomicInteger();
            AtomicInteger newCalls = new AtomicInteger();
            AtomicReference<Duration> observedTimeout = new AtomicReference<>();
            f.sockets.registerSpotRouterNode("orders", f.node(oldCalls, observedTimeout, () -> {}));
            f.register(Duration.ofSeconds(2));
            ZLinkRequestCall request = f.request();
            ZLinkSendCall send = f.send();
            f.register(Duration.ofSeconds(7));
            f.sockets.registerSpotRouterNode("orders", f.node(newCalls, observedTimeout, () -> {}));

            assertTerminal(request.submit(String.class));
            assertTrue(observedTimeout.get().compareTo(Duration.ofSeconds(7)) <= 0);
            observedTimeout.set(null);
            send.submit().toCompletableFuture().join();
            assertEquals(0, oldCalls.get(), "builders must not capture the old node");
            assertEquals(2, newCalls.get());
            assertNull(observedTimeout.get());
            assertTerminal(f.request().timeout(Duration.ofSeconds(3)).submit(String.class));
            assertTrue(observedTimeout.get().compareTo(Duration.ofSeconds(3)) <= 0);
        }
    }

    @Test
    void buildersCanPrecedeRegistrationAndShareTheSingleUseGate() throws Exception {
        try (Fixture f = new Fixture()) {
            ZLinkRequestCall request = f.request();
            ZLinkSendCall send = f.send();
            AtomicInteger calls = new AtomicInteger();
            f.sockets.registerSpotRouterNode(
                    "orders", f.node(calls, new AtomicReference<>(), () -> {}));
            assertTerminal(request.timeout(Duration.ofSeconds(1)).submit(String.class));
            send.metadata("key", "value").submit().toCompletableFuture().join();
            assertThrows(
                    CompletionException.class,
                    () -> request.submit(String.class).toCompletableFuture().join());
            assertThrows(
                    CompletionException.class, () -> send.submit().toCompletableFuture().join());
            assertEquals(2, calls.get());
        }
    }

    @Test
    void clientServerMetadataIncludingAnEmptyMapUsesNormalReadinessAdmission() throws Exception {
        for (Map<String, String> values :
                java.util.List.of(Map.<String, String>of(), Map.of("key", "value"))) {
            try (Fixture f = new Fixture()) {
                ChannelRegistration channel =
                        new ChannelRegistration("orders", ChannelKind.CLIENT_SERVER);
                channel.enableClient();
                f.sockets.registerChannel(channel);
                CompletableFuture<Void> pendingSend = new CompletableFuture<>();
                CountDownLatch pollerStopped = new CountDownLatch(1);
                ZLinkBackendDealerSocket dealer =
                        (ZLinkBackendDealerSocket)
                                Proxy.newProxyInstance(
                                        getClass().getClassLoader(),
                                        new Class<?>[] {ZLinkBackendDealerSocket.class},
                                        (proxy, method, args) -> {
                                            if (method.getName().equals("waitForClientServerEvents")) {
                                                Duration wait = (Duration) args[0];
                                                try {
                                                    return pollerStopped.await(
                                                                    Math.max(1L, wait.toMillis()),
                                                                    TimeUnit.MILLISECONDS)
                                                            ? ZLinkBackendDealerSocket
                                                                    .EVENT_OWNER_WAKE
                                                            : 0;
                                                } catch (InterruptedException interrupted) {
                                                    Thread.currentThread().interrupt();
                                                    return 0;
                                                }
                                            }
                                            if (method.getName().equals("signalClientServerPoller")) {
                                                pollerStopped.countDown();
                                                return null;
                                            }
                                            if (method.isDefault()
                                                    && method.getName().equals("sendDirect"))
                                                return java.lang.reflect.InvocationHandler
                                                        .invokeDefault(proxy, method, args);
                                            if (method.getName().equals("send")) return pendingSend;
                                            if (method.getName().equals("submitRequestDirect")) {
                                                CompletableFuture<Void> admitted =
                                                        new CompletableFuture<>();
                                                CompletableFuture<java.util.List<Message>> reply =
                                                        new CompletableFuture<>();
                                                return new systems.zlink.contracts.messaging
                                                        .RequestSubmission() {
                                                    @Override
                                                    public systems.zlink.contracts.sockets
                                                                    .SubmitResult
                                                            result() {
                                                        return systems.zlink.contracts.sockets
                                                                .SubmitResult.BACKPRESSURED;
                                                    }

                                                    @Override
                                                    public CompletionStage<Void> admitted() {
                                                        return admitted;
                                                    }

                                                    @Override
                                                    public CompletionStage<java.util.List<Message>>
                                                            reply() {
                                                        return reply;
                                                    }
                                                };
                                            }
                                            if (method.getName().equals("close")) {
                                                pollerStopped.countDown();
                                                pendingSend.completeExceptionally(
                                                        new systems.zlink.contracts.errors
                                                                .ZlinkSubmitException(
                                                                systems.zlink.contracts.sockets
                                                                        .SubmitResult.TERMINATED));
                                                return null;
                                            }
                                            return null;
                                        });
                f.sockets.registerClientServerClient(
                        "orders",
                        new ZLinkClientServerClientRuntime(
                                "orders",
                                dealer,
                                f.sockets::signalTopologyChanged,
                                (ignoredChannel, ignoredFailure) -> {},
                                System::nanoTime));
                ZLinkSendCall send = f.send().metadata(values);
                ZLinkRequestCall request = f.request().metadata(values);
                var pending = send.submit().toCompletableFuture();
                assertFalse(pending.isDone());
                assertEquals(
                        systems.zlink.framework.errors.ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                        assertInstanceOf(
                                        systems.zlink.framework.errors.ZLinkFrameworkException
                                                .class,
                                        assertThrows(
                                                        CompletionException.class,
                                                        () ->
                                                                request.timeout(
                                                                                Duration.ofMillis(
                                                                                        50))
                                                                        .submit(String.class)
                                                                        .toCompletableFuture()
                                                                        .join())
                                                .getCause())
                                .kind());
                f.sockets.closeAll();
                var shutdown = assertThrows(CompletionException.class, pending::join);
                assertEquals(
                        systems.zlink.framework.errors.ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                        assertInstanceOf(
                                        systems.zlink.framework.errors.ZLinkFrameworkException
                                                .class,
                                        shutdown.getCause())
                                .kind());
            }
        }
    }

    @Test
    void requestAndSendStartBindingInTheNodeTurnIncludingAnExistingTurn() throws Exception {
        for (boolean alreadyOnLane : new boolean[] {false, true}) {
            try (Fixture f = new Fixture()) {
                AtomicInteger calls = new AtomicInteger();
                f.sockets.registerSpotRouterNode(
                        "orders",
                        f.node(
                                calls,
                                new AtomicReference<>(),
                                () -> assertSame(f.operationLane, ZLinkStateLane.current())));
                ZLinkRequestCall request = f.request();
                ZLinkSendCall send = f.send();
                CompletionStage<String> reply =
                        alreadyOnLane
                                ? f.operationLane
                                        .runAsync(() -> request.submit(String.class))
                                        .toCompletableFuture()
                                        .join()
                                : request.submit(String.class);
                CompletionStage<Void> admission =
                        alreadyOnLane
                                ? f.operationLane
                                        .runAsync(send::submit)
                                        .toCompletableFuture()
                                        .join()
                                : send.submit();
                assertTerminal(reply);
                admission.toCompletableFuture().join();
                assertEquals(2, calls.get());
            }
        }
    }

    @Test
    void nodeReplacementDoesNotChangeTheAlreadySelectedOperationOwner() throws Exception {
        for (boolean request : new boolean[] {false, true}) {
            try (Fixture f = new Fixture();
                    var workers = Executors.newVirtualThreadPerTaskExecutor()) {
                CountDownLatch bindingEntered = new CountDownLatch(1);
                CountDownLatch releaseBinding = new CountDownLatch(1);
                AtomicInteger oldCalls = new AtomicInteger();
                AtomicInteger newCalls = new AtomicInteger();
                f.sockets.registerSpotRouterNode(
                        "orders",
                        f.node(
                                oldCalls,
                                new AtomicReference<>(),
                                () -> {
                                    assertSame(f.operationLane, ZLinkStateLane.current());
                                    bindingEntered.countDown();
                                    await(releaseBinding);
                                }));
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
                                    () ->
                                            f.sockets.registerSpotRouterNode(
                                                    "orders",
                                                    f.node(
                                                            newCalls,
                                                            new AtomicReference<>(),
                                                            () -> {})));
                    // Hot-path §3 separates selector and operation turns. Replacing
                    // the registration must progress while the selected owner is busy.
                    replacement.get(5, TimeUnit.SECONDS);
                    assertFalse(submission.isDone(), "application caller waits for E4 to return");
                    releaseBinding.countDown();
                    CompletionStage<?> completion = submission.get(5, TimeUnit.SECONDS);
                    if (request) assertTerminal(completion);
                    else completion.toCompletableFuture().join();
                    assertTerminal(f.request().submit(String.class));
                    assertEquals(1, oldCalls.get());
                    assertEquals(1, newCalls.get());
                } finally {
                    releaseBinding.countDown();
                }
            }
        }
    }

    @Test
    void clientRemovalCannotCloseTheSelectedDealerBeforeSubmissionReturns() throws Exception {
        try (Fixture f = new Fixture();
                var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            ChannelRegistration channel =
                    new ChannelRegistration("orders", ChannelKind.CLIENT_SERVER);
            channel.enableClient();
            f.sockets.registerChannel(channel);
            CountDownLatch bindingEntered = new CountDownLatch(1);
            CountDownLatch releaseBinding = new CountDownLatch(1);
            CountDownLatch pollerStopped = new CountDownLatch(1);
            AtomicInteger closes = new AtomicInteger();
            ZLinkBackendDealerSocket dealer =
                    (ZLinkBackendDealerSocket)
                            Proxy.newProxyInstance(
                                    getClass().getClassLoader(),
                                    new Class<?>[] {ZLinkBackendDealerSocket.class},
                                    (proxy, method, args) -> {
                                        if (method.getName().equals("waitForClientServerEvents")) {
                                            Duration wait = (Duration) args[0];
                                            try {
                                                return pollerStopped.await(
                                                                Math.max(1L, wait.toMillis()),
                                                                TimeUnit.MILLISECONDS)
                                                        ? ZLinkBackendDealerSocket.EVENT_OWNER_WAKE
                                                        : 0;
                                            } catch (InterruptedException interrupted) {
                                                Thread.currentThread().interrupt();
                                                return 0;
                                            }
                                        }
                                        if (method.getName().equals("signalClientServerPoller")) {
                                            pollerStopped.countDown();
                                            return null;
                                        }
                                        if (method.getName().equals("sendDirect")) {
                                            bindingEntered.countDown();
                                            await(releaseBinding);
                                            assertEquals(0, closes.get());
                                            return systems.zlink.framework.runtime.internal.calls
                                                    .ZLinkOneWayCalls.immediateAdmission();
                                        }
                                        if (method.getName().equals("close")) {
                                            pollerStopped.countDown();
                                            closes.incrementAndGet();
                                        }
                                        return null;
                                    });
            var clientRuntime =
                    new ZLinkClientServerClientRuntime(
                            "orders",
                            dealer,
                            f.sockets::signalTopologyChanged,
                            (ignoredChannel, ignoredFailure) -> {},
                            System::nanoTime);
            f.sockets.registerClientServerClient("orders", clientRuntime);
            var submission = workers.submit(() -> f.send().submit());
            try {
                await(bindingEntered);
                var closing = workers.submit(() -> f.sockets.closeAll());
                long waitUntil = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(50);
                while (System.nanoTime() < waitUntil && !closing.isDone()) {
                    Thread.onSpinWait();
                }
                assertFalse(closing.isDone());
                assertEquals(0, closes.get());
                releaseBinding.countDown();
                submission.get(5, TimeUnit.SECONDS).toCompletableFuture().join();
                closing.get(5, TimeUnit.SECONDS);
                assertEquals(1, closes.get());
                assertNull(f.sockets.clientServerClient("orders"));
            } finally {
                releaseBinding.countDown();
            }
        }
    }

    private static void assertTerminal(CompletionStage<?> stage) {
        assertSame(
                TERMINAL,
                assertThrows(CompletionException.class, () -> stage.toCompletableFuture().join())
                        .getCause());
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
        int queuedTurns;
        do {
            queuedTurns = ZLinkStateLaneTestAccess.queuedTurnCount(lane);
            if (queuedTurns > 0) break;
            Thread.yield();
        } while (System.nanoTime() < deadline);
        assertTrue(queuedTurns > 0, "the mutation must be queued behind the submission turn");
    }

    private static final class Fixture implements AutoCloseable {
        final ZLinkChannelSocketRegistry sockets = new ZLinkChannelSocketRegistry();
        final ZLinkStateLane lane = sockets.stateLane;
        final ZLinkStateLane operationLane = new ZLinkStateLane();
        final ZLinkChannelCallRuntime runtime;

        Fixture() throws Exception {
            var options = new DefaultZLinkFrameworkOptions();
            runtime =
                    new ZLinkChannelCallRuntime(
                            new ZLinkMessageFlowTracer(
                                    options.registration().dispatchOptions(),
                                    systems.zlink.framework.runtime.internal.handlers
                                            .ZLinkHandlerActivator.reflection(),
                                    Runnable::run),
                            null,
                            null,
                            null,
                            System::nanoTime,
                            operationLane);
        }

        void register(Duration timeout) {
            ChannelRegistration registration =
                    new ChannelRegistration("orders", ChannelKind.ROUTE_MESH);
            registration.setDefaultRequestTimeout(timeout);
            sockets.registerChannel(registration);
        }

        ZLinkRequestCall request() {
            return new ChannelRequestCall(
                    runtime,
                    "orders",
                    sockets,
                    DEFAULT_TIMEOUT,
                    ZLinkFrameworkMultipartView.owned(Message.from("request")),
                    Optional.of("packet"),
                    null,
                    "application/json",
                    null,
                    null,
                    null);
        }

        ZLinkSendCall send() {
            return new ChannelSendCall(
                    runtime,
                    "orders",
                    sockets,
                    ZLinkFrameworkMultipartView.owned(Message.from("send")),
                    "packet");
        }

        ZLinkInternalSpotNode node(
                AtomicInteger calls, AtomicReference<Duration> timeout, Runnable binding) {
            return (ZLinkInternalSpotNode)
                    Proxy.newProxyInstance(
                            getClass().getClassLoader(),
                            new Class<?>[] {ZLinkInternalSpotNode.class},
                            (proxy, method, args) -> {
                                if (method.getName().equals("operationRegistry")) {
                                    return runtime.operations;
                                }
                                if (method.getName().equals("sourceTransportLane")) {
                                    return operationLane;
                                }
                                if (method.getName().equals("name")) {
                                    return "orders";
                                }
                                if (method.getName().equals("requestToChannel")) {
                                    timeout.set((Duration) args[3]);
                                    var operations = (ZLinkServiceOperationRegistry) args[4];
                                    operations.<ZLinkBackendReceived>submitTerminal(
                                            (UUID) args[5],
                                            (Duration) args[3],
                                            terminal -> {
                                                assertEquals(
                                                        1,
                                                        operations.pendingCount(),
                                                        "registration precedes binding submission");
                                                calls.incrementAndGet();
                                                binding.run();
                                                terminal.accept(null, TERMINAL);
                                                return null;
                                            },
                                            ignored -> {},
                                            (ZLinkServiceOperationRegistry.Operation<?>) args[7]);
                                    return null;
                                }
                                if (method.getName().equals("sendToChannel")) {
                                    calls.incrementAndGet();
                                    binding.run();
                                    return CompletableFuture.completedFuture(null);
                                }
                                throw new AssertionError("unexpected backend call: " + method);
                            });
        }

        @Override
        public void close() {
            runtime.beginClose();
            operationLane.closeAsync().toCompletableFuture().join();
            lane.closeAsync().toCompletableFuture().join();
        }
    }
}
