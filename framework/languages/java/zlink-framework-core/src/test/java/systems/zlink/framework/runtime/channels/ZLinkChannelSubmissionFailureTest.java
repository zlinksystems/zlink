package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.runtime.channels.ZLinkChannelSubmissionAssertions.assertSubmitFailure;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.SendFlags;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendPublisherSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.messaging.ZLinkApplicationMetadata;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

final class ZLinkChannelSubmissionFailureTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final RoutingId TARGET = RoutingId.from("submission-failure-target");

    @Test
    void fanoutPublishWaitsForLocalQueueCapacityAndThenSucceeds() throws Exception {
        CountDownLatch publishEntered = new CountDownLatch(1);
        CountDownLatch queueCapacity = new CountDownLatch(1);
        ZLinkBackendPublisherSocket publisher =
                publisherThatWaitsForCapacity(publishEntered, queueCapacity);

        try (var caller = Executors.newSingleThreadExecutor();
                Message payload = Message.from("fanout-payload")) {
            ZLinkChannelCallRuntime runtime = runtime();
            try {
                CompletableFuture<Void> completion =
                        CompletableFuture.runAsync(
                                () ->
                                        new PublishCall(runtime, publisher, "events", payload)
                                                .submit()
                                                .toCompletableFuture()
                                                .join(),
                                caller);

                assertTrue(publishEntered.await(5, TimeUnit.SECONDS));
                queueCapacity.countDown();
                completion.join();
            } finally {
                queueCapacity.countDown();
                runtime.beginClose();
            }
        }
    }

    @Test
    void fanoutPublishMapsLocalQueueDeadlineToDeadlineExceeded() {
        ZLinkBackendPublisherSocket publisher =
                publisherThatThrows(new ZlinkSubmitException(SubmitResult.BACKPRESSURED));

        try (Message payload = Message.from("fanout-timeout")) {
            ZLinkChannelCallRuntime runtime = runtime();
            try {
                CompletionException failure =
                        assertThrows(
                                CompletionException.class,
                                () ->
                                        new PublishCall(runtime, publisher, "events", payload)
                                                .submit()
                                                .toCompletableFuture()
                                                .join());

                ZLinkFrameworkException mapped =
                        assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
                assertEquals(ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED, mapped.kind());
            } finally {
                runtime.beginClose();
            }
        }
    }

    @Test
    void routeRequestClosesPayloadWhenTheBackendRejectsSynchronously() {
        IllegalStateException rejection = new IllegalStateException("route rejected");
        AtomicInteger attempts = new AtomicInteger();
        ZLinkBackendRouterSocket router = routerThatThrows(rejection, attempts);

        try (Message payload = Message.from("route-payload")) {
            ZLinkChannelCallRuntime runtime = runtime();
            try {
                CompletionException failure =
                        assertThrows(
                                CompletionException.class,
                                () ->
                                        new RouteRequestCall(
                                                        runtime,
                                                        "orders",
                                                        sockets(router),
                                                        TIMEOUT,
                                                        TARGET,
                                                        ZLinkFrameworkMultipartView.owned(payload),
                                                        Optional.of("request"),
                                                        null,
                                                        ZLinkChannelContentTypeFrame
                                                                .DEFAULT_CONTENT_TYPE,
                                                        null,
                                                        null,
                                                        null)
                                                .submit(String.class)
                                                .toCompletableFuture()
                                                .join());

                assertEquals(rejection, failure.getCause());
                assertEquals(1, attempts.get());
                assertTrue(payload.empty(), "failed submit must release the caller payload");
            } finally {
                runtime.beginClose();
            }
        }
    }

    @Test
    void meshChannelRequestClosesPayloadWhenTheBackendRejectsSynchronously() {
        IllegalStateException rejection = new IllegalStateException("channel rejected");
        AtomicInteger attempts = new AtomicInteger();
        ZLinkInternalSpotNode node = channelNodeThatThrows(rejection, attempts);

        try (Message payload = Message.from("channel-payload")) {
            ZLinkChannelCallRuntime runtime = runtime();
            try {
                CompletionException failure =
                        assertThrows(
                                CompletionException.class,
                                () ->
                                        new ChannelRequestCall(
                                                        runtime,
                                                        "orders",
                                                        sockets(node),
                                                        TIMEOUT,
                                                        ZLinkFrameworkMultipartView.owned(payload),
                                                        Optional.of("request"),
                                                        TIMEOUT,
                                                        "application/json",
                                                        null,
                                                        null,
                                                        null)
                                                .submit(String.class)
                                                .toCompletableFuture()
                                                .join());

                assertEquals(rejection, failure.getCause());
                assertEquals(1, attempts.get());
                assertTrue(payload.empty(), "failed submit must release the caller payload");
            } finally {
                runtime.beginClose();
            }
        }
    }

    @Test
    void meshChannelRequestClosesPayloadWhenTheAcceptedRequestExpires() {
        AtomicInteger attempts = new AtomicInteger();
        ZLinkInternalSpotNode node = channelNodeThatUsesCallerRegistry(attempts);

        try (Message payload = Message.from("channel-accepted-payload")) {
            ZLinkChannelCallRuntime runtime = runtime();
            try {
                CompletionException failure =
                        assertThrows(
                                CompletionException.class,
                                () ->
                                        new ChannelRequestCall(
                                                        runtime,
                                                        "orders",
                                                        sockets(node),
                                                        TIMEOUT,
                                                        ZLinkFrameworkMultipartView.owned(payload),
                                                        Optional.of("request"),
                                                        Duration.ofMillis(50),
                                                        "application/json",
                                                        null,
                                                        null,
                                                        null)
                                                .submit(String.class)
                                                .toCompletableFuture()
                                                .join());

                assertEquals(1, attempts.get());
                assertTrue(payload.empty(), "expired request must release the caller payload");
            } finally {
                runtime.beginClose();
            }
        }
    }

    @Test
    void meshNodeSendClosesPayloadWhenBackendRejectsSynchronously() {
        IllegalStateException rejection = new IllegalStateException("node send rejected");
        AtomicInteger attempts = new AtomicInteger();
        ZLinkInternalSpotNode node = nodeSendThatThrows(rejection, attempts);

        try (Message payload = Message.from("node-send-payload")) {
            ZLinkChannelCallRuntime runtime = runtime();
            try {
                IllegalStateException failure =
                        assertSubmitFailure(
                                IllegalStateException.class,
                                () ->
                                        new RouteSendCall(
                                                        runtime,
                                                        "orders",
                                                        sockets(node),
                                                        TARGET,
                                                        ZLinkFrameworkMultipartView.owned(payload),
                                                        "command",
                                                        ZLinkChannelContentTypeFrame
                                                                .DEFAULT_CONTENT_TYPE,
                                                        ZLinkApplicationMetadata.empty())
                                                .submit());

                assertEquals(rejection, failure);
                assertEquals(1, attempts.get());
                assertTrue(
                        payload.empty(), "synchronous node rejection must release encoded parts");
            } finally {
                runtime.beginClose();
            }
        }
    }

    @Test
    void meshNodeImmediateAdmissionReturnsTheBindingStageWithoutACompletionGraph()
            throws Exception {
        CompletionStage<Void> admitted = ZLinkOneWayCalls.immediateAdmission();
        ZLinkInternalSpotNode node = nodeSendThatAdmitsImmediately(admitted);

        try (Message payload = Message.from("node-send-immediate")) {
            ZLinkChannelCallRuntime runtime = runtime();
            try {
                ZLinkChannelSocketRegistry registry = sockets(node);
                var lane = registry.stateLane;
                // Preserve the immediate binding-stage fast path when already in the Registry owner
                // turn.
                CompletionStage<Void> completion =
                        lane.runNowOrQueue(
                                        () ->
                                                new RouteSendCall(
                                                                runtime,
                                                                "orders",
                                                                registry,
                                                                TARGET,
                                                                ZLinkFrameworkMultipartView.owned(
                                                                        payload),
                                                                "command",
                                                                ZLinkChannelContentTypeFrame
                                                                        .DEFAULT_CONTENT_TYPE,
                                                                ZLinkApplicationMetadata.empty())
                                                        .submit())
                                .toCompletableFuture()
                                .join();

                assertSame(admitted, completion);
                assertTrue(
                        payload.empty(),
                        "immediate admission must release the encoded parts before returning");
            } finally {
                runtime.beginClose();
            }
        }
    }

    @Test
    void meshChannelSendClosesPayloadWhenBackendRejectsSynchronously() {
        IllegalStateException rejection = new IllegalStateException("channel send rejected");
        AtomicInteger attempts = new AtomicInteger();
        ZLinkInternalSpotNode node = channelSendThatThrows(rejection, attempts);

        try (Message payload = Message.from("channel-send-payload")) {
            ZLinkChannelCallRuntime runtime = runtime();
            try {
                IllegalStateException failure =
                        assertSubmitFailure(
                                IllegalStateException.class,
                                () ->
                                        new ChannelSendCall(
                                                        runtime,
                                                        "orders",
                                                        sockets(node),
                                                        ZLinkFrameworkMultipartView.owned(payload),
                                                        "command")
                                                .submit());

                assertEquals(rejection, failure);
                assertEquals(1, attempts.get());
                assertTrue(
                        payload.empty(),
                        "synchronous channel rejection must release encoded parts");
            } finally {
                runtime.beginClose();
            }
        }
    }

    private static ZLinkChannelSocketRegistry sockets(ZLinkInternalSpotNode node) {
        ZLinkChannelSocketRegistry sockets = new ZLinkChannelSocketRegistry();
        sockets.registerSpotRouterNode("orders", node);
        return sockets;
    }

    private static ZLinkChannelSocketRegistry sockets(ZLinkBackendRouterSocket router) {
        ZLinkChannelSocketRegistry sockets = new ZLinkChannelSocketRegistry();
        sockets.registerRouteRouter("orders", router);
        return sockets;
    }

    private static ZLinkChannelCallRuntime runtime() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        ZLinkMessageFlowTracer flow =
                new ZLinkMessageFlowTracer(
                        options.registration().dispatchOptions(),
                        systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator
                                .reflection(),
                        Runnable::run);
        return new ZLinkChannelCallRuntime(flow, null, null, null);
    }

    private static ZLinkBackendRouterSocket routerThatThrows(
            Throwable failure, AtomicInteger attempts) {
        return (ZLinkBackendRouterSocket)
                Proxy.newProxyInstance(
                        ZLinkChannelSubmissionFailureTest.class.getClassLoader(),
                        new Class<?>[] {ZLinkBackendRouterSocket.class},
                        (proxy, method, arguments) -> {
                            if (method.isDefault() && method.getName().equals("requestTo"))
                                return java.lang.reflect.InvocationHandler.invokeDefault(
                                        proxy, method, arguments);
                            if (method.getName().equals("request")) {
                                attempts.incrementAndGet();
                                throw failure;
                            }
                            return defaultValue(method.getReturnType());
                        });
    }

    private static ZLinkBackendPublisherSocket publisherThatWaitsForCapacity(
            CountDownLatch publishEntered, CountDownLatch queueCapacity) {
        return (ZLinkBackendPublisherSocket)
                Proxy.newProxyInstance(
                        ZLinkChannelSubmissionFailureTest.class.getClassLoader(),
                        new Class<?>[] {ZLinkBackendPublisherSocket.class},
                        (proxy, method, arguments) -> {
                            if (method.getName().equals("publish")) {
                                publishEntered.countDown();
                                if (arguments[2] == SendFlags.DONT_WAIT) {
                                    return false;
                                }
                                if (!queueCapacity.await(5, TimeUnit.SECONDS)) {
                                    throw new AssertionError("queue capacity was not released");
                                }
                                return true;
                            }
                            return defaultValue(method.getReturnType());
                        });
    }

    private static ZLinkBackendPublisherSocket publisherThatThrows(Throwable failure) {
        return (ZLinkBackendPublisherSocket)
                Proxy.newProxyInstance(
                        ZLinkChannelSubmissionFailureTest.class.getClassLoader(),
                        new Class<?>[] {ZLinkBackendPublisherSocket.class},
                        (proxy, method, arguments) -> {
                            if (method.getName().equals("publish")) {
                                throw failure;
                            }
                            return defaultValue(method.getReturnType());
                        });
    }

    private static ZLinkInternalSpotNode channelNodeThatThrows(
            Throwable failure, AtomicInteger attempts) {
        return (ZLinkInternalSpotNode)
                Proxy.newProxyInstance(
                        ZLinkChannelSubmissionFailureTest.class.getClassLoader(),
                        new Class<?>[] {ZLinkInternalSpotNode.class},
                        (proxy, method, arguments) -> {
                            if (method.isDefault()
                                    && method.getParameterCount() == 8
                                    && (method.getName().equals("requestToNode")
                                            || method.getName().equals("requestToChannel")))
                                return java.lang.reflect.InvocationHandler.invokeDefault(
                                        proxy, method, arguments);

                            if (method.getName().equals("requestToChannel")) {
                                attempts.incrementAndGet();
                                throw failure;
                            }
                            return defaultValue(method.getReturnType());
                        });
    }

    private static ZLinkInternalSpotNode channelNodeThatUsesCallerRegistry(AtomicInteger attempts) {
        return (ZLinkInternalSpotNode)
                Proxy.newProxyInstance(
                        ZLinkChannelSubmissionFailureTest.class.getClassLoader(),
                        new Class<?>[] {ZLinkInternalSpotNode.class},
                        (proxy, method, arguments) -> {
                            if (method.getName().equals("requestToChannel")) {
                                @SuppressWarnings("unchecked")
                                ZLinkServiceOperationRegistry operations =
                                        (ZLinkServiceOperationRegistry) arguments[4];
                                java.util.UUID operationId = (java.util.UUID) arguments[5];
                                operations
                                        .<systems.zlink.framework.runtime.internal.backend
                                                        .ZLinkBackendReceived>
                                                submitTerminal(
                                                        operationId,
                                                        (Duration) arguments[3],
                                                        terminal -> {
                                                            attempts.incrementAndGet();
                                                            return new CompletableFuture<>();
                                                        },
                                                        ignored -> {},
                                                        (ZLinkServiceOperationRegistry.Operation<?>)
                                                                arguments[7]);
                                return null;
                            }
                            return defaultValue(method.getReturnType());
                        });
    }

    private static ZLinkInternalSpotNode nodeSendThatThrows(
            Throwable failure, AtomicInteger attempts) {
        RoutingId source = RoutingId.from("submission-failure-source");
        return (ZLinkInternalSpotNode)
                Proxy.newProxyInstance(
                        ZLinkChannelSubmissionFailureTest.class.getClassLoader(),
                        new Class<?>[] {ZLinkInternalSpotNode.class},
                        (proxy, method, arguments) ->
                                switch (method.getName()) {
                                    case "routingId" -> source;
                                    case "classifyNodeSendTarget" -> Optional.empty();
                                    case "sendToNode" -> {
                                        attempts.incrementAndGet();
                                        throw failure;
                                    }
                                    default -> defaultValue(method.getReturnType());
                                });
    }

    private static ZLinkInternalSpotNode nodeSendThatAdmitsImmediately(
            CompletionStage<Void> admitted) {
        RoutingId source = RoutingId.from("submission-immediate-source");
        return (ZLinkInternalSpotNode)
                Proxy.newProxyInstance(
                        ZLinkChannelSubmissionFailureTest.class.getClassLoader(),
                        new Class<?>[] {ZLinkInternalSpotNode.class},
                        (proxy, method, arguments) ->
                                switch (method.getName()) {
                                    case "routingId" -> source;
                                    case "classifyNodeSendTarget" -> Optional.empty();
                                    case "sendToNode" -> admitted;
                                    default -> defaultValue(method.getReturnType());
                                });
    }

    private static ZLinkInternalSpotNode channelSendThatThrows(
            Throwable failure, AtomicInteger attempts) {
        return (ZLinkInternalSpotNode)
                Proxy.newProxyInstance(
                        ZLinkChannelSubmissionFailureTest.class.getClassLoader(),
                        new Class<?>[] {ZLinkInternalSpotNode.class},
                        (proxy, method, arguments) -> {
                            if (method.getName().equals("sendToChannel")) {
                                attempts.incrementAndGet();
                                throw failure;
                            }
                            return defaultValue(method.getReturnType());
                        });
    }

    private static Object defaultValue(Class<?> type) {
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
}
