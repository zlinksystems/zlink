package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.monitoring.ZLinkFlowOrigin;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendDealerSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRequestResult;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationIds;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

final class ZLinkChannelCallRuntimeTest {
    @Test
    void routeMeshAndClientServerRequestsBeyondFormerCompletionCapAllComplete() throws Exception {
        var calls = new ZLinkChannelCallRuntime(null, null, null, null);
        AtomicInteger routeRequests = new AtomicInteger();
        AtomicInteger clientRequests = new AtomicInteger();
        ZLinkBackendRouterSocket router =
                (ZLinkBackendRouterSocket)
                        Proxy.newProxyInstance(
                                getClass().getClassLoader(),
                                new Class<?>[] {ZLinkBackendRouterSocket.class},
                                (proxy, method, args) -> {
                                    if (method.isDefault() && method.getName().equals("requestTo"))
                                        return java.lang.reflect.InvocationHandler.invokeDefault(
                                                proxy, method, args);
                                    if (method.getName().equals("request")) {
                                        routeRequests.incrementAndGet();
                                        return CompletableFuture.completedFuture(reply());
                                    }
                                    return null;
                                });
        var pollerStopped = new java.util.concurrent.CountDownLatch(1);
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
                                    if (method.getName().equals("submitRequestDirect")) {
                                        clientRequests.incrementAndGet();
                                        return new systems.zlink.contracts.messaging
                                                .RequestSubmission() {
                                            @Override
                                            public systems.zlink.contracts.sockets.SubmitResult
                                                    result() {
                                                return systems.zlink.contracts.sockets.SubmitResult
                                                        .OK;
                                            }

                                            @Override
                                            public java.util.concurrent.CompletionStage<Void>
                                                    admitted() {
                                                return CompletableFuture.completedFuture(null);
                                            }

                                            @Override
                                            public java.util.concurrent.CompletionStage<
                                                            List<Message>>
                                                    reply() {
                                                return CompletableFuture.completedFuture(List.of());
                                            }
                                        };
                                    }
                                    return null;
                                });
        var clientRuntime =
                new ZLinkClientServerClientRuntime(
                        "completion-cap",
                        dealer,
                        () -> {},
                        (ignoredChannel, ignoredFailure) -> {},
                        System::nanoTime);
        List<CompletableFuture<?>> replies = new ArrayList<>(8_194);
        Duration timeout = Duration.ofSeconds(10);
        try {
            for (int index = 0; index <= 4_096; index++) {
                var identityForRoute = ZLinkServiceOperationIds.next();
                replies.add(
                        calls.requestRoute(
                                        identityForRoute,
                                        router,
                                        RoutingId.from("completion-cap-target"),
                                        List.of(),
                                        timeout,
                                        null,
                                        systems.zlink.framework.runtime.internal.service
                                                .ZLinkServiceOperationRegistry
                                                .<ZLinkBackendReceived>prepareOperation(
                                                        identityForRoute))
                                .toCompletableFuture()
                                .thenAccept(ZLinkBackendReceived::close));
                replies.add(
                        clientRuntime
                                .requestRecord(
                                        Message.from(new byte[0]),
                                        timeout,
                                        parts -> null,
                                        null,
                                        0L)
                                .toCompletableFuture());
            }
            CompletableFuture.allOf(replies.toArray(CompletableFuture[]::new))
                    .get(10, TimeUnit.SECONDS);
            assertEquals(4_097, routeRequests.get());
            assertEquals(4_097, clientRequests.get());
        } finally {
            clientRuntime.close();
            calls.beginClose();
        }
    }

    private static ZLinkBackendReceived reply() {
        return new ZLinkBackendReceived(
                ZLinkBackendRequestResult.OK,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                MetadataFrame.getDefaultInstance(),
                null,
                List.of(),
                null,
                () -> {},
                null);
    }

    @Test
    void closedRuntimeRejectsNodeChannelAndSpotBeforeBackendSelection() {
        var calls =
                new ZLinkChannelCallRuntime(
                        null,
                        null,
                        null,
                        (channel,
                                target,
                                spot,
                                generation,
                                targetNodeGeneration,
                                authority,
                                lease,
                                parts,
                                owner,
                                identity,
                                requestAdmission) -> {
                            fail("closed source must not enter Spot selection");
                            return null;
                        });
        ZLinkInternalSpotNode node =
                (ZLinkInternalSpotNode)
                        Proxy.newProxyInstance(
                                getClass().getClassLoader(),
                                new Class<?>[] {ZLinkInternalSpotNode.class},
                                (proxy, method, args) -> {
                                    fail("closed source must not enter backend selection");
                                    return null;
                                });
        calls.beginClose();
        var target = RoutingId.from("closed-target");
        var identity = ZLinkServiceOperationIds.next();
        var timeout = Duration.ofSeconds(1);
        var requests =
                List.of(
                        calls.requestNode(
                                identity,
                                node,
                                target,
                                null,
                                List.of(),
                                timeout,
                                null,
                                systems.zlink.framework.runtime.internal.service
                                        .ZLinkServiceOperationRegistry
                                        .<ZLinkBackendReceived>prepareOperation(identity)),
                        calls.requestChannel(
                                identity,
                                node,
                                "missing",
                                null,
                                List.of(),
                                timeout,
                                null,
                                systems.zlink.framework.runtime.internal.service
                                        .ZLinkServiceOperationRegistry
                                        .<ZLinkBackendReceived>prepareOperation(identity)),
                        calls.requestToSpot(
                                "missing", target, "spot", 1, 0L, 1, 1, List.of(), timeout, null));
        for (var request : requests) {
            CompletionException failure =
                    assertThrows(
                            CompletionException.class, () -> request.toCompletableFuture().join());
            assertEquals(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
        }
    }

    @Test
    void disabledFlowCaptureDoesNotAddADependentToTheFinalReceiver() {
        var captured = ZLinkFlowContext.create(ZLinkFlowOrigin.APPLICATION);
        try (var ignored = ZLinkFlowContext.enter(captured);
                var suppressed =
                        ZLinkFlowContext.enterCurrentOrCreate(ZLinkFlowOrigin.APPLICATION, false)) {
            assertNull(ZLinkFlowContext.current());
            var receiver =
                    systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry
                            .<String>prepareOperation(ZLinkServiceOperationIds.next());
            assertSame(
                    receiver,
                    systems.zlink.framework.execution.ZLinkSerialExecutionQueue.manageCurrent(
                            receiver));
            assertEquals(0, receiver.getNumberOfDependents());
        }
    }

    @Test
    void requestEnvelopeUsesTheOperationIdentityAndBorrowsTheEncodedPayload() {
        var identity = ZLinkServiceOperationIds.next();
        try (Message payload = Message.from("payload");
                var retained = ZLinkFrameworkMultipartView.owned(payload);
                var ignored = ZLinkFlowContext.suppress()) {
            var parts =
                    ZLinkChannelCallRuntime.envelopeParts(
                            ZLinkChannelEnvelope.KIND_REQUEST,
                            "orders",
                            Optional.of("request"),
                            retained,
                            "application/json",
                            Map.of(),
                            identity);
            try {
                assertSame(payload, parts.getLast(), "submission must not copy native payload");
                assertEquals(
                        ZLinkServiceOperationIds.correlationId(identity),
                        ZLinkChannelEnvelope.decodeHeader(parts.getFirst(), false).correlationId());
            } finally {
                parts.getFirst().close();
            }
            assertFalse(payload.empty());
        }
    }

    @Test
    void closeSettlesTheSoleOperationAndClosesALateReplyWithoutResubmission() throws Exception {
        var bindingAdmitted = new CompletableFuture<Void>();
        var bindingReply =
                new CompletableFuture<List<Message>>() {
                    @Override
                    public boolean cancel(boolean mayInterruptIfRunning) {
                        return false;
                    }
                };
        var pollerStopped = new java.util.concurrent.CountDownLatch(1);
        AtomicInteger attempts = new AtomicInteger();
        Duration timeout = Duration.ofSeconds(2);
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
                                    if (method.getName().equals("setChannelName")
                                            || method.getName()
                                                    .equals("configureClientServerOptions")
                                            || method.getName().equals("enableClientServerPoller")
                                            || method.getName().equals("recvMonitorDontWait")
                                            || method.getName().equals("close")) return null;
                                    assertEquals("submitRequestDirect", method.getName());
                                    Duration remaining = (Duration) args[1];
                                    assertTrue(remaining.isPositive());
                                    assertTrue(remaining.compareTo(timeout) <= 0);
                                    attempts.incrementAndGet();
                                    return new systems.zlink.contracts.messaging
                                            .RequestSubmission() {
                                        @Override
                                        public systems.zlink.contracts.sockets.SubmitResult
                                                result() {
                                            return systems.zlink.contracts.sockets.SubmitResult
                                                    .BACKPRESSURED;
                                        }

                                        @Override
                                        public java.util.concurrent.CompletionStage<Void>
                                                admitted() {
                                            return bindingAdmitted;
                                        }

                                        @Override
                                        public java.util.concurrent.CompletionStage<List<Message>>
                                                reply() {
                                            return bindingReply;
                                        }
                                    };
                                });
        var client =
                new ZLinkClientServerClientRuntime(
                        "close-settle",
                        dealer,
                        () -> {},
                        (ignoredChannel, ignoredFailure) -> {},
                        System::nanoTime);
        try {
            var operation =
                    client.requestRecord(
                                    Message.from("req"),
                                    timeout,
                                    parts -> "ok",
                                    null,
                                    0L)
                            .toCompletableFuture();
            assertFalse(operation.isDone());
            client.close();
            CompletionException completion =
                    assertThrows(
                            CompletionException.class,
                            () -> operation.orTimeout(1, TimeUnit.SECONDS).join());
            assertEquals(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    assertInstanceOf(ZLinkFrameworkException.class, completion.getCause()).kind());
            Message late = Message.from("late");
            bindingReply.complete(List.of(late));
            assertTrue(late.empty(), "a losing late reply must release native ownership");
            assertEquals(1, attempts.get());

            var rejected =
                    client.requestRecord(
                                    Message.from("after-close"),
                                    timeout,
                                    parts -> "ok",
                                    null,
                                    0L)
                            .toCompletableFuture();
            CompletionException closed = assertThrows(CompletionException.class, rejected::join);
            assertEquals(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    assertInstanceOf(ZLinkFrameworkException.class, closed.getCause()).kind());
            assertEquals(
                    1,
                    attempts.get(),
                    "close must reject before starting another binding operation");
        } finally {
            client.close();
        }
    }
}
