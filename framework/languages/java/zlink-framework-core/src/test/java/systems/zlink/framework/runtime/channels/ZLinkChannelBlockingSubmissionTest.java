package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.actors.ZLinkActorCreateCall;
import systems.zlink.framework.actors.ZLinkActorGetOrCreateCall;
import systems.zlink.framework.actors.ZLinkActorRequestCall;
import systems.zlink.framework.actors.ZLinkActorSendCall;
import systems.zlink.framework.actors.ZLinkBoundSessionSendCall;
import systems.zlink.framework.channels.ZLinkFanoutPublishCall;
import systems.zlink.framework.channels.ZLinkPublishCall;
import systems.zlink.framework.channels.ZLinkRequestCall;
import systems.zlink.framework.channels.ZLinkSendCall;
import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;
import systems.zlink.framework.configuration.ZLinkMessageFlowControl;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.execution.ZLinkExecutionLanePolicy;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerMethodInvoker;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRequestResult;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;
import systems.zlink.framework.spots.ZLinkSpotCreateCall;
import systems.zlink.framework.spots.ZLinkSpotGetOrCreateCall;
import systems.zlink.framework.spots.ZLinkWorkerCall;
import systems.zlink.framework.streams.ZLinkSessionReplyCall;
import systems.zlink.framework.streams.ZLinkSessionSendCall;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;

final class ZLinkChannelBlockingSubmissionTest {
    @Test
    @Timeout(10)
    void blockingSignaturesMatchTheExactJavaInterfaces() throws Exception {
        var send = ZLinkSendCall.class.getMethod("submit_sync");
        var request = ZLinkRequestCall.class.getMethod("submit_sync", Class.class);
        assertEquals(void.class, send.getReturnType());
        assertEquals("TReply", request.getGenericReturnType().getTypeName());
        // The exact-interface doc pins these as `default`: the body is identical for every
        // call type, so one rule lives in the interface instead of N copies in the callers.
        // framework/doc/.../languages/java/interfaces/channel-messaging.ko.md:239,275
        assertTrue(send.isDefault());
        assertTrue(request.isDefault());
        for (var type : addedBlockingCallTypes()) {
            var method = type.getMethod("submit_sync", syncParameters(type));
            assertTrue(method.isDefault(), type.getName());
        }
    }

    @Test
    @Timeout(10)
    void addedBlockingTerminalsWaitOnApplicationThreadsAndRejectRuntimeTurns() throws Exception {
        for (var type : addedBlockingCallTypes()) {
            var parameters = syncParameters(type);
            var call = completedCall(type);
            var method = type.getMethod("submit_sync", parameters);
            Object result =
                    parameters.length == 0
                            ? method.invoke(call)
                            : method.invoke(call, String.class);
            if (parameters.length != 0) assertEquals("completed", result, type.getName());

            var lane = new ZLinkStateLane(Runnable::run);
            try {
                lane.runAsync(
                                () -> {
                                    var rejected = completedCall(type);
                                    var failure =
                                            assertThrows(
                                                    ZLinkFrameworkException.class,
                                                    () -> {
                                                        try {
                                                            if (parameters.length == 0)
                                                                method.invoke(rejected);
                                                            else
                                                                method.invoke(
                                                                        rejected, String.class);
                                                        } catch (
                                                                java.lang.reflect
                                                                                .InvocationTargetException
                                                                        wrapped) {
                                                            if (wrapped.getCause()
                                                                    instanceof
                                                                    RuntimeException runtime)
                                                                throw runtime;
                                                            throw new AssertionError(
                                                                    wrapped.getCause());
                                                        } catch (
                                                                ReflectiveOperationException
                                                                        reflectionFailure) {
                                                            throw new AssertionError(
                                                                    reflectionFailure);
                                                        }
                                                    });
                                    assertInvalid(failure);
                                })
                        .toCompletableFuture()
                        .join();
            } finally {
                lane.closeAsync().toCompletableFuture().join();
            }
        }
    }

    private static Class<?>[] syncParameters(Class<?> type) {
        return type == ZLinkActorRequestCall.class ? new Class<?>[] {Class.class} : new Class<?>[0];
    }

    private static Class<?>[] addedBlockingCallTypes() {
        return new Class<?>[] {
            ZLinkActorCreateCall.class, ZLinkActorGetOrCreateCall.class,
                    ZLinkActorRequestCall.class,
            ZLinkActorSendCall.class, ZLinkBoundSessionSendCall.class, ZLinkFanoutPublishCall.class,
            ZLinkPublishCall.class, ZLinkSpotCreateCall.class, ZLinkSpotGetOrCreateCall.class,
            ZLinkWorkerCall.class, ZLinkSessionSendCall.class, ZLinkSessionReplyCall.class
        };
    }

    private static Object completedCall(Class<?> type) {
        return Proxy.newProxyInstance(
                type.getClassLoader(),
                new Class<?>[] {type},
                (proxy, method, args) -> {
                    if (method.isDefault())
                        return java.lang.reflect.InvocationHandler.invokeDefault(
                                proxy, method, args);
                    if (method.getName().equals("submit")) {
                        Object result = method.getParameterCount() == 1 ? "completed" : null;
                        if (type == ZLinkActorRequestCall.class) {
                            var stage = CompletableFuture.completedFuture(result);
                            return Proxy.newProxyInstance(
                                    type.getClassLoader(),
                                    new Class<?>[] {
                                        systems.zlink.framework.channels.ZLinkRequestStage.class
                                    },
                                    (stageProxy, stageMethod, stageArgs) -> {
                                        if (stageMethod.getName().equals("admitted")) {
                                            return CompletableFuture.completedFuture(null);
                                        }
                                        try {
                                            return stageMethod.invoke(stage, stageArgs);
                                        } catch (
                                                java.lang.reflect.InvocationTargetException
                                                        failure) {
                                            throw failure.getCause();
                                        }
                                    });
                        }
                        return CompletableFuture.completedFuture(result);
                    }
                    return null;
                });
    }

    @Test
    @Timeout(10)
    void outsideCompletionContinuationAllowsBlockingRequestAndIndependentCompletion()
            throws Exception {
        try (Fixture first = new Fixture();
                Fixture nested = new Fixture();
                Fixture next = new Fixture()) {
            var entered = new CountDownLatch(1);
            var continuation =
                    first.request
                            .submit(Reply.class)
                            .thenApply(
                                    ignored -> {
                                        entered.countDown();
                                        return nested.request.submit_sync(Reply.class);
                                    })
                            .toCompletableFuture();
            var following = next.request.submit(Reply.class).toCompletableFuture();
            try {
                first.complete();
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                assertTrue(nested.submitted.await(3, TimeUnit.SECONDS));
                next.complete();
                assertEquals(new Reply("accepted"), following.get(3, TimeUnit.SECONDS));
                assertFalse(continuation.isDone(), "nested reply is still pending");
                nested.complete();
                assertEquals(new Reply("accepted"), continuation.get(3, TimeUnit.SECONDS));
                assertEquals(1, nested.submissions.get());
            } finally {
                nested.complete();
            }
        }
    }

    @Test
    @Timeout(10)
    void outsideCompletionContinuationAllowsSynchronousFlowControl() throws Exception {
        try (Fixture first = new Fixture();
                Fixture next = new Fixture()) {
            AtomicInteger changes = new AtomicInteger();
            ZLinkMessageFlowControl control =
                    new ZLinkMessageFlowControl() {
                        @Override
                        public CompletableFuture<Void> setMessageFlowModeAsync(
                                ZLinkMessageFlowLogMode mode) {
                            changes.incrementAndGet();
                            return CompletableFuture.completedFuture(null);
                        }

                        @Override
                        public ZLinkMessageFlowLogMode messageFlowMode() {
                            return ZLinkMessageFlowLogMode.OFF;
                        }
                    };
            var continuation =
                    first.request
                            .submit(Reply.class)
                            .thenRun(
                                    () -> {
                                        control.setMessageFlowMode(ZLinkMessageFlowLogMode.NORMAL);
                                        assertEquals(1, changes.get());
                                    })
                            .toCompletableFuture();
            first.complete();
            continuation.get(3, TimeUnit.SECONDS);
            var following = next.request.submit(Reply.class).toCompletableFuture();
            next.complete();
            assertEquals(new Reply("accepted"), following.get(3, TimeUnit.SECONDS));
            control.setMessageFlowMode(ZLinkMessageFlowLogMode.NORMAL);
            assertEquals(2, changes.get());
        }
    }

    @Test
    @Timeout(10)
    void receiveThreadRejectsBlockingSubmitAndCompletionDispatcherKeepsServing() throws Exception {
        try (Fixture rejected = new Fixture();
                Fixture following = new Fixture();
                var jobs =
                        new ZLinkApplicationJobQueue(
                                ZLinkApplicationJobQueueProfile.BALANCED,
                                OptionalLong.of(1),
                                new ZLinkApplicationJobQueue.ProcessorCandidates(
                                        1, null, null, null))) {
            CompletableFuture<Void> checked = new CompletableFuture<>();
            var router =
                    (ZLinkBackendRouterSocket)
                            Proxy.newProxyInstance(
                                    getClass().getClassLoader(),
                                    new Class<?>[] {ZLinkBackendRouterSocket.class},
                                    (proxy, method, args) -> {
                                        if (method.isDefault()
                                                && (method.getName().equals("requestTo")
                                                        || method.getName().equals("wakeReceive")))
                                            return java.lang.reflect.InvocationHandler
                                                    .invokeDefault(proxy, method, args);
                                        if (method.getName().equals("waitForReadable")) {
                                            try {
                                                assertInvalid(
                                                        assertThrows(
                                                                ZLinkFrameworkException.class,
                                                                rejected.send::submit_sync));
                                                assertEquals(0, rejected.submissions.get());
                                                checked.complete(null);
                                            } catch (Throwable failure) {
                                                checked.completeExceptionally(failure);
                                            } finally {
                                                Thread.currentThread().interrupt();
                                            }
                                            return false;
                                        }
                                        throw new AssertionError(
                                                "unexpected router call: " + method);
                                    });
            try (var loops = new ZLinkChannelReceiveLoops(jobs)) {
                loops.startRequest(
                        router,
                        (received, permit) -> {
                            received.close();
                            return false;
                        },
                        checked::completeExceptionally);
                try {
                    checked.get(3, TimeUnit.SECONDS);
                    var completion = following.request.submit(Reply.class).toCompletableFuture();
                    following.complete();
                    assertEquals(new Reply("accepted"), completion.get(3, TimeUnit.SECONDS));
                } finally {
                    rejected.complete();
                }
            }
        }
    }

    @Test
    @Timeout(10)
    void applicationThreadReceivesAdmissionAndTypedReply() {
        try (Fixture f = new Fixture()) {
            f.complete();
            f.send.submit_sync();
            assertEquals(new Reply("accepted"), f.request.submit_sync(Reply.class));
            assertEquals(2, f.submissions.get());
        }
    }

    @ParameterizedTest
    @Timeout(10)
    @ValueSource(booleans = {false, true})
    void applicationThreadBlocksUntilAdmissionOrReply(boolean request) throws Exception {
        try (Fixture f = new Fixture();
                var callers = Executors.newVirtualThreadPerTaskExecutor()) {
            var result =
                    callers.submit(
                            () -> {
                                if (request) {
                                    return f.request.submit_sync(Reply.class);
                                }
                                f.send.submit_sync();
                                return null;
                            });
            try {
                assertTrue(f.submitted.await(5, TimeUnit.SECONDS));
                assertThrows(
                        TimeoutException.class,
                        () -> result.get(100, TimeUnit.MILLISECONDS),
                        "submission alone must not complete the blocking terminal");
                f.complete();
                assertEquals(
                        request ? new Reply("accepted") : null, result.get(5, TimeUnit.SECONDS));
                assertEquals(1, f.submissions.get());
            } finally {
                f.complete();
            }
        }
    }

    @Test
    @Timeout(10)
    void handlerTurnRejectsBothTerminalsBeforeSubmissionAndLeavesCallsUsable() {
        try (Fixture f = new Fixture();
                var jobs =
                        new ZLinkApplicationJobQueue(
                                ZLinkApplicationJobQueueProfile.BALANCED,
                                OptionalLong.of(1),
                                new ZLinkApplicationJobQueue.ProcessorCandidates(
                                        1, null, null, null))) {
            f.complete();
            var serial =
                    new ZLinkSerialExecutionQueue(
                            Runnable::run, ZLinkExecutionLanePolicy.generic());
            var permit =
                    jobs.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .join();
            CompletionStage<Void> turn;
            var invocation =
                    ZLinkHandlerMethodInvoker.prepare(
                            ZLinkHandlerMethodInvoker.requireHandlerMethodForTypes(
                                    BlockingHandler.class,
                                    ZLinkHandlerMethodInvoker.HANDLER_METHOD_NAME),
                            List.of());
            try (var ignored = ZLinkApplicationJobContext.enter(permit)) {
                turn =
                        serial.enqueue(
                                () ->
                                        invocation
                                                .invoke(
                                                        new BlockingHandler(
                                                                () -> {
                                                                    assertTrue(
                                                                            ZLinkApplicationJobContext
                                                                                    .current()
                                                                                    .isPresent());
                                                                    assertNull(
                                                                            ZLinkSuspendInvocationContext
                                                                                    .currentApplicationExecution());
                                                                    assertNull(
                                                                            ZLinkStateLane
                                                                                    .current());
                                                                    f.assertRejected();
                                                                }),
                                                        new Object[0])
                                                .thenApply(ignoredReply -> null),
                                null);
            } finally {
                permit.abandonReservation();
            }
            turn.toCompletableFuture().join();
            serial.awaitQuiescence().toCompletableFuture().join();
            f.assertCallsStillUsable();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @Timeout(60)
    void spotTurnRejectsBothTerminalsWithOnlyTheExistingSpotMarker(boolean sharedGate) {
        long requestTime = System.nanoTime();
        try (Fixture f = new Fixture(() -> requestTime)) {
            var activation =
                    new ZLinkSuspendInvocationContext.ApplicationExecution(
                            "spot", null, sharedGate, sharedGate, ignored -> false);
            try (var ignored =
                    ZLinkSuspendInvocationContext.enterApplicationExecution(activation)) {
                assertTrue(ZLinkApplicationJobContext.current().isEmpty());
                assertNull(ZLinkStateLane.current());
                f.assertRejected();
            }
            // Make the backend results available only after the rejection checks.
            f.complete();
            f.assertCallsStillUsable();
        }
    }

    @Test
    @Timeout(10)
    void stateLaneRejectsBothTerminalsBeforeSubmissionAndLeavesCallsUsable() {
        var lane = new ZLinkStateLane(Runnable::run);
        try (Fixture f = new Fixture()) {
            f.complete();
            lane.runAsync(
                            () -> {
                                assertTrue(ZLinkApplicationJobContext.current().isEmpty());
                                assertNull(
                                        ZLinkSuspendInvocationContext
                                                .currentApplicationExecution());
                                assertSame(lane, ZLinkStateLane.current());
                                f.assertRejected();
                            })
                    .toCompletableFuture()
                    .join();
            f.assertCallsStillUsable();
        } finally {
            lane.closeAsync().toCompletableFuture().join();
        }
    }

    @ParameterizedTest
    @Timeout(10)
    @ValueSource(booleans = {false, true})
    void syncAndAsyncTerminalsShareTheSingleUseGate(boolean syncFirst) {
        try (Fixture f = new Fixture()) {
            f.complete();
            if (syncFirst) {
                f.send.submit_sync();
                f.request.submit_sync(Reply.class);
                assertInvalid(
                        assertThrows(
                                        CompletionException.class,
                                        () -> f.send.submit().toCompletableFuture().join())
                                .getCause());
                assertInvalid(
                        assertThrows(
                                        CompletionException.class,
                                        () ->
                                                f.request
                                                        .submit(Reply.class)
                                                        .toCompletableFuture()
                                                        .join())
                                .getCause());
            } else {
                f.send.submit().toCompletableFuture().join();
                f.request.submit(Reply.class).toCompletableFuture().join();
                assertInvalid(assertThrows(ZLinkFrameworkException.class, f.send::submit_sync));
                assertInvalid(
                        assertThrows(
                                ZLinkFrameworkException.class,
                                () -> f.request.submit_sync(Reply.class)));
            }
            assertEquals(2, f.submissions.get());
        }
    }

    @Test
    @Timeout(10)
    void blockingTerminalsPreserveFrameworkFailureKindsWithoutCompletionWrappers() {
        try (Fixture f = new Fixture()) {
            var failure =
                    new ZLinkFrameworkException(ZLinkFrameworkErrorKind.UNAVAILABLE, "route lost");
            f.admission.completeExceptionally(failure);
            f.replyReady.completeExceptionally(failure);
            assertSame(failure, assertThrows(ZLinkFrameworkException.class, f.send::submit_sync));
            assertSame(
                    failure,
                    assertThrows(
                            ZLinkFrameworkException.class,
                            () -> f.request.submit_sync(Reply.class)));
            assertEquals(2, f.submissions.get());
        }
    }

    private static void assertInvalid(Throwable failure) {
        assertEquals(
                ZLinkFrameworkErrorKind.INVALID_OPERATION,
                assertInstanceOf(ZLinkFrameworkException.class, failure).kind());
    }

    public static final class BlockingHandler {
        private final Runnable check;

        BlockingHandler(Runnable check) {
            this.check = check;
        }

        public CompletionStage<Void> handle() {
            check.run();
            return CompletableFuture.completedFuture(null);
        }
    }

    private record Reply(String value) {}

    private static final class Fixture implements AutoCloseable {
        final ZLinkChannelSocketRegistry sockets;
        final CompletableFuture<Void> admission = new CompletableFuture<>();
        final CompletableFuture<Void> replyReady = new CompletableFuture<>();
        final AtomicInteger submissions = new AtomicInteger();
        final CountDownLatch submitted = new CountDownLatch(1);
        final Message sendPayload = Message.from("send");
        final Message requestPayload = Message.from("request");
        final ZLinkChannelCallRuntime runtime;
        final ZLinkSendCall send;
        final ZLinkRequestCall request;

        Fixture() {
            this(System::nanoTime);
        }

        Fixture(LongSupplier nanoTime) {
            sockets = new ZLinkChannelSocketRegistry(null, nanoTime, () -> false);
            var options = new DefaultZLinkFrameworkOptions();
            runtime =
                    new ZLinkChannelCallRuntime(
                            new ZLinkMessageFlowTracer(
                                    options.registration().dispatchOptions(),
                                    systems.zlink.framework.runtime.internal.handlers
                                            .ZLinkHandlerActivator.reflection(),
                                    Runnable::run),
                            new ZLinkChannelReplyDecoder(new ZLinkJsonMessageSerializer()),
                            null,
                            null,
                            nanoTime);
            var node =
                    (ZLinkInternalSpotNode)
                            Proxy.newProxyInstance(
                                    getClass().getClassLoader(),
                                    new Class<?>[] {ZLinkInternalSpotNode.class},
                                    (proxy, method, args) -> {
                                        if (method.getName().equals("operationRegistry")
                                                || method.getName().equals("sourceTransportLane")) {
                                            return null;
                                        }
                                        if (method.getName().equals("name")) {
                                            return "orders";
                                        }
                                        if (method.getName().equals("sendToChannel")) {
                                            submissions.incrementAndGet();
                                            submitted.countDown();
                                            return admission;
                                        }
                                        if (method.getName().equals("requestToChannel")) {
                                            var operations =
                                                    (ZLinkServiceOperationRegistry) args[4];
                                            operations.<ZLinkBackendReceived>submitTerminal(
                                                    (UUID) args[5],
                                                    (Duration) args[3],
                                                    terminal -> {
                                                        submissions.incrementAndGet();
                                                        submitted.countDown();
                                                        var physical =
                                                                replyReady.thenApply(
                                                                        ignored -> {
                                                                            var bytes =
                                                                                    new ZLinkJsonMessageSerializer()
                                                                                            .serialize(
                                                                                                    new Reply(
                                                                                                            "accepted"))
                                                                                            .bytes();
                                                                            return new ZLinkBackendReceived(
                                                                                    ZLinkBackendRequestResult
                                                                                            .OK,
                                                                                    Optional
                                                                                            .empty(),
                                                                                    Optional
                                                                                            .empty(),
                                                                                    Optional
                                                                                            .empty(),
                                                                                    List.of(
                                                                                            Message
                                                                                                    .from(
                                                                                                            bytes)));
                                                                        });
                                                        physical.whenComplete(terminal);
                                                        return physical;
                                                    },
                                                    ZLinkBackendReceived::close,
                                                    (ZLinkServiceOperationRegistry.Operation<?>)
                                                            args[7]);
                                            return null;
                                        }
                                        throw new AssertionError(
                                                "unexpected backend call: " + method);
                                    });
            sockets.registerSpotRouterNode("orders", node);
            send =
                    new ChannelSendCall(
                            runtime,
                            "orders",
                            sockets,
                            ZLinkFrameworkMultipartView.owned(sendPayload),
                            "packet");
            request =
                    new ChannelRequestCall(
                            runtime,
                            "orders",
                            sockets,
                            Duration.ofSeconds(5),
                            ZLinkFrameworkMultipartView.owned(requestPayload),
                            Optional.of("packet"),
                            null,
                            "application/json",
                            null,
                            null,
                            null);
        }

        void complete() {
            admission.complete(null);
            replyReady.complete(null);
        }

        void assertRejected() {
            assertInvalid(assertThrows(ZLinkFrameworkException.class, send::submit_sync));
            assertInvalid(
                    assertThrows(
                            ZLinkFrameworkException.class, () -> request.submit_sync(Reply.class)));
            assertEquals(0, submissions.get(), "runtime rejection must precede backend submission");
            assertFalse(sendPayload.empty(), "runtime rejection must preserve the send payload");
            assertFalse(
                    requestPayload.empty(), "runtime rejection must preserve the request payload");
        }

        void assertCallsStillUsable() {
            assertTrue(ZLinkApplicationJobContext.current().isEmpty());
            assertNull(ZLinkSuspendInvocationContext.currentApplicationExecution());
            assertNull(ZLinkStateLane.current());
            send.submit_sync();
            assertEquals(new Reply("accepted"), request.submit_sync(Reply.class));
            assertEquals(
                    2,
                    submissions.get(),
                    "runtime rejection must not consume either terminal gate");
        }

        @Override
        public void close() {
            runtime.beginClose();
            sendPayload.close();
            requestPayload.close();
        }
    }
}
