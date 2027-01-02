package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.runtime.channels.ZLinkChannelSubmissionAssertions.assertSubmitFailure;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.RequestSubmission;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.channels.ZLinkRequestCall;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendContext;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendDealerSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkChannelBackendAdapter;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Delayed;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

final class ZLinkClientServerReadyWaitTest {
    @Test
    void publicPendingCapacitySendWaitsBeyondThreeSecondsAndCompletesOnce() throws Exception {
        try (Fixture fixture = new Fixture(Duration.ofSeconds(2))) {
            fixture.admit();
            fixture.sendAdmission = new CompletableFuture<>();
            var completed = new AtomicInteger();
            var pending =
                    fixture.runtime
                            .sendToChannel("orders", new Request("capacity"))
                            .submit()
                            .whenComplete((value, failure) -> completed.incrementAndGet())
                            .toCompletableFuture();
            Thread.sleep(3100);
            assertFalse(pending.isDone());
            fixture.sendAdmission.complete(null);
            pending.get(1, TimeUnit.SECONDS);
            assertEquals(1, completed.get());
            assertEquals(1, fixture.businessSends.get());
        }
    }

    @Test
    void publicPendingCapacitySendRouteRemovalIsUnavailable() throws Exception {
        try (Fixture fixture = new Fixture(Duration.ofSeconds(2))) {
            fixture.admit();
            fixture.sendAdmission = new CompletableFuture<>();
            var pending =
                    fixture.runtime
                            .sendToChannel("orders", new Request("removed"))
                            .submit()
                            .toCompletableFuture();
            assertFalse(pending.isDone());
            fixture.sendAdmission.completeExceptionally(
                    new ZlinkSubmitException(SubmitResult.NOT_FOUND));
            var failure = assertThrows(CompletionException.class, pending::join);
            assertEquals(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            assertEquals(1, fixture.businessSends.get());
        }
    }

    @Test
    void publicPendingCapacitySendSocketCloseIsShuttingDown() throws Exception {
        try (Fixture fixture = new Fixture(Duration.ofSeconds(2))) {
            fixture.admit();
            fixture.sendAdmission = new CompletableFuture<>();
            var pending =
                    fixture.runtime
                            .sendToChannel("orders", new Request("closed"))
                            .submit()
                            .toCompletableFuture();
            assertFalse(pending.isDone());
            fixture.runtime.close();
            var failure = assertThrows(CompletionException.class, pending::join);
            assertEquals(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            assertEquals(1, fixture.businessSends.get());
        }
    }

    @Test
    void requestTimeoutIncludesClientServerReadiness() throws Exception {
        try (Fixture fixture = new Fixture(Duration.ofSeconds(2))) {
            ZLinkRequestCall call =
                    fixture.runtime
                            .requestToChannel("orders", new Request("short"))
                            .timeout(Duration.ofMillis(150));
            CompletableFuture<Reply> reply = call.submit(Reply.class).toCompletableFuture();
            assertFalse(reply.isDone(), "backpressured request must wait until its deadline");
            fixture.time.advanceBy(Duration.ofMillis(150).toNanos());
            assertDeadlineExceeded(reply);
            assertTrue(fixture.lastPendingAdmitted.get().isCancelled());
            assertTrue(fixture.lastPendingReply.get().isCancelled());
        }
    }

    @Test
    void readinessConsumesRequestBudget() throws Exception {
        try (Fixture fixture = new Fixture(Duration.ofSeconds(2))) {
            ZLinkRequestCall call =
                    fixture.runtime
                            .requestToChannel("orders", new Request("late"))
                            .timeout(Duration.ofMillis(400));
            CompletableFuture<Reply> reply = call.submit(Reply.class).toCompletableFuture();
            assertFalse(reply.isDone());
            fixture.time.advanceBy(Duration.ofMillis(150).toNanos());
            fixture.admit();

            assertEquals(new Reply("reply"), reply.get(2, TimeUnit.SECONDS));
            assertEquals(1, fixture.businessRequests.get());
        }
    }

    @Test
    void replyUsesBudgetRemainingAfterReadiness() throws Exception {
        try (Fixture fixture = new Fixture(Duration.ofSeconds(2))) {
            fixture.replyImmediately = false;
            ZLinkRequestCall call =
                    fixture.runtime
                            .requestToChannel("orders", new Request("pending"))
                            .timeout(Duration.ofMillis(400));
            long started = fixture.time.nanoTime();

            CompletableFuture<Reply> reply = call.submit(Reply.class).toCompletableFuture();
            assertFalse(reply.isDone());
            fixture.time.advanceBy(Duration.ofMillis(150).toNanos());
            fixture.admit();
            assertTrue(fixture.businessRequestStarted.await(1, TimeUnit.SECONDS));
            assertEquals(1, fixture.businessRequests.get());
            assertFalse(reply.isDone());
            fixture.time.advanceBy(Duration.ofMillis(250).toNanos() - 1);
            assertFalse(
                    reply.isDone(), "the request must remain pending before its reply deadline");
            fixture.time.advanceBy(1);
            reply.handle((value, failure) -> null).get(1, TimeUnit.SECONDS);
            assertTrue(reply.isDone(), "the original call deadline must settle the request");
            CompletionException failure = assertThrows(CompletionException.class, reply::join);
            assertEquals(
                    ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            assertEquals(started + Duration.ofMillis(400).toNanos(), fixture.time.nanoTime());
        }
    }

    @Test
    void publicSendWaitsBeyondThreeSecondsThenAdmitsExactlyOnce() throws Exception {
        try (Fixture fixture = new Fixture(Duration.ofSeconds(2))) {
            fixture.sendAdmission = new CompletableFuture<>();
            var pending =
                    fixture.runtime
                            .sendToChannel("orders", new Request("held"))
                            .submit()
                            .toCompletableFuture();
            Thread.sleep(3100);
            assertFalse(pending.isDone());
            fixture.admit();
            pending.get(1, TimeUnit.SECONDS);
            assertEquals(1, fixture.businessSends.get());
        }
    }

    @Test
    void publicSendCallerCancellationDoesNotCancelReadiness() throws Exception {
        try (Fixture fixture = new Fixture(Duration.ofSeconds(2))) {
            fixture.sendAdmission = new CompletableFuture<>();
            var pending =
                    fixture.runtime
                            .sendToChannel("orders", new Request("held"))
                            .submit()
                            .toCompletableFuture();
            assertTrue(pending.cancel(false));
            assertFalse(fixture.sendAdmission.isCancelled());
            fixture.admit();
            assertTrue(fixture.businessSendStarted.await(1, TimeUnit.SECONDS));
            assertEquals(1, fixture.businessSends.get());
        }
    }

    @Test
    void publicSendReadinessEndsOnShutdown() throws Exception {
        try (Fixture fixture = new Fixture(Duration.ofSeconds(2))) {
            fixture.sendAdmission = new CompletableFuture<>();
            var pending =
                    fixture.runtime
                            .sendToChannel("orders", new Request("held"))
                            .submit()
                            .toCompletableFuture();
            fixture.runtime.close();
            var failure = assertThrows(CompletionException.class, pending::join);
            assertEquals(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
        }
    }

    @Test
    void capacityWaitKeepsWaitingWhileReadyWeightedServerExistsDuringDrain() throws Exception {
        try (Fixture fixture = new Fixture(Duration.ofSeconds(2))) {
            fixture.connectTarget(100);
            fixture.awaitTarget(100);
            fixture.admit();
            fixture.sendAdmission = new CompletableFuture<>();
            var pending =
                    fixture.runtime
                            .sendToChannel("orders", new Request("capacity-drain"))
                            .submit()
                            .toCompletableFuture();
            fixture.runtime.markClientServerDraining();
            assertFalse(pending.isDone());
            fixture.sendAdmission.complete(null);
            pending.get(1, TimeUnit.SECONDS);
        }
    }

    @Test
    void pendingSendEndsWhenLastReadyServerIsRemovedDuringDrain() throws Exception {
        try (Fixture fixture = new Fixture(Duration.ofSeconds(2))) {
            fixture.connectTarget(100);
            fixture.awaitTarget(100);
            fixture.admit();
            fixture.sendAdmission = new CompletableFuture<>();
            var pending =
                    fixture.runtime
                            .sendToChannel("orders", new Request("drain-removed-target"))
                            .submit()
                            .toCompletableFuture();
            fixture.runtime.markClientServerDraining();
            assertFalse(pending.isDone());

            fixture.runtime
                    .clientServerClientRuntime("orders")
                    .removeManualEndpoint("inproc://ready-wait");

            var failure = assertThrows(CompletionException.class, pending::join);
            assertEquals(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
        }
    }

    @Test
    void pendingSendEndsWhenDrainLeavesNoEligibleWeightedServer() throws Exception {
        try (Fixture fixture = new Fixture(Duration.ofSeconds(2))) {
            fixture.connectTarget(0);
            fixture.awaitTarget(0);
            fixture.sendAdmission = new CompletableFuture<>();
            var pending =
                    fixture.runtime
                            .sendToChannel("orders", new Request("drain-no-target"))
                            .submit()
                            .toCompletableFuture();
            fixture.runtime.markClientServerDraining();
            var failure =
                    assertThrows(
                            CompletionException.class,
                            () -> pending.orTimeout(1, TimeUnit.SECONDS).join());
            assertEquals(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
        }
    }

    @Test
    void alreadySentRequestStillWaitsForReplyDuringDrain() throws Exception {
        try (Fixture fixture = new Fixture(Duration.ofSeconds(2))) {
            fixture.connectTarget(0);
            fixture.awaitTarget(0);
            fixture.admit();
            fixture.replyImmediately = false;
            var reply =
                    fixture.runtime
                            .requestToChannel("orders", new Request("sent-drain"))
                            .submit(Reply.class)
                            .toCompletableFuture();
            assertTrue(fixture.businessRequestStarted.await(1, TimeUnit.SECONDS));
            fixture.runtime.markClientServerDraining();
            assertFalse(reply.isDone());
            fixture.lastPendingReply
                    .get()
                    .complete(Fixture.replyParts(fixture.lastRequestHeader.get()));
            assertEquals(new Reply("reply"), reply.get(1, TimeUnit.SECONDS));
        }
    }

    @Test
    void admittedRaceKeepsSendSuccessAndEndsRequestAsShuttingDown() throws Exception {
        try (Fixture fixture = new Fixture(Duration.ofSeconds(2))) {
            fixture.connectTarget(0);
            fixture.awaitTarget(0);
            fixture.sendAdmission = new RaceAdmission();
            var send =
                    fixture.runtime
                            .sendToChannel("orders", new Request("send-race"))
                            .submit()
                            .toCompletableFuture();
            fixture.requestAdmission = new RaceAdmission();
            var request =
                    fixture.runtime
                            .requestToChannel("orders", new Request("request-race"))
                            .submit(Reply.class)
                            .toCompletableFuture();
            fixture.runtime.markClientServerDraining();
            fixture.sendAdmission.complete(null);
            fixture.requestAdmission.complete(null);
            send.get(1, TimeUnit.SECONDS);
            var failure =
                    assertThrows(
                            CompletionException.class,
                            () -> request.orTimeout(1, TimeUnit.SECONDS).join());
            assertEquals(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
        }
    }

    @Test
    void pendingRequestRegisteredBeforeDrainFailsAsShuttingDown() throws Exception {
        try (Fixture fixture = new Fixture(Duration.ofSeconds(2))) {
            fixture.connectTarget(0);
            fixture.awaitTarget(0);
            fixture.requestAdmission = new CompletableFuture<>();
            var request =
                    fixture.runtime
                            .requestToChannel("orders", new Request("before-drain"))
                            .submit(Reply.class)
                            .toCompletableFuture();
            var clientRuntime = fixture.runtime.clientServerClientRuntime("orders");
            assertEquals(1, clientRuntime.drainWaiterCount());
            assertFalse(request.isDone());

            fixture.runtime.markClientServerDraining();
            var failure =
                    assertThrows(
                            CompletionException.class,
                            () -> request.orTimeout(1, TimeUnit.SECONDS).join());
            assertEquals(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            assertEquals(0, clientRuntime.drainWaiterCount());
        }
    }

    @Test
    void pendingRequestRegisteredAfterDrainStartedFailsAsShuttingDown() throws Exception {
        try (Fixture fixture = new Fixture(Duration.ofSeconds(2))) {
            fixture.connectTarget(0);
            fixture.awaitTarget(0);
            fixture.runtime.markClientServerDraining();
            fixture.requestAdmission = new CompletableFuture<>();
            var request =
                    fixture.runtime
                            .requestToChannel("orders", new Request("after-drain"))
                            .submit(Reply.class)
                            .toCompletableFuture();
            var failure =
                    assertThrows(
                            CompletionException.class,
                            () -> request.orTimeout(1, TimeUnit.SECONDS).join());
            assertEquals(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            assertEquals(0, fixture.runtime.clientServerClientRuntime("orders").drainWaiterCount());
        }
    }

    @Test
    void alreadyAdmittedBackpressuredRequestLeavesNoDrainWaiter() throws Exception {
        try (Fixture fixture = new Fixture(Duration.ofSeconds(2))) {
            fixture.connectTarget(100);
            fixture.awaitTarget(100);
            fixture.requestAdmission = CompletableFuture.completedFuture(null);
            var request =
                    fixture.runtime
                            .requestToChannel("orders", new Request("pre-admitted"))
                            .submit(Reply.class)
                            .toCompletableFuture();
            var clientRuntime = fixture.runtime.clientServerClientRuntime("orders");
            assertEquals(0, clientRuntime.drainWaiterCount());

            fixture.lastPendingReply
                    .get()
                    .complete(Fixture.replyParts(fixture.lastRequestHeader.get()));
            assertEquals(new Reply("reply"), request.get(1, TimeUnit.SECONDS));
            assertEquals(0, clientRuntime.drainWaiterCount());
        }
    }

    @Test
    void readyRequestHasAtMostOriginalBudget() throws Exception {
        try (Fixture fixture = new Fixture(Duration.ofSeconds(2))) {
            ZLinkRequestCall call =
                    fixture.runtime
                            .requestToChannel("orders", new Request("cap-ready"))
                            .timeout(Duration.ofSeconds(8));
            CompletableFuture<Reply> reply = call.submit(Reply.class).toCompletableFuture();
            assertFalse(reply.isDone());
            fixture.time.advanceBy(Duration.ofMillis(500).toNanos());
            fixture.admit();

            assertEquals(new Reply("reply"), reply.get(2, TimeUnit.SECONDS));
            assertEquals(1, fixture.businessRequests.get());
            assertTrue(fixture.requestTimeout.get().compareTo(Duration.ofSeconds(8)) <= 0);
        }
    }

    @Test
    void unregisteredChannelEndsAsNotFoundWithoutAdmissionWait() throws Exception {
        try (Fixture fixture = new Fixture(Duration.ofSeconds(2))) {
            long started = fixture.time.nanoTime();
            var requestFailure =
                    assertSubmitFailure(
                            systems.zlink.framework.errors.ZLinkConfigurationException.class,
                            () ->
                                    fixture.runtime
                                            .requestToChannel("missing", new Request("missing"))
                                            .submit(Reply.class));
            assertEquals(ZLinkFrameworkErrorKind.NOT_FOUND, requestFailure.kind());
            var sendFailure =
                    assertSubmitFailure(
                            systems.zlink.framework.errors.ZLinkConfigurationException.class,
                            () ->
                                    fixture.runtime
                                            .sendToChannel("missing", new Request("missing"))
                                            .submit());
            assertEquals(ZLinkFrameworkErrorKind.NOT_FOUND, sendFailure.kind());
            assertEquals(started, fixture.time.nanoTime());
            assertEquals(0, fixture.businessRequests.get());
        }
    }

    private static void assertDeadlineExceeded(CompletableFuture<Reply> reply) throws Exception {
        reply.handle((value, failure) -> null).get(2, TimeUnit.SECONDS);
        CompletionException failure = assertThrows(CompletionException.class, reply::join);
        assertEquals(
                ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
    }

    private record Request(String value) {}

    private record Reply(String value) {}

    private static final class Fixture implements AutoCloseable {
        private final ManualTime time = new ManualTime();
        private final AtomicInteger businessRequests = new AtomicInteger();
        private final AtomicInteger businessSends = new AtomicInteger();
        private final CountDownLatch businessSendStarted = new CountDownLatch(1);
        private final CountDownLatch businessRequestStarted = new CountDownLatch(1);
        private final AtomicReference<Duration> requestTimeout = new AtomicReference<>();
        private final AtomicReference<CompletableFuture<Void>> lastPendingAdmitted =
                new AtomicReference<>();
        private final AtomicReference<CompletableFuture<List<Message>>> lastPendingReply =
                new AtomicReference<>();
        private final AtomicReference<ZLinkChannelEnvelope.Header> lastRequestHeader =
                new AtomicReference<>();
        private final java.util.concurrent.LinkedBlockingQueue<
                        systems.zlink.framework.runtime.internal.backend
                                .ZLinkBackendSocketMonitorEvent>
                monitorEvents = new java.util.concurrent.LinkedBlockingQueue<>();
        private final java.util.concurrent.Semaphore monitorWake =
                new java.util.concurrent.Semaphore(0);
        private volatile CompletableFuture<Void> sendAdmission =
                CompletableFuture.completedFuture(null);
        private volatile CompletableFuture<Void> requestAdmission;
        private volatile boolean admitted;
        private volatile boolean replyImmediately = true;
        private final ZLinkChannelRuntime runtime;

        private Fixture(Duration channelTimeout) {
            ZLinkBackendDealerSocket dealer =
                    (ZLinkBackendDealerSocket)
                            Proxy.newProxyInstance(
                                    getClass().getClassLoader(),
                                    new Class<?>[] {ZLinkBackendDealerSocket.class},
                                    (proxy, method, args) ->
                                            switch (method.getName()) {
                                                case "configureClientServerOptions",
                                                        "enableClientServerPoller",
                                                        "setChannelName",
                                                        "connect",
                                                        "disconnect" ->
                                                        null;
                                                case "signalClientServerPoller" -> {
                                                    monitorWake.release();
                                                    yield null;
                                                }
                                                case "recvMonitorDontWait" -> monitorEvents.poll();
                                                case "waitForClientServerEvents" -> {
                                                    if (!monitorEvents.isEmpty()) {
                                                        yield ZLinkBackendDealerSocket
                                                                .EVENT_MONITOR_READY;
                                                    }
                                                    Duration wait = (Duration) args[0];
                                                    try {
                                                        yield monitorWake.tryAcquire(
                                                                        Math.max(
                                                                                1L,
                                                                                wait.toMillis()),
                                                                        TimeUnit.MILLISECONDS)
                                                                ? ZLinkBackendDealerSocket
                                                                        .EVENT_MONITOR_READY
                                                                : 0;
                                                    } catch (InterruptedException interrupted) {
                                                        Thread.currentThread().interrupt();
                                                        yield 0;
                                                    }
                                                }
                                                case "connectionAttemptsSnapshot" ->
                                                        List.of(
                                                                new systems.zlink.contracts.sockets
                                                                        .ConnectionAttempt(
                                                                        "inproc://ready-wait",
                                                                        1,
                                                                        1,
                                                                        0,
                                                                        systems.zlink.contracts
                                                                                .sockets
                                                                                .ConnectionAttemptState
                                                                                .CONNECTED,
                                                                        new systems.zlink.contracts
                                                                                .sockets
                                                                                .ConnectionFailure(
                                                                                systems.zlink
                                                                                        .contracts
                                                                                        .sockets
                                                                                        .ConnectionFailureKind
                                                                                        .NONE,
                                                                                systems.zlink
                                                                                        .contracts
                                                                                        .sockets
                                                                                        .ConnectionFailureStage
                                                                                        .NONE,
                                                                                0,
                                                                                0)));
                                                case "name" -> "ready-wait-dealer";
                                                case "hashCode" -> System.identityHashCode(proxy);
                                                case "equals" -> proxy == args[0];
                                                case "sendDirect" -> {
                                                    businessSends.incrementAndGet();
                                                    businessSendStarted.countDown();
                                                    yield sendAdmission;
                                                }
                                                case "submitRequestDirect" -> {
                                                    Message record = (Message) args[0];
                                                    Duration timeout = (Duration) args[1];
                                                    requestTimeout.set(timeout);
                                                    businessRequests.incrementAndGet();
                                                    businessRequestStarted.countDown();
                                                    var header =
                                                            ZLinkChannelEnvelope.decodeRecord(
                                                                            List.of(record), false)
                                                                    .header();
                                                    lastRequestHeader.set(header);
                                                    if (admitted) {
                                                        CompletableFuture<List<Message>> reply =
                                                                replyImmediately
                                                                        ? CompletableFuture
                                                                                .completedFuture(
                                                                                        replyParts(
                                                                                                header))
                                                                        : new CompletableFuture<>();
                                                        lastPendingReply.set(reply);
                                                        yield new SimpleSubmission(
                                                                SubmitResult.OK,
                                                                CompletableFuture.completedFuture(
                                                                        null),
                                                                reply);
                                                    }
                                                    CompletableFuture<Void> pendingAdmitted =
                                                            requestAdmission == null
                                                                    ? new CompletableFuture<>()
                                                                    : requestAdmission;
                                                    CompletableFuture<List<Message>> pendingReply =
                                                            new CompletableFuture<>();
                                                    lastPendingAdmitted.set(pendingAdmitted);
                                                    lastPendingReply.set(pendingReply);
                                                    yield new SimpleSubmission(
                                                            SubmitResult.BACKPRESSURED,
                                                            pendingAdmitted,
                                                            pendingReply);
                                                }
                                                case "close" -> {
                                                    sendAdmission.completeExceptionally(
                                                            new ZlinkSubmitException(
                                                                    SubmitResult.TERMINATED));
                                                    var r = lastPendingReply.get();
                                                    if (r != null) {
                                                        r.completeExceptionally(
                                                                new ZlinkSubmitException(
                                                                        SubmitResult.TERMINATED));
                                                    }
                                                    yield null;
                                                }
                                                default ->
                                                        throw new UnsupportedOperationException(
                                                                method.toString());
                                            });
            ZLinkBackendContext context =
                    new ZLinkBackendContext() {
                        @Override
                        public String name() {
                            return "ready-wait-context";
                        }

                        @Override
                        public void shutdown() {}

                        @Override
                        public void close() {}
                    };
            ZLinkChannelBackendAdapter backend =
                    (ZLinkChannelBackendAdapter)
                            Proxy.newProxyInstance(
                                    getClass().getClassLoader(),
                                    new Class<?>[] {ZLinkChannelBackendAdapter.class},
                                    (proxy, method, args) ->
                                            switch (method.getName()) {
                                                case "createContext" -> context;
                                                case "createDealerSocket" -> dealer;
                                                default ->
                                                        throw new UnsupportedOperationException(
                                                                method.toString());
                                            });
            DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
            options.setDefaultRequestTimeout(channelTimeout);
            options.addClientServerChannel("orders").client().connect("inproc://ready-wait");
            runtime =
                    new ZLinkChannelRuntime(
                            backend,
                            context,
                            true,
                            null,
                            null,
                            options.registration(),
                            new ZLinkJsonMessageSerializer(),
                            ZLinkHandlerActivator.reflection(),
                            null,
                            (ignoredBackend, ignoredKey) ->
                                    (ignoredSubmission, ignoredCleanup) -> {
                                        throw new AssertionError(
                                                "one-way admission is not used by this fixture");
                                    },
                            time::nanoTime,
                            time::advanceBy,
                            time);
        }

        private void admit() {
            admitted = true;
            sendAdmission.complete(null);
            CompletableFuture<Void> pendingAdmitted = lastPendingAdmitted.get();
            if (pendingAdmitted != null) {
                pendingAdmitted.complete(null);
            }
            if (replyImmediately) {
                CompletableFuture<List<Message>> pendingReply = lastPendingReply.get();
                ZLinkChannelEnvelope.Header header = lastRequestHeader.get();
                if (pendingReply != null && header != null) {
                    pendingReply.complete(replyParts(header));
                }
            }
        }

        private void connectTarget(int weight) {
            var rid = systems.zlink.contracts.core.RoutingId.from("ready-wait-server");
            // Monitor state is injected through the same dealer poller path used in production.
            monitorEvents.add(
                    new systems.zlink.framework.runtime.internal.backend
                            .ZLinkBackendSocketMonitorEvent(
                            "CONNECTION_READY",
                            java.util.Optional.of(rid),
                            "inproc://client",
                            "inproc://ready-wait",
                            0,
                            0,
                            1));
            monitorEvents.add(
                    new systems.zlink.framework.runtime.internal.backend
                            .ZLinkBackendSocketMonitorEvent(
                            "PEER_WEIGHT_CHANGED",
                            java.util.Optional.of(rid),
                            "inproc://client",
                            "inproc://ready-wait",
                            0,
                            weight,
                            1));
            monitorWake.release();
        }

        private void awaitTarget(int weight) throws Exception {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
            while (System.nanoTime() < deadline) {
                var targets = runtime.sockets.clientServerTargetSnapshots("orders");
                if (targets.size() == 1
                        && targets.getFirst().ready()
                        && targets.getFirst().weight() == weight) {
                    return;
                }
                Thread.yield();
            }
            throw new AssertionError("client target monitor state was not observed");
        }

        private static List<Message> replyParts(ZLinkChannelEnvelope.Header header) {
            return ZLinkChannelEnvelope.encodeRecord(
                    ZLinkChannelEnvelope.reply(header), Message.from("{\"value\":\"reply\"}"));
        }

        @Override
        public void close() {
            runtime.close();
        }
    }

    private static final class RaceAdmission extends CompletableFuture<Void> {
        @Override
        public boolean cancel(boolean mayInterruptIfRunning) {
            return false;
        }
    }

    private record SimpleSubmission(
            SubmitResult result,
            CompletionStage<Void> admitted,
            CompletionStage<List<Message>> reply)
            implements RequestSubmission {}

    private static final class ManualTime extends ScheduledThreadPoolExecutor {
        private final List<TimedTask> tasks = new ArrayList<>();
        private long nowNanos = Duration.ofSeconds(42).toNanos();

        private ManualTime() {
            super(1);
        }

        private long nanoTime() {
            return nowNanos;
        }

        @Override
        public ScheduledFuture<?> schedule(Runnable command, long delay, TimeUnit unit) {
            TimedTask task = new TimedTask(command, nowNanos + unit.toNanos(delay));
            tasks.add(task);
            return task;
        }

        @Override
        public ScheduledFuture<?> scheduleAtFixedRate(
                Runnable command, long initialDelay, long period, TimeUnit unit) {
            TimedTask task =
                    new TimedTask(
                            command, nowNanos + unit.toNanos(initialDelay), unit.toNanos(period));
            tasks.add(task);
            return task;
        }

        private void advanceBy(long nanos) {
            assertTrue(nanos >= 0, "the monotonic clock must not move backwards");
            long target = nowNanos + nanos;
            while (true) {
                TimedTask next =
                        tasks.stream()
                                .filter(task -> !task.isDone() && task.deadlineNanos <= target)
                                .min(Comparator.comparingLong(task -> task.deadlineNanos))
                                .orElse(null);
                if (next == null) {
                    nowNanos = target;
                    return;
                }
                tasks.remove(next);
                nowNanos = next.deadlineNanos;
                next.run();
            }
        }

        private final class TimedTask extends FutureTask<Void> implements ScheduledFuture<Void> {
            private long deadlineNanos;
            private final long periodNanos;

            private TimedTask(Runnable command, long deadlineNanos) {
                this(command, deadlineNanos, 0);
            }

            private TimedTask(Runnable command, long deadlineNanos, long periodNanos) {
                super(command, null);
                this.deadlineNanos = deadlineNanos;
                this.periodNanos = periodNanos;
            }

            @Override
            public void run() {
                if (periodNanos == 0) {
                    super.run();
                } else if (runAndReset()) {
                    deadlineNanos += periodNanos;
                    tasks.add(this);
                }
            }

            @Override
            public long getDelay(TimeUnit unit) {
                return unit.convert(deadlineNanos - nowNanos, TimeUnit.NANOSECONDS);
            }

            @Override
            public int compareTo(Delayed other) {
                return Long.compare(
                        getDelay(TimeUnit.NANOSECONDS), other.getDelay(TimeUnit.NANOSECONDS));
            }
        }
    }
}
