package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.eventing.MonitorEventType;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.messaging.RequestSubmission;
import systems.zlink.contracts.sockets.ConnectionAttempt;
import systems.zlink.contracts.sockets.ConnectionAttemptState;
import systems.zlink.contracts.sockets.ConnectionFailure;
import systems.zlink.contracts.sockets.ConnectionFailureKind;
import systems.zlink.contracts.sockets.ConnectionFailureStage;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.channels.ZLinkRequestStage;
import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.monitoring.ZLinkPeerState;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendContext;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendDealerSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendPublisherSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRecvMode;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRequestResult;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSocketMonitorEvent;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSubscriberSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkChannelBackendAdapter;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.locations.ZLinkClientServerServerDescriptor;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRequestMetricProbe;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRequestMetrics;
import systems.zlink.framework.runtime.internal.service.ZLinkRecordCodec;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;

/** Verification tests for ClientServer timeout, admission, and dispatch behavior. */
final class ZLinkClientServerReviewFixesTest {

    public record Ping(String value) {}

    public record Pong(String value) {}

    @Test
    void serializationTimeIsSubtractedFromTimeoutAndExpiredBudgetSkipsSubmit() {
        AtomicLong clock = new AtomicLong(1_000_000_000L);
        AtomicLong stepNanos = new AtomicLong(Duration.ofMillis(400).toNanos());
        AtomicInteger clockReads = new AtomicInteger();
        java.util.function.LongSupplier advancingClock =
                () -> {
                    int call = clockReads.incrementAndGet();
                    if (call % 2 == 0) {
                        return clock.addAndGet(stepNanos.get());
                    }
                    return clock.get();
                };

        AtomicInteger submitCalls = new AtomicInteger();
        AtomicReference<Duration> submittedTimeout = new AtomicReference<>();

        ZLinkBackendDealerSocket stubDealer =
                new StubDealerSocket() {
                    @Override
                    public RequestSubmission submitRequestDirect(Message record, Duration timeout) {
                        submitCalls.incrementAndGet();
                        submittedTimeout.set(timeout);
                        CompletableFuture<List<Message>> reply = new CompletableFuture<>();
                        Message replyBody =
                                Message.from("{\"value\":\"ok\"}".getBytes(StandardCharsets.UTF_8));
                        List<Message> replyParts =
                                ZLinkRecordCodec.channelMessage(
                                        ZLinkChannelEnvelope.encode(
                                                ZLinkChannelEnvelope.create(
                                                        ZLinkChannelEnvelope.KIND_RESPONSE,
                                                        "r3-budget",
                                                        "Pong",
                                                        ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                                                        null,
                                                        Map.of(),
                                                        null,
                                                        null),
                                                replyBody));
                        reply.complete(replyParts);
                        return new StubRequestSubmission(
                                SubmitResult.OK, CompletableFuture.completedFuture(null), reply);
                    }
                };

        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addClientServerChannel("r3-budget").client().connect("tcp://127.0.0.1:49001");

        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        new SingleDealerBackend(stubDealer),
                        new StubContext(),
                        false,
                        null,
                        null,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        type -> null,
                        null,
                        (b, k) -> (s, c) -> CompletableFuture.completedFuture(null),
                        advancingClock,
                        null,
                        null)) {
            // Case 1: Wire encoding consumes 400ms of 1000ms budget -> remaining 600ms passed.
            Pong ok =
                    runtime.requestToChannel("r3-budget", new Ping("half"))
                            .timeout(Duration.ofMillis(1000))
                            .submit(Pong.class)
                            .toCompletableFuture()
                            .join();
            assertEquals("ok", ok.value());
            assertEquals(1, submitCalls.get());
            assertEquals(
                    Duration.ofMillis(600),
                    submittedTimeout.get(),
                    "remaining timeout after serialization must be passed to dealer");

            // Case 2: Wire encoding consumes 1200ms > 1000ms budget -> DEADLINE_EXCEEDED without
            // submit.
            stepNanos.set(Duration.ofMillis(1200).toNanos());
            clockReads.set(0);
            CompletionException error =
                    assertThrows(
                            CompletionException.class,
                            () ->
                                    runtime.requestToChannel("r3-budget", new Ping("expired"))
                                            .timeout(Duration.ofMillis(1000))
                                            .submit(Pong.class)
                                            .toCompletableFuture()
                                            .join());
            assertTrue(error.getCause() instanceof ZLinkFrameworkException);
            assertEquals(
                    ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                    ((ZLinkFrameworkException) error.getCause()).kind());
            assertEquals(
                    1,
                    submitCalls.get(),
                    "dealer.submitRequestDirect must NOT be called when deadline already expired");
        }
    }

    @Test
    void immediateRequestCountsInflightRecordsCancelOnceAtCancelTimeAndClosesLateReply()
            throws Exception {
        // Simulate a reply already in flight from Core racing with caller cancellation.
        CompletableFuture<List<Message>> deferredReply =
                new CompletableFuture<>() {
                    @Override
                    public boolean cancel(boolean mayInterruptIfRunning) {
                        return false;
                    }
                };
        ZLinkBackendDealerSocket stubDealer =
                new StubDealerSocket() {
                    @Override
                    public RequestSubmission submitRequestDirect(Message record, Duration timeout) {
                        return new StubRequestSubmission(
                                SubmitResult.OK,
                                CompletableFuture.completedFuture(null),
                                deferredReply);
                    }
                };

        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addClientServerChannel("r3-cancel").client().connect("tcp://127.0.0.1:49002");

        try (ZLinkRequestMetricProbe probe = ZLinkRequestMetricProbe.install();
                ZLinkChannelRuntime runtime =
                        new ZLinkChannelRuntime(
                                new SingleDealerBackend(stubDealer),
                                new StubContext(),
                                false,
                                null,
                                null,
                                options.registration(),
                                new ZLinkJsonMessageSerializer(),
                                type -> null,
                                null,
                                (b, k) -> (s, c) -> CompletableFuture.completedFuture(null),
                                System::nanoTime,
                                null,
                                null)) {
            ZLinkRequestStage<Pong> stage =
                    runtime.requestToChannel("r3-cancel", new Ping("c"))
                            .timeout(Duration.ofSeconds(5))
                            .submit(Pong.class);

            // Immediately admitted request must count in public inflight metric.
            assertEquals(1L, probe.inflight("r3-cancel", "channel"));

            // Cancel BEFORE any reply arrives -> inflight drops to 0 and cancelled recorded ONCE
            // immediately.
            assertTrue(stage.toCompletableFuture().cancel(false));
            assertEquals(0L, probe.inflight("r3-cancel", "channel"));
            assertEquals(1L, probe.durationCount("r3-cancel", "channel", "cancelled"));

            // Now deliver a late reply -> must be closed without double-recording metric.
            Message latePart =
                    Message.from("{\"value\":\"late\"}".getBytes(StandardCharsets.UTF_8));
            assertTrue(latePart.refCount() > 0);
            deferredReply.complete(List.of(latePart));

            // The runtime closes the reply on its own thread. refCount() asks the native message
            // and fails when that close is halfway; size() does not touch it.
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (latePart.size() > 0 && System.nanoTime() < deadline) {
                Thread.sleep(5);
            }
            assertEquals(0, latePart.refCount(), "late reply Message must be closed");
            assertEquals(0L, probe.inflight("r3-cancel", "channel"));
            assertEquals(1L, probe.durationCount("r3-cancel", "channel", "cancelled"));
            assertEquals(0L, probe.durationCount("r3-cancel", "channel", "completed"));
        }
    }

    @Test
    void backpressuredRequestClosesRecordAndReplyOnceAcrossNormalCancelTimeoutAndShutdown()
            throws Exception {
        // 1. Normal completion after delayed admission.
        {
            CompletableFuture<Void> admitted = new CompletableFuture<>();
            CompletableFuture<List<Message>> reply = new CompletableFuture<>();
            StubDealerSocket dealer =
                    new StubDealerSocket() {
                        @Override
                        public RequestSubmission submitRequestDirect(
                                Message record, Duration timeout) {
                            return new StubRequestSubmission(
                                    SubmitResult.BACKPRESSURED, admitted, reply);
                        }
                    };
            try (ZLinkClientServerClientRuntime client =
                    new ZLinkClientServerClientRuntime(
                            "bp-normal", dealer, null, null, System::nanoTime)) {
                Message req = Message.from("req".getBytes(StandardCharsets.UTF_8));
                ZLinkRequestStage<String> stage =
                        client.requestRecord(
                                req,
                                Duration.ofSeconds(5),
                                parts ->
                                        new String(
                                                parts.get(0).toByteArray(), StandardCharsets.UTF_8),
                                null,
                                ZLinkRequestMetrics.NO_START);
                assertTrue(req.refCount() > 0);
                admitted.complete(null);
                assertEquals(0, req.refCount(), "record must close once binding admits");
                Message replyPart = Message.from("pong".getBytes(StandardCharsets.UTF_8));
                reply.complete(List.of(replyPart));
                assertEquals("pong", stage.toCompletableFuture().get(3, TimeUnit.SECONDS));
                assertEquals(0, replyPart.refCount(), "reply must close on normal completion");
            }
        }

        // 2. Caller cancellation while waiting.
        {
            CompletableFuture<Void> admitted = new CompletableFuture<>();
            CompletableFuture<List<Message>> reply = new CompletableFuture<>();
            StubDealerSocket dealer =
                    new StubDealerSocket() {
                        @Override
                        public RequestSubmission submitRequestDirect(
                                Message record, Duration timeout) {
                            return new StubRequestSubmission(
                                    SubmitResult.BACKPRESSURED, admitted, reply);
                        }
                    };
            try (ZLinkClientServerClientRuntime client =
                    new ZLinkClientServerClientRuntime(
                            "bp-cancel", dealer, null, null, System::nanoTime)) {
                Message req = Message.from("req".getBytes(StandardCharsets.UTF_8));
                ZLinkRequestStage<String> stage =
                        client.requestRecord(
                                req,
                                Duration.ofSeconds(5),
                                parts -> "x",
                                null,
                                ZLinkRequestMetrics.NO_START);
                assertTrue(stage.toCompletableFuture().cancel(false));
                assertThrows(CancellationException.class, () -> stage.toCompletableFuture().join());
                assertEquals(0, req.refCount(), "record must close on cancel");
                assertTrue(admitted.isCancelled(), "binding admitted must be cancelled");
                assertTrue(reply.isCancelled(), "binding reply must be cancelled");
            }
        }

        // 3. Deadline expiry while waiting.
        {
            CompletableFuture<Void> admitted = new CompletableFuture<>();
            CompletableFuture<List<Message>> reply = new CompletableFuture<>();
            StubDealerSocket dealer =
                    new StubDealerSocket() {
                        @Override
                        public RequestSubmission submitRequestDirect(
                                Message record, Duration timeout) {
                            return new StubRequestSubmission(
                                    SubmitResult.BACKPRESSURED, admitted, reply);
                        }
                    };
            try (ZLinkClientServerClientRuntime client =
                    new ZLinkClientServerClientRuntime(
                            "bp-timeout", dealer, null, null, System::nanoTime)) {
                Message req = Message.from("req".getBytes(StandardCharsets.UTF_8));
                ZLinkRequestStage<String> stage =
                        client.requestRecord(
                                req,
                                Duration.ofMillis(40),
                                parts -> "x",
                                null,
                                ZLinkRequestMetrics.NO_START);
                CompletionException failure =
                        assertThrows(
                                CompletionException.class,
                                () -> stage.toCompletableFuture().join());
                assertEquals(
                        ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                        ((ZLinkFrameworkException) failure.getCause()).kind());
                assertEquals(0, req.refCount(), "record must close on deadline expiry");
                assertTrue(admitted.isCancelled());
                assertTrue(reply.isCancelled());
            }
        }

        // 4. Shutdown while waiting.
        {
            CompletableFuture<Void> admitted = new CompletableFuture<>();
            CompletableFuture<List<Message>> reply = new CompletableFuture<>();
            StubDealerSocket dealer =
                    new StubDealerSocket() {
                        @Override
                        public RequestSubmission submitRequestDirect(
                                Message record, Duration timeout) {
                            return new StubRequestSubmission(
                                    SubmitResult.BACKPRESSURED, admitted, reply);
                        }
                    };
            ZLinkClientServerClientRuntime client =
                    new ZLinkClientServerClientRuntime(
                            "bp-shutdown", dealer, null, null, System::nanoTime);
            Message req = Message.from("req".getBytes(StandardCharsets.UTF_8));
            ZLinkRequestStage<String> stage =
                    client.requestRecord(
                            req,
                            Duration.ofSeconds(10),
                            parts -> "x",
                            null,
                            ZLinkRequestMetrics.NO_START);
            client.close();
            CompletionException failure =
                    assertThrows(
                            CompletionException.class, () -> stage.toCompletableFuture().join());
            assertEquals(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    ((ZLinkFrameworkException) failure.getCause()).kind());
            assertEquals(0, req.refCount(), "record must close on shutdown");
            assertTrue(admitted.isCancelled());
            assertTrue(reply.isCancelled());
        }
    }

    @Test
    void backpressuredRequestClosesRecordOnceWhenAdmittedAndReplyFails() throws Exception {
        CompletableFuture<Void> admitted = new CompletableFuture<>();
        CompletableFuture<List<Message>> reply = new CompletableFuture<>();
        StubDealerSocket dealer =
                new StubDealerSocket() {
                    @Override
                    public RequestSubmission submitRequestDirect(Message record, Duration timeout) {
                        return new StubRequestSubmission(
                                SubmitResult.BACKPRESSURED, admitted, reply);
                    }
                };
        try (ZLinkClientServerClientRuntime client =
                new ZLinkClientServerClientRuntime(
                        "bp-admit-then-fail", dealer, null, null, System::nanoTime)) {
            Message req = Message.from("req".getBytes(StandardCharsets.UTF_8));
            ZLinkRequestStage<String> stage =
                    client.requestRecord(
                            req,
                            Duration.ofSeconds(5),
                            parts -> "ok",
                            null,
                            ZLinkRequestMetrics.NO_START);
            admitted.complete(null);
            assertEquals(0, req.refCount(), "record must close once on admission");
            reply.completeExceptionally(
                    new systems.zlink.contracts.errors.ZlinkRequestException(
                            systems.zlink.contracts.sockets.RequestResult.NOT_FOUND));
            CompletionException failure =
                    assertThrows(
                            CompletionException.class, () -> stage.toCompletableFuture().join());
            assertEquals(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    ((ZLinkFrameworkException) failure.getCause()).kind());
            assertEquals(0, req.refCount(), "record must stay closed once after reply failure");
            client.awaitSentRequests().toCompletableFuture().get(30, TimeUnit.SECONDS);
        }
    }

    @Test
    void backpressuredRequestClosesLateReplyPartsOnceAfterCallerCancel() throws Exception {
        CompletableFuture<Void> admitted = new CompletableFuture<>();
        AtomicReference<BiConsumer<? super List<Message>, ? super Throwable>> replyHook =
                new AtomicReference<>();
        CompletableFuture<List<Message>> replyBacking = new CompletableFuture<>();
        CompletionStage<List<Message>> customReply =
                new CompletableFuture<>() {
                    @Override
                    public CompletableFuture<List<Message>> whenComplete(
                            BiConsumer<? super List<Message>, ? super Throwable> action) {
                        replyHook.set(action);
                        return replyBacking;
                    }
                };
        StubDealerSocket dealer =
                new StubDealerSocket() {
                    @Override
                    public RequestSubmission submitRequestDirect(Message record, Duration timeout) {
                        return new StubRequestSubmission(
                                SubmitResult.BACKPRESSURED, admitted, customReply);
                    }
                };
        try (ZLinkClientServerClientRuntime client =
                new ZLinkClientServerClientRuntime(
                        "bp-late-reply", dealer, null, null, System::nanoTime)) {
            Message req = Message.from("req".getBytes(StandardCharsets.UTF_8));
            ZLinkRequestStage<String> stage =
                    client.requestRecord(
                            req,
                            Duration.ofSeconds(5),
                            parts -> "late",
                            null,
                            ZLinkRequestMetrics.NO_START);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (replyHook.get() == null && System.nanoTime() < deadline) {
                Thread.sleep(1);
            }
            assertTrue(replyHook.get() != null, "reply listener must be registered");
            assertTrue(stage.toCompletableFuture().cancel(false));
            assertThrows(CancellationException.class, () -> stage.toCompletableFuture().join());
            Message latePart = Message.from("late-pong".getBytes(StandardCharsets.UTF_8));
            replyHook.get().accept(List.of(latePart), null);
            assertEquals(0, latePart.refCount(), "late losing reply parts must close once");
        }
    }

    @Test
    void backpressuredRequestClosesReplyPartsWhenPartsAndFailureArriveTogether() throws Exception {
        CompletableFuture<Void> admitted = new CompletableFuture<>();
        AtomicReference<BiConsumer<? super List<Message>, ? super Throwable>> replyHook =
                new AtomicReference<>();
        CompletableFuture<List<Message>> replyBacking = new CompletableFuture<>();
        CompletionStage<List<Message>> customReply =
                new CompletableFuture<>() {
                    @Override
                    public CompletableFuture<List<Message>> whenComplete(
                            BiConsumer<? super List<Message>, ? super Throwable> action) {
                        replyHook.set(action);
                        return replyBacking;
                    }
                };
        StubDealerSocket dealer =
                new StubDealerSocket() {
                    @Override
                    public RequestSubmission submitRequestDirect(Message record, Duration timeout) {
                        return new StubRequestSubmission(
                                SubmitResult.BACKPRESSURED, admitted, customReply);
                    }
                };
        try (ZLinkClientServerClientRuntime client =
                new ZLinkClientServerClientRuntime(
                        "bp-parts-and-failure", dealer, null, null, System::nanoTime)) {
            Message req = Message.from("req".getBytes(StandardCharsets.UTF_8));
            ZLinkRequestStage<String> stage =
                    client.requestRecord(
                            req,
                            Duration.ofSeconds(5),
                            parts -> "ok",
                            null,
                            ZLinkRequestMetrics.NO_START);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (replyHook.get() == null && System.nanoTime() < deadline) {
                Thread.sleep(1);
            }
            assertTrue(replyHook.get() != null, "reply listener must be registered");
            Message partWithError = Message.from("err-payload".getBytes(StandardCharsets.UTF_8));
            replyHook
                    .get()
                    .accept(
                            List.of(partWithError),
                            new systems.zlink.contracts.errors.ZlinkRequestException(
                                    systems.zlink.contracts.sockets.RequestResult.TIMED_OUT));
            CompletionException failure =
                    assertThrows(
                            CompletionException.class, () -> stage.toCompletableFuture().join());
            assertEquals(
                    ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                    ((ZLinkFrameworkException) failure.getCause()).kind());
            assertEquals(
                    0,
                    partWithError.refCount(),
                    "reply parts delivered alongside failure must be closed");
        }
    }

    @Test
    void backpressuredRequestMarksBeginSentBeforeRequestAdmissionCompletes() throws Exception {
        CompletableFuture<Void> admitted = new CompletableFuture<>();
        CompletableFuture<List<Message>> reply = new CompletableFuture<>();
        StubDealerSocket dealer =
                new StubDealerSocket() {
                    @Override
                    public RequestSubmission submitRequestDirect(Message record, Duration timeout) {
                        return new StubRequestSubmission(
                                SubmitResult.BACKPRESSURED, admitted, reply);
                    }
                };
        try (ZLinkClientServerClientRuntime client =
                new ZLinkClientServerClientRuntime(
                        "bp-begin-sent-order", dealer, null, null, System::nanoTime)) {
            Message req = Message.from("req".getBytes(StandardCharsets.UTF_8));
            ZLinkRequestStage<String> stage =
                    client.requestRecord(
                            req,
                            Duration.ofSeconds(5),
                            parts -> "pong",
                            null,
                            ZLinkRequestMetrics.NO_START);
            AtomicBoolean sentWasCountedOnAdmission = new AtomicBoolean();
            CompletableFuture<Void> observed =
                    stage.admitted()
                            .toCompletableFuture()
                            .whenComplete(
                                    (ignored, error) -> {
                                        if (error == null) {
                                            sentWasCountedOnAdmission.set(
                                                    !client.awaitSentRequests()
                                                            .toCompletableFuture()
                                                            .isDone());
                                        }
                                    });
            admitted.complete(null);
            observed.get(30, TimeUnit.SECONDS);
            assertTrue(
                    sentWasCountedOnAdmission.get(),
                    "beginSent must happen before requestAdmission completes");
            Message replyPart = Message.from("pong".getBytes(StandardCharsets.UTF_8));
            reply.complete(List.of(replyPart));
            assertEquals("pong", stage.toCompletableFuture().get(30, TimeUnit.SECONDS));
            client.awaitSentRequests().toCompletableFuture().get(30, TimeUnit.SECONDS);
        }
    }

    @Test
    void backpressuredShutdownFailsOnlyUnadmittedRequests() throws Exception {
        CompletableFuture<Void> admittedFirst = new CompletableFuture<>();
        CompletableFuture<List<Message>> replyFirst = new CompletableFuture<>();
        CompletableFuture<Void> admittedSecond = new CompletableFuture<>();
        CompletableFuture<List<Message>> replySecond = new CompletableFuture<>();
        AtomicInteger callIndex = new AtomicInteger();
        StubDealerSocket dealer =
                new StubDealerSocket() {
                    @Override
                    public RequestSubmission submitRequestDirect(Message record, Duration timeout) {
                        if (callIndex.getAndIncrement() == 0) {
                            return new StubRequestSubmission(
                                    SubmitResult.BACKPRESSURED, admittedFirst, replyFirst);
                        }
                        return new StubRequestSubmission(
                                SubmitResult.BACKPRESSURED, admittedSecond, replySecond);
                    }
                };
        try (ZLinkClientServerClientRuntime client =
                new ZLinkClientServerClientRuntime(
                        "bp-drain-selectivity", dealer, null, null, System::nanoTime)) {
            Message reqFirst = Message.from("req-1".getBytes(StandardCharsets.UTF_8));
            Message reqSecond = Message.from("req-2".getBytes(StandardCharsets.UTF_8));
            ZLinkRequestStage<String> stageFirst =
                    client.requestRecord(
                            reqFirst,
                            Duration.ofSeconds(30),
                            parts -> new String(parts.get(0).toByteArray(), StandardCharsets.UTF_8),
                            null,
                            ZLinkRequestMetrics.NO_START);
            ZLinkRequestStage<String> stageSecond =
                    client.requestRecord(
                            reqSecond,
                            Duration.ofSeconds(30),
                            parts -> "should-not-decode",
                            null,
                            ZLinkRequestMetrics.NO_START);

            admittedFirst.complete(null);
            stageFirst.admitted().toCompletableFuture().get(30, TimeUnit.SECONDS);
            assertEquals(1, client.drainWaiterCount(), "only unadmitted request should remain");

            client.beginClientServerDrain();

            CompletionException failure =
                    assertThrows(
                            CompletionException.class,
                            () -> stageSecond.toCompletableFuture().join());
            assertEquals(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    ((ZLinkFrameworkException) failure.getCause()).kind());
            assertEquals(0, reqSecond.refCount(), "unadmitted record must close on drain");
            assertTrue(admittedSecond.isCancelled(), "unadmitted bindingAdmitted must cancel");
            assertTrue(replySecond.isCancelled(), "unadmitted bindingReply must cancel");
            assertEquals(0, client.drainWaiterCount(), "drain waiter must be removed");

            assertTrue(
                    !stageFirst.toCompletableFuture().isDone(),
                    "already admitted request must not fail when drain begins");
            Message replyPart = Message.from("pong".getBytes(StandardCharsets.UTF_8));
            replyFirst.complete(List.of(replyPart));
            assertEquals("pong", stageFirst.toCompletableFuture().get(30, TimeUnit.SECONDS));
            assertEquals(0, replyPart.refCount(), "admitted reply parts must close once");
            client.awaitSentRequests().toCompletableFuture().get(30, TimeUnit.SECONDS);
        }
    }

    @Test
    void twoManualLoopbackAddressesToSameProcessServerOpenOneConnectionUsingFirst() {
        List<String> connects = Collections.synchronizedList(new ArrayList<>());
        List<String> disconnects = Collections.synchronizedList(new ArrayList<>());
        StubDealerSocket dealer =
                new StubDealerSocket() {
                    @Override
                    public void connect(String endpoint) {
                        connects.add(endpoint);
                    }

                    @Override
                    public void disconnect(String endpoint) {
                        disconnects.add(endpoint);
                    }
                };
        try (ZLinkClientServerClientRuntime client =
                new ZLinkClientServerClientRuntime(
                        "dup-manual", dealer, null, null, System::nanoTime)) {
            client.setLocalServer("tcp://0.0.0.0:45123", "tcp://127.0.0.1:45123");
            connects.clear();
            disconnects.clear();

            // Register localhost first, then 127.0.0.1 -> only localhost (first) must stay
            // connected.
            client.addManualEndpoint("tcp://localhost:45123");
            client.addManualEndpoint("tcp://127.0.0.1:45123");

            assertEquals(
                    Set.of("tcp://localhost:45123"),
                    client.connectedEndpointsSnapshot(),
                    "same-process manual aliases must merge to 1 connection using the first address");
            assertEquals(1, client.connectedEndpointCount());
            assertEquals(List.of("tcp://localhost:45123"), connects);
        }
    }

    @Test
    void failedRuntimeManualConnectRollsBackManualEndpoints() {
        AtomicInteger attempts = new AtomicInteger();
        StubDealerSocket dealer =
                new StubDealerSocket() {
                    @Override
                    public void connect(String endpoint) {
                        attempts.incrementAndGet();
                        if (endpoint.contains("bad-host")) {
                            throw new IllegalArgumentException("invalid endpoint: " + endpoint);
                        }
                    }
                };
        try (ZLinkClientServerClientRuntime client =
                new ZLinkClientServerClientRuntime(
                        "rollback-manual", dealer, null, null, System::nanoTime)) {
            client.addManualEndpoint("tcp://127.0.0.1:45200");
            assertEquals(Set.of("tcp://127.0.0.1:45200"), client.connectedEndpointsSnapshot());

            assertThrows(
                    IllegalArgumentException.class,
                    () -> client.addManualEndpoint("tcp://bad-host:45201"));

            // Subsequent unrelated reconcile must NOT re-attempt the failed manual endpoint.
            int attemptsBefore = attempts.get();
            client.addManualEndpoint("tcp://127.0.0.1:45202");
            assertEquals(
                    Set.of("tcp://127.0.0.1:45200", "tcp://127.0.0.1:45202"),
                    client.connectedEndpointsSnapshot());
            assertEquals(attemptsBefore + 1, attempts.get());
        }
    }

    @Test
    void lateMonitorEventsForRemovedEndpointAreIgnored() throws Exception {
        AtomicInteger topologySignals = new AtomicInteger();
        ConcurrentLinkedQueue<ZLinkBackendSocketMonitorEvent> events =
                new ConcurrentLinkedQueue<>();
        AtomicReference<List<ConnectionAttempt>> attemptsRef = new AtomicReference<>(List.of());
        PollerControlledDealer dealer = new PollerControlledDealer(events, attemptsRef);
        try (ZLinkClientServerClientRuntime client =
                new ZLinkClientServerClientRuntime(
                        "late-mon",
                        dealer,
                        topologySignals::incrementAndGet,
                        null,
                        System::nanoTime)) {
            client.addManualEndpoint("tcp://127.0.0.1:45300");
            client.removeManualEndpoint("tcp://127.0.0.1:45300");
            assertEquals(0, client.connectedEndpointCount());
            int signalsBefore = topologySignals.get();

            // Late CONNECTION_READY for already-removed endpoint must be ignored.
            events.add(
                    new ZLinkBackendSocketMonitorEvent(
                            MonitorEventType.CONNECTION_READY,
                            Optional.of(RoutingId.from("ghost-srv")),
                            "",
                            "tcp://127.0.0.1:45300",
                            0,
                            0L,
                            7L));
            dealer.triggerTurn(ZLinkBackendDealerSocket.EVENT_MONITOR_READY);
            dealer.awaitTriggeredTurns();

            assertEquals(
                    signalsBefore,
                    topologySignals.get(),
                    "late monitor event must not signal topology");
            assertTrue(
                    client.targetSnapshots().isEmpty(),
                    "removed endpoint must not appear in targets");
        }
    }

    @Test
    void localEndpointReconciliation() throws Exception {
        for (long weight : List.of(100L, 0L)) {
            ConcurrentLinkedQueue<ZLinkBackendSocketMonitorEvent> events =
                    new ConcurrentLinkedQueue<>();
            PollerControlledDealer dealer =
                    new PollerControlledDealer(events, new AtomicReference<>(List.of()));
            String automatic = "tcp://127.0.0.1:45310";
            String manual = "tcp://localhost:45310";
            try (ZLinkClientServerClientRuntime client =
                    new ZLinkClientServerClientRuntime(
                            "remove-scope", dealer, null, null, System::nanoTime)) {
                client.replaceAutomaticDescriptors(
                        List.of(
                                new ZLinkClientServerServerDescriptor(
                                        "remove-scope",
                                        RoutingId.from("auto"),
                                        1L,
                                        1L,
                                        automatic,
                                        100,
                                        ZLinkFrameworkRuntimeState.SERVING,
                                        "default",
                                        "owner",
                                        1,
                                        Instant.EPOCH)));
                client.addManualEndpoint(manual);
                events.add(
                        monitorEvent(
                                MonitorEventType.PEER_WEIGHT_CHANGED,
                                "auto",
                                automatic,
                                weight,
                                1L));
                events.add(
                        monitorEvent(
                                MonitorEventType.PEER_WEIGHT_CHANGED, "manual", manual, 0L, 2L));
                dealer.triggerTurn(ZLinkBackendDealerSocket.EVENT_MONITOR_READY);
                dealer.awaitTriggeredTurns();

                client.setLocalServer("tcp://0.0.0.0:45310", "tcp://localhost:45310");
                assertEquals(Set.of(manual), client.connectedEndpointsSnapshot());
                client.replaceAutomaticDescriptors(List.of());
                assertEquals(Set.of(manual), client.connectedEndpointsSnapshot());
            }
        }
    }

    @Test
    void manualEndpointScope() throws Exception {
        ConcurrentLinkedQueue<ZLinkBackendSocketMonitorEvent> events =
                new ConcurrentLinkedQueue<>();
        PollerControlledDealer dealer =
                new PollerControlledDealer(events, new AtomicReference<>(List.of()));
        String automatic = "tcp://127.0.0.1:45310";
        String manual = "tcp://127.0.0.1:45311";
        try (ZLinkClientServerClientRuntime client =
                new ZLinkClientServerClientRuntime(
                        "remove-scope", dealer, null, null, System::nanoTime)) {
            client.replaceAutomaticDescriptors(
                    List.of(
                            new ZLinkClientServerServerDescriptor(
                                    "remove-scope",
                                    RoutingId.from("auto"),
                                    1L,
                                    1L,
                                    automatic,
                                    100,
                                    ZLinkFrameworkRuntimeState.SERVING,
                                    "default",
                                    "owner",
                                    1,
                                    Instant.EPOCH)));
            client.addManualEndpoint(manual);
            events.add(
                    monitorEvent(MonitorEventType.PEER_WEIGHT_CHANGED, "auto", automatic, 0L, 1L));
            events.add(
                    monitorEvent(MonitorEventType.PEER_WEIGHT_CHANGED, "manual", manual, 0L, 2L));
            dealer.triggerTurn(ZLinkBackendDealerSocket.EVENT_MONITOR_READY);
            dealer.awaitTriggeredTurns();

            client.replaceAutomaticDescriptors(List.of());
            assertEquals(Set.of(automatic, manual), client.connectedEndpointsSnapshot());
            client.removeManualEndpoint(manual);

            assertEquals(Set.of(automatic), client.connectedEndpointsSnapshot());
        }
    }

    @Test
    void automaticEndpointLifecycle() throws Exception {
        ConcurrentLinkedQueue<ZLinkBackendSocketMonitorEvent> events =
                new ConcurrentLinkedQueue<>();
        PollerControlledDealer dealer =
                new PollerControlledDealer(events, new AtomicReference<>(List.of()));
        String endpoint = "tcp://127.0.0.1:45312";
        try (ZLinkClientServerClientRuntime client =
                new ZLinkClientServerClientRuntime(
                        "weight-zero", dealer, null, null, System::nanoTime)) {
            client.replaceAutomaticDescriptors(
                    List.of(
                            new ZLinkClientServerServerDescriptor(
                                    "weight-zero",
                                    RoutingId.from("zero-server"),
                                    1L,
                                    1L,
                                    endpoint,
                                    100,
                                    ZLinkFrameworkRuntimeState.SERVING,
                                    "default",
                                    "owner",
                                    1,
                                    Instant.EPOCH)));
            events.add(
                    monitorEvent(
                            MonitorEventType.PEER_WEIGHT_CHANGED, "zero-server", endpoint, 0L, 1L));
            dealer.triggerTurn(ZLinkBackendDealerSocket.EVENT_MONITOR_READY);
            dealer.awaitTriggeredTurns();

            client.replaceAutomaticDescriptors(List.of());
            assertEquals(Set.of(endpoint), client.connectedEndpointsSnapshot());

            events.add(
                    monitorEvent(MonitorEventType.DISCONNECTED, "zero-server", endpoint, 0L, 1L));
            dealer.triggerTurn(ZLinkBackendDealerSocket.EVENT_MONITOR_READY);
            dealer.awaitTriggeredTurns();
            client.replaceAutomaticDescriptors(List.of());

            assertTrue(client.connectedEndpointsSnapshot().isEmpty());
        }
    }

    @Test
    void automaticEndpointRefresh() throws Exception {
        ConcurrentLinkedQueue<ZLinkBackendSocketMonitorEvent> events =
                new ConcurrentLinkedQueue<>();
        PollerControlledDealer dealer =
                new PollerControlledDealer(events, new AtomicReference<>(List.of()));
        String endpoint = "tcp://127.0.0.1:45313";
        try (ZLinkClientServerClientRuntime client =
                new ZLinkClientServerClientRuntime(
                        "weight-return", dealer, null, null, System::nanoTime)) {
            client.replaceAutomaticDescriptors(
                    List.of(
                            new ZLinkClientServerServerDescriptor(
                                    "weight-return",
                                    RoutingId.from("return-server"),
                                    1L,
                                    1L,
                                    endpoint,
                                    100,
                                    ZLinkFrameworkRuntimeState.SERVING,
                                    "default",
                                    "owner",
                                    1,
                                    Instant.EPOCH)));
            events.add(
                    monitorEvent(
                            MonitorEventType.PEER_WEIGHT_CHANGED,
                            "return-server",
                            endpoint,
                            0L,
                            1L));
            dealer.triggerTurn(ZLinkBackendDealerSocket.EVENT_MONITOR_READY);
            dealer.awaitTriggeredTurns();
            client.replaceAutomaticDescriptors(List.of());
            assertEquals(Set.of(endpoint), client.connectedEndpointsSnapshot());

            events.add(
                    monitorEvent(
                            MonitorEventType.PEER_WEIGHT_CHANGED,
                            "return-server",
                            endpoint,
                            100L,
                            1L));
            dealer.triggerTurn(ZLinkBackendDealerSocket.EVENT_MONITOR_READY);
            dealer.awaitTriggeredTurns();
            client.replaceAutomaticDescriptors(List.of());

            assertTrue(client.connectedEndpointsSnapshot().isEmpty());
        }
    }

    @Test
    void automaticEndpointInitialObservation() {
        ConcurrentLinkedQueue<ZLinkBackendSocketMonitorEvent> events =
                new ConcurrentLinkedQueue<>();
        PollerControlledDealer dealer =
                new PollerControlledDealer(events, new AtomicReference<>(List.of()));
        String endpoint = "tcp://127.0.0.1:45314";
        try (ZLinkClientServerClientRuntime client =
                new ZLinkClientServerClientRuntime(
                        "weight-unreported", dealer, null, null, System::nanoTime)) {
            client.replaceAutomaticDescriptors(
                    List.of(
                            new ZLinkClientServerServerDescriptor(
                                    "weight-unreported",
                                    RoutingId.from("unknown-weight"),
                                    1L,
                                    1L,
                                    endpoint,
                                    0,
                                    ZLinkFrameworkRuntimeState.SERVING,
                                    "default",
                                    "owner",
                                    1,
                                    Instant.EPOCH)));

            client.replaceAutomaticDescriptors(List.of());

            assertTrue(client.connectedEndpointsSnapshot().isEmpty());
        }
    }

    @Test
    void disconnectedManualTargetRetainsLastRidAndResetWeightWhileAutoPrefersDescriptorRid()
            throws Exception {
        ConcurrentLinkedQueue<ZLinkBackendSocketMonitorEvent> events =
                new ConcurrentLinkedQueue<>();
        ConnectionFailure noFailure =
                new ConnectionFailure(
                        ConnectionFailureKind.NONE, ConnectionFailureStage.NONE, 0, 0L);
        AtomicReference<List<ConnectionAttempt>> attemptsRef =
                new AtomicReference<>(
                        List.of(
                                new ConnectionAttempt(
                                        "tcp://127.0.0.1:45400",
                                        1L,
                                        0L,
                                        0L,
                                        ConnectionAttemptState.CONNECTED,
                                        noFailure),
                                new ConnectionAttempt(
                                        "tcp://127.0.0.1:45401",
                                        1L,
                                        0L,
                                        0L,
                                        ConnectionAttemptState.CONNECTED,
                                        noFailure)));
        PollerControlledDealer dealer = new PollerControlledDealer(events, attemptsRef);
        try (ZLinkClientServerClientRuntime client =
                new ZLinkClientServerClientRuntime(
                        "disc-rid", dealer, null, null, System::nanoTime)) {
            client.addManualEndpoint("tcp://127.0.0.1:45400");
            client.replaceAutomaticDescriptors(
                    List.of(
                            new ZLinkClientServerServerDescriptor(
                                    "disc-rid",
                                    RoutingId.from("auto-desc-rid"),
                                    1,
                                    1,
                                    "tcp://127.0.0.1:45401",
                                    100,
                                    ZLinkFrameworkRuntimeState.SERVING,
                                    "default",
                                    "owner",
                                    1,
                                    Instant.EPOCH)));

            // Both connect with custom weights and known RIDs.
            events.add(
                    new ZLinkBackendSocketMonitorEvent(
                            MonitorEventType.CONNECTION_READY,
                            Optional.of(RoutingId.from("manual-rid")),
                            "",
                            "tcp://127.0.0.1:45400",
                            0,
                            0L,
                            10L));
            events.add(
                    new ZLinkBackendSocketMonitorEvent(
                            MonitorEventType.PEER_WEIGHT_CHANGED,
                            Optional.of(RoutingId.from("manual-rid")),
                            "",
                            "tcp://127.0.0.1:45400",
                            0,
                            350L,
                            10L));
            events.add(
                    new ZLinkBackendSocketMonitorEvent(
                            MonitorEventType.CONNECTION_READY,
                            Optional.of(RoutingId.from("old-monitor-auto-rid")),
                            "",
                            "tcp://127.0.0.1:45401",
                            0,
                            0L,
                            20L));
            dealer.triggerTurn(ZLinkBackendDealerSocket.EVENT_MONITOR_READY);
            dealer.awaitTriggeredTurns();

            // Now both disconnect and enter CONNECTING (reconnecting).
            attemptsRef.set(
                    List.of(
                            new ConnectionAttempt(
                                    "tcp://127.0.0.1:45400",
                                    2L,
                                    0L,
                                    0L,
                                    ConnectionAttemptState.CONNECTING,
                                    noFailure),
                            new ConnectionAttempt(
                                    "tcp://127.0.0.1:45401",
                                    2L,
                                    0L,
                                    0L,
                                    ConnectionAttemptState.CONNECTING,
                                    noFailure)));
            events.add(
                    new ZLinkBackendSocketMonitorEvent(
                            MonitorEventType.DISCONNECTED,
                            Optional.of(RoutingId.from("manual-rid")),
                            "",
                            "tcp://127.0.0.1:45400",
                            0,
                            0L,
                            10L));
            events.add(
                    new ZLinkBackendSocketMonitorEvent(
                            MonitorEventType.DISCONNECTED,
                            Optional.of(RoutingId.from("old-monitor-auto-rid")),
                            "",
                            "tcp://127.0.0.1:45401",
                            0,
                            0L,
                            20L));
            dealer.triggerTurn(
                    ZLinkBackendDealerSocket.EVENT_MONITOR_READY
                            | ZLinkBackendDealerSocket.EVENT_CONNECTION_CHANGED);
            dealer.awaitTriggeredTurns();

            List<ZLinkChannelSocketRegistry.ClientServerTargetSnapshot> snapshots =
                    client.targetSnapshots();
            assertEquals(
                    2,
                    snapshots.size(),
                    "disconnected manual target must remain in target list with last RID");
            var manualSnap = snapshots.get(0);
            assertEquals(RoutingId.from("manual-rid"), manualSnap.nodeRid());
            assertEquals(100, manualSnap.weight(), "disconnected manual weight must reset to 100");
            assertTrue(manualSnap.connecting());
            assertTrue(!manualSnap.ready());

            var autoSnap = snapshots.get(1);
            assertEquals(
                    RoutingId.from("auto-desc-rid"),
                    autoSnap.nodeRid(),
                    "disconnected automatic target must prefer descriptor RID over stale monitor RID");
        }
    }

    @Test
    void nonConnectingTargetStateMapsToNotConnectedInsteadOfConnecting() throws Exception {
        ZLinkChannelSocketRegistry sockets = new ZLinkChannelSocketRegistry();
        ChannelRegistration channel = new ChannelRegistration("nc-chan", ChannelKind.CLIENT_SERVER);
        channel.enableClient();
        sockets.registerChannel(channel);

        ConcurrentLinkedQueue<ZLinkBackendSocketMonitorEvent> events =
                new ConcurrentLinkedQueue<>();
        AtomicReference<List<ConnectionAttempt>> attemptsRef =
                new AtomicReference<>(
                        List.of(
                                new ConnectionAttempt(
                                        "tcp://127.0.0.1:45500",
                                        1L,
                                        0L,
                                        0L,
                                        ConnectionAttemptState.ATTEMPT_FAILED,
                                        new ConnectionFailure(
                                                ConnectionFailureKind.REFUSED,
                                                ConnectionFailureStage.TRANSPORT,
                                                111,
                                                0L))));
        PollerControlledDealer dealer = new PollerControlledDealer(events, attemptsRef);
        ZLinkClientServerClientRuntime client =
                new ZLinkClientServerClientRuntime(
                        "nc-chan", dealer, sockets::signalTopologyChanged, null, System::nanoTime);
        sockets.registerClientServerClient("nc-chan", client);
        try {
            sockets.replaceClientServerAutomaticDescriptors(
                    "nc-chan",
                    List.of(
                            new ZLinkClientServerServerDescriptor(
                                    "nc-chan",
                                    RoutingId.from("nc-target"),
                                    1,
                                    1,
                                    "tcp://127.0.0.1:45500",
                                    100,
                                    ZLinkFrameworkRuntimeState.SERVING,
                                    "default",
                                    "owner",
                                    1,
                                    Instant.EPOCH)));
            ZLinkClientServerRuntimeView view =
                    new ZLinkClientServerRuntimeView(
                            sockets, () -> ZLinkFrameworkRuntimeState.SERVING);
            var target = view.snapshot("nc-chan").targets().getFirst();
            assertEquals(
                    ZLinkPeerState.NOT_CONNECTED,
                    target.state(),
                    "ATTEMPT_FAILED target must project as NOT_CONNECTED, not CONNECTING");
        } finally {
            sockets.closeAll();
        }
    }

    @Test
    void
            pollerSurvivesMonitorAndCallbackExceptionsWithoutClosingDealerAndBacksOffRepeatedWaitErrors()
                    throws Exception {
        ConcurrentLinkedQueue<ZLinkBackendSocketMonitorEvent> events =
                new ConcurrentLinkedQueue<>();
        AtomicReference<List<ConnectionAttempt>> attemptsRef = new AtomicReference<>(List.of());
        AtomicBoolean dealerClosed = new AtomicBoolean(false);
        AtomicBoolean throwInMonitorOnce = new AtomicBoolean(true);
        AtomicBoolean throwInWaitContinuously = new AtomicBoolean(false);
        AtomicInteger waitErrorCalls = new AtomicInteger(0);
        CountDownLatch waitErrorsReached = new CountDownLatch(3);
        java.util.concurrent.atomic.AtomicLong firstWaitErrorNanos =
                new java.util.concurrent.atomic.AtomicLong();
        java.util.concurrent.atomic.AtomicLong thirdWaitErrorNanos =
                new java.util.concurrent.atomic.AtomicLong();
        AtomicBoolean throwInTopology = new AtomicBoolean(false);
        AtomicBoolean throwInReporter = new AtomicBoolean(true);
        AtomicInteger topologyCalls = new AtomicInteger(0);

        PollerControlledDealer dealer =
                new PollerControlledDealer(events, attemptsRef) {
                    @Override
                    public int waitForClientServerEvents(Duration timeout) {
                        if (throwInWaitContinuously.get()) {
                            int call = waitErrorCalls.incrementAndGet();
                            if (call == 1) {
                                firstWaitErrorNanos.set(System.nanoTime());
                            } else if (call == 3) {
                                thirdWaitErrorNanos.set(System.nanoTime());
                            }
                            waitErrorsReached.countDown();
                            throw new IllegalStateException("simulated wait failure");
                        }
                        return super.waitForClientServerEvents(timeout);
                    }

                    @Override
                    public ZLinkBackendSocketMonitorEvent recvMonitorDontWait() {
                        if (throwInMonitorOnce.compareAndSet(true, false)) {
                            throw new IllegalStateException("simulated monitor failure");
                        }
                        return super.recvMonitorDontWait();
                    }

                    @Override
                    public void close() {
                        dealerClosed.set(true);
                    }
                };

        try (ZLinkClientServerClientRuntime client =
                new ZLinkClientServerClientRuntime(
                        "poller-resilience",
                        dealer,
                        () -> {
                            topologyCalls.incrementAndGet();
                            if (throwInTopology.compareAndSet(true, false)) {
                                throw new IllegalStateException(
                                        "simulated topology callback failure");
                            }
                        },
                        (ch, err) -> {
                            if (throwInReporter.compareAndSet(true, false)) {
                                throw new IllegalStateException("simulated reporter failure");
                            }
                        },
                        System::nanoTime)) {
            client.addManualEndpoint("tcp://127.0.0.1:45600");
            throwInTopology.set(true);

            // 1) Monitor exception + reporter exception must NOT kill poller or close DEALER.
            dealer.triggerTurn(ZLinkBackendDealerSocket.EVENT_MONITOR_READY);
            // Wait briefly for the exception turn to run, then send a real CONNECTION_READY whose
            // onTopologyChanged callback ALSO throws.
            long waitDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
            while (throwInMonitorOnce.get() && System.nanoTime() < waitDeadline) {
                Thread.sleep(5);
            }
            assertFalse(throwInMonitorOnce.get(), "monitor throw was not reached");
            Thread.sleep(30);
            assertFalse(
                    dealerClosed.get(),
                    "DEALER must not be closed after monitor/reporter exception");

            events.add(
                    new ZLinkBackendSocketMonitorEvent(
                            MonitorEventType.CONNECTION_READY,
                            Optional.of(RoutingId.from("resilient-srv")),
                            "",
                            "tcp://127.0.0.1:45600",
                            0,
                            0L,
                            55L));
            dealer.triggerTurn(ZLinkBackendDealerSocket.EVENT_MONITOR_READY);
            dealer.awaitTriggeredTurns();
            assertFalse(
                    dealerClosed.get(),
                    "DEALER must not be closed after onTopologyChanged exception");

            // 2) Subsequent monitor update is still processed by the same live poller thread.
            events.add(
                    new ZLinkBackendSocketMonitorEvent(
                            MonitorEventType.PEER_WEIGHT_CHANGED,
                            Optional.of(RoutingId.from("resilient-srv")),
                            "",
                            "tcp://127.0.0.1:45600",
                            0,
                            250L,
                            55L));
            dealer.triggerTurn(ZLinkBackendDealerSocket.EVENT_MONITOR_READY);
            dealer.awaitTriggeredTurns();
            assertEquals(1, client.targetSnapshots().size());
            assertEquals(250, client.targetSnapshots().getFirst().weight());
            assertFalse(dealerClosed.get());

            // 3) Continuous waitForClientServerEvents failures must back off (no CPU spin).
            throwInWaitContinuously.set(true);
            dealer.triggerTurn(0);
            assertTrue(
                    waitErrorsReached.await(5, TimeUnit.SECONDS),
                    "expected repeated wait errors to reach 3 calls");
            throwInWaitContinuously.set(false);
            long backoffNanos = thirdWaitErrorNanos.get() - firstWaitErrorNanos.get();
            assertTrue(
                    backoffNanos >= TimeUnit.MILLISECONDS.toNanos(20),
                    "expected backoff across 3 wait errors, elapsed ns=" + backoffNanos);
            assertFalse(dealerClosed.get());
        }
        assertTrue(dealerClosed.get(), "DEALER must be closed once runtime closes");
    }

    @Test
    void unsolicitedDataFloodIsCappedPerTurnSoMonitorEventsAreNotStarvedAndAllMessagesAreReported()
            throws Exception {
        ConcurrentLinkedQueue<ZLinkBackendSocketMonitorEvent> events =
                new ConcurrentLinkedQueue<>();
        AtomicReference<List<ConnectionAttempt>> attemptsRef = new AtomicReference<>(List.of());
        int totalUnsolicited = 150;
        AtomicInteger remainingUnsolicited = new AtomicInteger(totalUnsolicited);
        AtomicInteger drainedUnsolicited = new AtomicInteger(0);
        AtomicInteger unsolicitedWhenMonitorDrained = new AtomicInteger(-1);
        AtomicInteger protocolErrorsReported = new AtomicInteger(0);
        CountDownLatch allReported = new CountDownLatch(totalUnsolicited);

        PollerControlledDealer dealer =
                new PollerControlledDealer(events, attemptsRef) {
                    @Override
                    public int waitForClientServerEvents(Duration timeout) {
                        if (timeout.isZero()) {
                            return events.isEmpty()
                                    ? 0
                                    : ZLinkBackendDealerSocket.EVENT_MONITOR_READY;
                        }
                        return super.waitForClientServerEvents(timeout);
                    }

                    @Override
                    public ZLinkBackendSocketMonitorEvent recvMonitorDontWait() {
                        ZLinkBackendSocketMonitorEvent ev = super.recvMonitorDontWait();
                        if (ev != null) {
                            unsolicitedWhenMonitorDrained.compareAndSet(
                                    -1, drainedUnsolicited.get());
                        }
                        return ev;
                    }

                    @Override
                    public boolean recvDontWait(Received target) {
                        if (remainingUnsolicited.getAndDecrement() <= 0) {
                            remainingUnsolicited.set(0);
                            return false;
                        }
                        int count = drainedUnsolicited.incrementAndGet();
                        if (count == 10) {
                            // Enqueue a monitor event mid-flood to verify it is NOT starved until
                            // all 150 unsolicited messages are drained.
                            attemptsRef.set(
                                    List.of(
                                            new ConnectionAttempt(
                                                    "tcp://127.0.0.1:45700",
                                                    1L,
                                                    0L,
                                                    0L,
                                                    ConnectionAttemptState.CONNECTED,
                                                    new ConnectionFailure(
                                                            ConnectionFailureKind.NONE,
                                                            ConnectionFailureStage.NONE,
                                                            0,
                                                            0L))));
                            events.add(
                                    new ZLinkBackendSocketMonitorEvent(
                                            MonitorEventType.CONNECTION_READY,
                                            Optional.of(RoutingId.from("mid-flood-srv")),
                                            "",
                                            "tcp://127.0.0.1:45700",
                                            0,
                                            0L,
                                            88L));
                        }
                        return true;
                    }
                };

        try (ZLinkClientServerClientRuntime client =
                new ZLinkClientServerClientRuntime(
                        "flood-cap",
                        dealer,
                        null,
                        (ch, err) -> {
                            if (err instanceof ZLinkFrameworkException fex
                                    && fex.kind() == ZLinkFrameworkErrorKind.PROTOCOL_ERROR) {
                                protocolErrorsReported.incrementAndGet();
                                allReported.countDown();
                            }
                        },
                        System::nanoTime)) {
            client.addManualEndpoint("tcp://127.0.0.1:45700");
            dealer.triggerTurn(ZLinkBackendDealerSocket.EVENT_READABLE);

            assertTrue(
                    allReported.await(5, TimeUnit.SECONDS),
                    "all unsolicited messages must still be reported; got "
                            + protocolErrorsReported.get());
            assertEquals(totalUnsolicited, protocolErrorsReported.get());
            int atMonitor = unsolicitedWhenMonitorDrained.get();
            assertTrue(
                    atMonitor >= 10 && atMonitor < totalUnsolicited,
                    "monitor event must be drained between capped unsolicited turns, not after all "
                            + totalUnsolicited
                            + " (observed at "
                            + atMonitor
                            + ")");
            assertEquals(1, client.targetSnapshots().size());
            assertTrue(client.targetSnapshots().getFirst().ready());
        }
    }

    @Test
    void serverReceiveLoopDrainsMonitorAtBatchBoundariesNotPerMessageAndBacksOffRepeatedErrors()
            throws Exception {
        ZLinkApplicationJobQueue jobs =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(16),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null));
        AtomicInteger monitorDrainCalls = new AtomicInteger(0);
        AtomicInteger dispatchedCount = new AtomicInteger(0);
        CountDownLatch batchDispatched = new CountDownLatch(5);
        AtomicBoolean throwWaitContinuously = new AtomicBoolean(false);
        AtomicInteger waitErrorCalls = new AtomicInteger(0);
        CountDownLatch waitErrorsReached = new CountDownLatch(3);
        java.util.concurrent.atomic.AtomicLong firstWaitErrorNanos =
                new java.util.concurrent.atomic.AtomicLong();
        java.util.concurrent.atomic.AtomicLong thirdWaitErrorNanos =
                new java.util.concurrent.atomic.AtomicLong();
        AtomicBoolean throwInReportOnce = new AtomicBoolean(true);
        AtomicBoolean waitAfterBatchReleased = new AtomicBoolean(false);
        AtomicInteger waitCalls = new AtomicInteger();
        AtomicInteger waitCallsAtLastDispatch = new AtomicInteger();
        AtomicInteger drainCallsAtLastDispatch = new AtomicInteger();
        ConcurrentLinkedQueue<ZLinkBackendReceived> inbound = new ConcurrentLinkedQueue<>();
        for (int i = 0; i < 5; i++) {
            inbound.add(
                    new ZLinkBackendReceived(
                            ZLinkBackendRequestResult.OK,
                            Optional.of(RoutingId.from("peer-" + i)),
                            Optional.empty(),
                            Optional.of((long) (i + 1)),
                            List.of(Message.from("msg-" + i))));
        }

        ZLinkBackendRouterSocket router =
                new StubRouterSocket() {
                    @Override
                    public boolean waitForReadable(Duration timeout) {
                        if (throwWaitContinuously.get()) {
                            int call = waitErrorCalls.incrementAndGet();
                            if (call == 1) {
                                firstWaitErrorNanos.set(System.nanoTime());
                            } else if (call == 3) {
                                thirdWaitErrorNanos.set(System.nanoTime());
                            }
                            waitErrorsReached.countDown();
                            throw new IllegalStateException("router wait failed");
                        }
                        if (!inbound.isEmpty()) {
                            waitCalls.incrementAndGet();
                            return true;
                        }
                        if (!waitAfterBatchReleased.get()) {
                            try {
                                Thread.sleep(10);
                            } catch (InterruptedException interrupted) {
                                Thread.currentThread().interrupt();
                            }
                        }
                        return false;
                    }

                    @Override
                    public ZLinkBackendSocketMonitorEvent recvMonitorDontWait() {
                        monitorDrainCalls.incrementAndGet();
                        return null;
                    }

                    @Override
                    public boolean recv(Received target, ZLinkBackendRecvMode mode) {
                        ZLinkBackendReceived next = inbound.poll();
                        if (next == null) {
                            return false;
                        }
                        return ZLinkTestReceived.populate(target, next);
                    }
                };

        ZLinkChannelReceiveLoops loops = new ZLinkChannelReceiveLoops(jobs);
        try {
            loops.startRequest(
                    router,
                    event -> {},
                    (received, permit) -> {
                        dispatchedCount.incrementAndGet();
                        waitCallsAtLastDispatch.set(waitCalls.get());
                        drainCallsAtLastDispatch.set(monitorDrainCalls.get());
                        batchDispatched.countDown();
                        return false;
                    },
                    error -> {
                        if (throwInReportOnce.compareAndSet(true, false)) {
                            throw new IllegalStateException("reportFailure callback threw");
                        }
                    });
            assertTrue(batchDispatched.await(5, TimeUnit.SECONDS), "batch was not dispatched");
            assertEquals(5, dispatchedCount.get());
            // Each batch has one wait. The loop drains monitor events once after each wait
            // (when monitorReady() is true), not per message or at batch boundaries.
            assertEquals(
                    waitCallsAtLastDispatch.get(),
                    drainCallsAtLastDispatch.get(),
                    "monitor must be drained once per ready wait, not per message");

            // Now trigger repeated waitForReadable failures + throwing reportFailure callback.
            waitAfterBatchReleased.set(true);
            throwWaitContinuously.set(true);
            assertTrue(
                    waitErrorsReached.await(5, TimeUnit.SECONDS),
                    "expected repeated wait errors to reach 3 calls");
            throwWaitContinuously.set(false);
            assertFalse(throwInReportOnce.get(), "throwing reportFailure was not exercised");
            long backoffNanos = thirdWaitErrorNanos.get() - firstWaitErrorNanos.get();
            assertTrue(
                    backoffNanos >= TimeUnit.MILLISECONDS.toNanos(20),
                    "receive loop must survive throwing reportFailure and back off repeated errors "
                            + "(elapsed ns="
                            + backoffNanos
                            + ")");
        } finally {
            loops.close();
            loops.awaitTermination();
            jobs.close();
        }
    }

    @Test
    void clientServerFailureMappingMapsEMsgSizeToRejectedAndPreservesInvalidArgument() {
        var oversized =
                new systems.zlink.contracts.errors.ZlinkSubmitException(
                        SubmitResult.INVALID_ARGUMENT,
                        systems.zlink.internal.NativeErrorCodes.EMSGSIZE);
        var mappedOversized =
                org.junit.jupiter.api.Assertions.assertInstanceOf(
                        ZLinkFrameworkException.class,
                        ZLinkClientServerClientRuntime.mapClientServerFailure(oversized));
        assertEquals(ZLinkFrameworkErrorKind.REJECTED, mappedOversized.kind());

        var invalidArg =
                new systems.zlink.contracts.errors.ZlinkSubmitException(
                        SubmitResult.INVALID_ARGUMENT, 0);
        var mappedInvalidArg =
                org.junit.jupiter.api.Assertions.assertInstanceOf(
                        ZLinkFrameworkException.class,
                        ZLinkClientServerClientRuntime.mapClientServerFailure(invalidArg));
        assertEquals(ZLinkFrameworkErrorKind.INVALID_OPERATION, mappedInvalidArg.kind());
    }

    @Test
    void numericLoopbackMonitorAndAttemptEventsMapToActiveLocalhostAndIgnoreRemovedEndpoints()
            throws Exception {
        ConcurrentLinkedQueue<ZLinkBackendSocketMonitorEvent> events =
                new ConcurrentLinkedQueue<>();
        ConnectionFailure noFailure =
                new ConnectionFailure(
                        ConnectionFailureKind.NONE, ConnectionFailureStage.NONE, 0, 0L);
        AtomicReference<List<ConnectionAttempt>> attemptsRef =
                new AtomicReference<>(
                        List.of(
                                new ConnectionAttempt(
                                        "tcp://localhost:45800",
                                        1L,
                                        0L,
                                        0L,
                                        ConnectionAttemptState.CONNECTED,
                                        noFailure)));
        PollerControlledDealer dealer = new PollerControlledDealer(events, attemptsRef);
        try (ZLinkClientServerClientRuntime client =
                new ZLinkClientServerClientRuntime(
                        "lh-fallback", dealer, null, null, System::nanoTime)) {
            client.addManualEndpoint("tcp://localhost:45800");

            // Initial ready reported with original localhost URI.
            events.add(
                    new ZLinkBackendSocketMonitorEvent(
                            MonitorEventType.CONNECTION_READY,
                            Optional.of(RoutingId.from("srv-v1")),
                            "",
                            "tcp://localhost:45800",
                            0,
                            0L,
                            1L));
            dealer.triggerTurn(ZLinkBackendDealerSocket.EVENT_MONITOR_READY);
            dealer.awaitTriggeredTurns();
            assertEquals(1, client.targetSnapshots().size());
            assertTrue(client.targetSnapshots().getFirst().ready());
            assertEquals(RoutingId.from("srv-v1"), client.targetSnapshots().getFirst().nodeRid());

            // Core 1.32.0 disconnect + reconnect reported with resolved numeric IPv4 loopback.
            attemptsRef.set(
                    List.of(
                            new ConnectionAttempt(
                                    "tcp://127.0.0.1:45800",
                                    2L,
                                    0L,
                                    0L,
                                    ConnectionAttemptState.CONNECTING,
                                    noFailure)));
            events.add(
                    new ZLinkBackendSocketMonitorEvent(
                            MonitorEventType.DISCONNECTED,
                            Optional.of(RoutingId.from("srv-v1")),
                            "",
                            "tcp://127.0.0.1:45800",
                            0,
                            0L,
                            1L));
            dealer.triggerTurn(ZLinkBackendDealerSocket.EVENT_MONITOR_READY);
            dealer.awaitTriggeredTurns();
            assertEquals(1, client.targetSnapshots().size());
            assertFalse(client.targetSnapshots().getFirst().ready());
            assertTrue(client.targetSnapshots().getFirst().connecting());

            // Reconnect on numeric IPv6 loopback + weight change on numeric IPv4 loopback.
            attemptsRef.set(
                    List.of(
                            new ConnectionAttempt(
                                    "tcp://[::1]:45800",
                                    2L,
                                    0L,
                                    0L,
                                    ConnectionAttemptState.CONNECTED,
                                    noFailure)));
            events.add(
                    new ZLinkBackendSocketMonitorEvent(
                            MonitorEventType.CONNECTION_READY,
                            Optional.of(RoutingId.from("srv-v2")),
                            "",
                            "tcp://[::1]:45800",
                            0,
                            0L,
                            2L));
            events.add(
                    new ZLinkBackendSocketMonitorEvent(
                            MonitorEventType.PEER_WEIGHT_CHANGED,
                            Optional.of(RoutingId.from("srv-v2")),
                            "",
                            "tcp://127.0.0.1:45800",
                            0,
                            50L,
                            2L));
            // Mismatched port, scheme, and non-loopback must be ignored.
            events.add(
                    new ZLinkBackendSocketMonitorEvent(
                            MonitorEventType.PEER_WEIGHT_CHANGED,
                            Optional.of(RoutingId.from("wrong-port")),
                            "",
                            "tcp://127.0.0.1:45801",
                            0,
                            999L,
                            2L));
            events.add(
                    new ZLinkBackendSocketMonitorEvent(
                            MonitorEventType.PEER_WEIGHT_CHANGED,
                            Optional.of(RoutingId.from("wrong-scheme")),
                            "",
                            "tls://127.0.0.1:45800",
                            0,
                            888L,
                            2L));
            events.add(
                    new ZLinkBackendSocketMonitorEvent(
                            MonitorEventType.PEER_WEIGHT_CHANGED,
                            Optional.of(RoutingId.from("non-loopback")),
                            "",
                            "tcp://10.0.0.1:45800",
                            0,
                            777L,
                            2L));
            dealer.triggerTurn(ZLinkBackendDealerSocket.EVENT_MONITOR_READY);
            dealer.awaitTriggeredTurns();

            var reconnected = client.targetSnapshots().getFirst();
            assertTrue(reconnected.ready());
            assertEquals(RoutingId.from("srv-v2"), reconnected.nodeRid());
            assertEquals(50, reconnected.weight());

            // Removing localhost endpoint ensures late numeric loopback events are ignored.
            client.removeManualEndpoint("tcp://localhost:45800");
            events.add(
                    new ZLinkBackendSocketMonitorEvent(
                            MonitorEventType.CONNECTION_READY,
                            Optional.of(RoutingId.from("ghost")),
                            "",
                            "tcp://127.0.0.1:45800",
                            0,
                            0L,
                            3L));
            dealer.triggerTurn(ZLinkBackendDealerSocket.EVENT_MONITOR_READY);
            dealer.awaitTriggeredTurns();
            assertTrue(client.targetSnapshots().isEmpty());
        }
    }

    @Test
    void reconnectInitialWeightBeforeOldDisconnectIsPreserved() throws Exception {
        ConcurrentLinkedQueue<ZLinkBackendSocketMonitorEvent> events =
                new ConcurrentLinkedQueue<>();
        ConnectionFailure noFailure =
                new ConnectionFailure(
                        ConnectionFailureKind.NONE, ConnectionFailureStage.NONE, 0, 0L);
        AtomicReference<List<ConnectionAttempt>> attemptsRef =
                new AtomicReference<>(
                        List.of(
                                new ConnectionAttempt(
                                        "tcp://127.0.0.1:45801",
                                        1L,
                                        0L,
                                        0L,
                                        ConnectionAttemptState.CONNECTED,
                                        noFailure)));
        PollerControlledDealer dealer = new PollerControlledDealer(events, attemptsRef);
        try (ZLinkClientServerClientRuntime client =
                new ZLinkClientServerClientRuntime("wt-a", dealer, null, null, System::nanoTime)) {
            client.addManualEndpoint("tcp://127.0.0.1:45801");

            events.add(
                    monitorEvent(
                            MonitorEventType.CONNECTION_READY,
                            "srv-v1",
                            "tcp://127.0.0.1:45801",
                            0L,
                            1L));
            dealer.triggerTurn(ZLinkBackendDealerSocket.EVENT_MONITOR_READY);
            dealer.awaitTriggeredTurns();

            events.add(
                    monitorEvent(
                            MonitorEventType.PEER_WEIGHT_CHANGED,
                            "srv-v2",
                            "tcp://127.0.0.1:45801",
                            50L,
                            2L));
            events.add(
                    monitorEvent(
                            MonitorEventType.DISCONNECTED,
                            "srv-v1",
                            "tcp://127.0.0.1:45801",
                            0L,
                            1L));
            events.add(
                    monitorEvent(
                            MonitorEventType.CONNECTION_READY,
                            "srv-v2",
                            "tcp://127.0.0.1:45801",
                            0L,
                            2L));
            dealer.triggerTurn(ZLinkBackendDealerSocket.EVENT_MONITOR_READY);
            dealer.awaitTriggeredTurns();

            var snap = client.targetSnapshots().getFirst();
            assertEquals(50, snap.weight());
            assertEquals(RoutingId.from("srv-v2"), snap.nodeRid());
            assertTrue(snap.ready());
        }
    }

    @Test
    void reconnectInitialWeightAfterOldDisconnectIsPreserved() throws Exception {
        ConcurrentLinkedQueue<ZLinkBackendSocketMonitorEvent> events =
                new ConcurrentLinkedQueue<>();
        ConnectionFailure noFailure =
                new ConnectionFailure(
                        ConnectionFailureKind.NONE, ConnectionFailureStage.NONE, 0, 0L);
        AtomicReference<List<ConnectionAttempt>> attemptsRef =
                new AtomicReference<>(
                        List.of(
                                new ConnectionAttempt(
                                        "tcp://127.0.0.1:45802",
                                        1L,
                                        0L,
                                        0L,
                                        ConnectionAttemptState.CONNECTED,
                                        noFailure)));
        PollerControlledDealer dealer = new PollerControlledDealer(events, attemptsRef);
        try (ZLinkClientServerClientRuntime client =
                new ZLinkClientServerClientRuntime("wt-b", dealer, null, null, System::nanoTime)) {
            client.addManualEndpoint("tcp://127.0.0.1:45802");

            events.add(
                    monitorEvent(
                            MonitorEventType.CONNECTION_READY,
                            "srv-v1",
                            "tcp://127.0.0.1:45802",
                            0L,
                            1L));
            dealer.triggerTurn(ZLinkBackendDealerSocket.EVENT_MONITOR_READY);
            dealer.awaitTriggeredTurns();

            events.add(
                    monitorEvent(
                            MonitorEventType.DISCONNECTED,
                            "srv-v1",
                            "tcp://127.0.0.1:45802",
                            0L,
                            1L));
            events.add(
                    monitorEvent(
                            MonitorEventType.PEER_WEIGHT_CHANGED,
                            "srv-v2",
                            "tcp://127.0.0.1:45802",
                            50L,
                            2L));
            events.add(
                    monitorEvent(
                            MonitorEventType.CONNECTION_READY,
                            "srv-v2",
                            "tcp://127.0.0.1:45802",
                            0L,
                            2L));
            dealer.triggerTurn(ZLinkBackendDealerSocket.EVENT_MONITOR_READY);
            dealer.awaitTriggeredTurns();

            var snap = client.targetSnapshots().getFirst();
            assertEquals(50, snap.weight());
            assertEquals(RoutingId.from("srv-v2"), snap.nodeRid());
            assertTrue(snap.ready());
        }
    }

    @Test
    void staleEventsFromOldConnectionDoNotOverwriteNewerConnection() throws Exception {
        ConcurrentLinkedQueue<ZLinkBackendSocketMonitorEvent> events =
                new ConcurrentLinkedQueue<>();
        ConnectionFailure noFailure =
                new ConnectionFailure(
                        ConnectionFailureKind.NONE, ConnectionFailureStage.NONE, 0, 0L);
        AtomicReference<List<ConnectionAttempt>> attemptsRef =
                new AtomicReference<>(
                        List.of(
                                new ConnectionAttempt(
                                        "tcp://127.0.0.1:45803",
                                        1L,
                                        0L,
                                        0L,
                                        ConnectionAttemptState.CONNECTED,
                                        noFailure)));
        PollerControlledDealer dealer = new PollerControlledDealer(events, attemptsRef);
        try (ZLinkClientServerClientRuntime client =
                new ZLinkClientServerClientRuntime("wt-c", dealer, null, null, System::nanoTime)) {
            client.addManualEndpoint("tcp://127.0.0.1:45803");

            events.add(
                    monitorEvent(
                            MonitorEventType.CONNECTION_READY,
                            "srv-v1",
                            "tcp://127.0.0.1:45803",
                            0L,
                            1L));
            dealer.triggerTurn(ZLinkBackendDealerSocket.EVENT_MONITOR_READY);
            dealer.awaitTriggeredTurns();

            events.add(
                    monitorEvent(
                            MonitorEventType.PEER_WEIGHT_CHANGED,
                            "srv-v2",
                            "tcp://127.0.0.1:45803",
                            50L,
                            2L));
            events.add(
                    monitorEvent(
                            MonitorEventType.CONNECTION_READY,
                            "srv-v2",
                            "tcp://127.0.0.1:45803",
                            0L,
                            2L));
            events.add(
                    monitorEvent(
                            MonitorEventType.PEER_WEIGHT_CHANGED,
                            "srv-v1",
                            "tcp://127.0.0.1:45803",
                            77L,
                            1L));
            events.add(
                    monitorEvent(
                            MonitorEventType.CONNECTION_READY,
                            "srv-v1",
                            "tcp://127.0.0.1:45803",
                            0L,
                            1L));
            events.add(
                    monitorEvent(
                            MonitorEventType.DISCONNECTED,
                            "srv-v1",
                            "tcp://127.0.0.1:45803",
                            0L,
                            1L));
            dealer.triggerTurn(ZLinkBackendDealerSocket.EVENT_MONITOR_READY);
            dealer.awaitTriggeredTurns();

            var snap = client.targetSnapshots().getFirst();
            assertEquals(50, snap.weight());
            assertEquals(RoutingId.from("srv-v2"), snap.nodeRid());
            assertTrue(snap.ready());
        }
    }

    @Test
    void staleWeightEventAfterDisconnectIsIgnored() throws Exception {
        ConcurrentLinkedQueue<ZLinkBackendSocketMonitorEvent> events =
                new ConcurrentLinkedQueue<>();
        ConnectionFailure noFailure =
                new ConnectionFailure(
                        ConnectionFailureKind.NONE, ConnectionFailureStage.NONE, 0, 0L);
        AtomicReference<List<ConnectionAttempt>> attemptsRef =
                new AtomicReference<>(
                        List.of(
                                new ConnectionAttempt(
                                        "tcp://127.0.0.1:45804",
                                        1L,
                                        0L,
                                        0L,
                                        ConnectionAttemptState.CONNECTED,
                                        noFailure)));
        PollerControlledDealer dealer = new PollerControlledDealer(events, attemptsRef);
        try (ZLinkClientServerClientRuntime client =
                new ZLinkClientServerClientRuntime("wt-d", dealer, null, null, System::nanoTime)) {
            client.addManualEndpoint("tcp://127.0.0.1:45804");

            events.add(
                    monitorEvent(
                            MonitorEventType.CONNECTION_READY,
                            "srv-v1",
                            "tcp://127.0.0.1:45804",
                            0L,
                            1L));
            events.add(
                    monitorEvent(
                            MonitorEventType.DISCONNECTED,
                            "srv-v1",
                            "tcp://127.0.0.1:45804",
                            0L,
                            1L));
            events.add(
                    monitorEvent(
                            MonitorEventType.PEER_WEIGHT_CHANGED,
                            "srv-v1",
                            "tcp://127.0.0.1:45804",
                            77L,
                            1L));
            dealer.triggerTurn(ZLinkBackendDealerSocket.EVENT_MONITOR_READY);
            dealer.awaitTriggeredTurns();

            var snap = client.targetSnapshots().getFirst();
            assertEquals(100, snap.weight());
        }
    }

    private static ZLinkBackendSocketMonitorEvent monitorEvent(
            MonitorEventType type, String rid, String endpoint, long value, long connectionId) {
        return new ZLinkBackendSocketMonitorEvent(
                type, Optional.of(RoutingId.from(rid)), "", endpoint, 0, value, connectionId);
    }

    private static class StubRouterSocket implements ZLinkBackendRouterSocket {
        @Override
        public String name() {
            return "stub-router";
        }

        @Override
        public void setChannelName(String channelName) {}

        @Override
        public void setRoutingId(RoutingId routingId) {}

        @Override
        public void setConnectRoutingId(RoutingId routingId) {}

        @Override
        public void setProbe(boolean enabled) {}

        @Override
        public long maxMessageSize() {
            return 0;
        }

        @Override
        public void setMaxMessageSize(long value) {}

        @Override
        public int peerWeight() {
            return 100;
        }

        @Override
        public void setPeerWeight(int weight) {}

        @Override
        public void bind(String endpoint) {}

        @Override
        public void connect(String endpoint) {}

        @Override
        public void disconnect(String endpoint) {}

        @Override
        public boolean waitForReadable(Duration timeout) {
            return false;
        }

        @Override
        public boolean recv(Received target, ZLinkBackendRecvMode mode) {
            return false;
        }

        @Override
        public CompletionStage<Void> send(RoutingId routingId, List<Message> parts) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void reply(RoutingId routingId, long requestSeq, List<Message> parts) {}

        @Override
        public CompletionStage<ZLinkBackendReceived> request(
                RoutingId routingId,
                List<Message> parts,
                Duration timeout,
                CompletableFuture<Void> requestAdmission) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() {}
    }

    private static class PollerControlledDealer extends StubDealerSocket {
        private final ConcurrentLinkedQueue<ZLinkBackendSocketMonitorEvent> events;
        private final AtomicReference<List<ConnectionAttempt>> attempts;
        private final ConcurrentLinkedQueue<Integer> wakeMasks = new ConcurrentLinkedQueue<>();
        private final java.util.concurrent.Semaphore wakeSem =
                new java.util.concurrent.Semaphore(0);
        private final AtomicInteger triggeredTurns = new AtomicInteger();
        private final AtomicInteger finishedTurns = new AtomicInteger();
        private boolean turnRunning; // poller thread only
        private volatile boolean closed;

        PollerControlledDealer(
                ConcurrentLinkedQueue<ZLinkBackendSocketMonitorEvent> events,
                AtomicReference<List<ConnectionAttempt>> attempts) {
            this.events = events;
            this.attempts = attempts;
        }

        void triggerTurn(int mask) {
            triggeredTurns.incrementAndGet();
            wakeMasks.add(mask);
            wakeSem.release();
        }

        /** Waits until the runtime has applied every triggered turn, not only read its events. */
        void awaitTriggeredTurns() throws InterruptedException {
            int count = triggeredTurns.get();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (finishedTurns.get() < count && System.nanoTime() < deadline) {
                Thread.sleep(5);
            }
            assertTrue(finishedTurns.get() >= count, "poller turn did not complete");
        }

        @Override
        public int waitForClientServerEvents(Duration timeout) {
            // The runtime waits again only after it has finished the turn.
            if (turnRunning) {
                turnRunning = false;
                finishedTurns.incrementAndGet();
            }
            try {
                if (!wakeSem.tryAcquire(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
                    return 0;
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return 0;
            }
            if (closed) {
                return EVENT_OWNER_WAKE;
            }
            Integer mask = wakeMasks.poll();
            if (mask != null) {
                turnRunning = true;
                return mask;
            }
            return 0;
        }

        @Override
        public void signalClientServerPoller() {
            closed = true;
            wakeSem.release();
        }

        @Override
        public List<ConnectionAttempt> connectionAttemptsSnapshot() {
            return attempts.get();
        }

        @Override
        public ZLinkBackendSocketMonitorEvent recvMonitorDontWait() {
            return events.poll();
        }
    }

    private record StubRequestSubmission(
            SubmitResult result,
            CompletionStage<Void> admitted,
            CompletionStage<List<Message>> reply)
            implements RequestSubmission {}

    private static class StubDealerSocket implements ZLinkBackendDealerSocket {
        private final CountDownLatch pollerStopped = new CountDownLatch(1);

        @Override
        public String name() {
            return "stub-dealer";
        }

        @Override
        public void bind(String endpoint) {}

        @Override
        public void connect(String endpoint) {}

        @Override
        public void disconnect(String endpoint) {}

        @Override
        public void setChannelName(String channelName) {}

        @Override
        public int waitForClientServerEvents(Duration timeout) {
            try {
                if (pollerStopped.await(Math.max(1L, timeout.toMillis()), TimeUnit.MILLISECONDS)) {
                    return EVENT_OWNER_WAKE;
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
            return 0;
        }

        @Override
        public void signalClientServerPoller() {
            pollerStopped.countDown();
        }

        @Override
        public boolean waitForReadable(Duration timeout) {
            return false;
        }

        @Override
        public CompletionStage<Void> send(List<Message> parts) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public RequestSubmission submitRequestDirect(Message record, Duration timeout) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkBackendReceived recv(ZLinkBackendRecvMode mode) {
            return null;
        }

        @Override
        public CompletionStage<ZLinkBackendReceived> request(
                List<Message> parts, Duration timeout, CompletableFuture<Void> requestAdmission) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() {
            pollerStopped.countDown();
        }
    }

    private static final class StubContext implements ZLinkBackendContext {
        @Override
        public String name() {
            return "stub-context";
        }

        @Override
        public void shutdown() {}

        @Override
        public void close() {}
    }

    private static final class SingleDealerBackend implements ZLinkChannelBackendAdapter {
        private final ZLinkBackendDealerSocket dealer;

        private SingleDealerBackend(ZLinkBackendDealerSocket dealer) {
            this.dealer = dealer;
        }

        @Override
        public ZLinkBackendContext createContext() {
            return new StubContext();
        }

        @Override
        public ZLinkBackendDealerSocket createDealerSocket(ZLinkBackendContext context) {
            return dealer;
        }

        @Override
        public ZLinkBackendRouterSocket createRouterSocket(ZLinkBackendContext context) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkBackendPublisherSocket createPublisherSocket(
                ZLinkBackendContext context, Duration sendTimeout) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkBackendSubscriberSocket createSubscriberSocket(ZLinkBackendContext context) {
            throw new UnsupportedOperationException();
        }
    }
}
