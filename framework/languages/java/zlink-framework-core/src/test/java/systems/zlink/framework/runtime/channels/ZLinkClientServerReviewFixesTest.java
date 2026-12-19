package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.RequestSubmission;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.channels.ZLinkRequestStage;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendContext;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendDealerSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendPublisherSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRecvMode;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSubscriberSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkChannelBackendAdapter;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRequestMetricProbe;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRequestMetrics;
import systems.zlink.framework.runtime.internal.service.ZLinkRecordCodec;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/** Verification tests for PM review items (R3..R5). */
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
            Message latePart = Message.from("{\"value\":\"late\"}".getBytes(StandardCharsets.UTF_8));
            assertTrue(latePart.refCount() > 0);
            deferredReply.complete(List.of(latePart));

            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (latePart.refCount() > 0 && System.nanoTime() < deadline) {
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
                                                parts.get(0).toByteArray(),
                                                StandardCharsets.UTF_8),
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
                assertThrows(
                        CancellationException.class, () -> stage.toCompletableFuture().join());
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

    private record StubRequestSubmission(
            SubmitResult result,
            CompletionStage<Void> admitted,
            CompletionStage<List<Message>> reply)
            implements RequestSubmission {}

    private static class StubDealerSocket implements ZLinkBackendDealerSocket {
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
        public boolean waitForReadable(Duration timeout) {
            return false;
        }

        @Override
        public CompletionStage<Void> send(List<Message> parts) {
            return CompletableFuture.completedFuture(null);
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
        public void close() {}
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
