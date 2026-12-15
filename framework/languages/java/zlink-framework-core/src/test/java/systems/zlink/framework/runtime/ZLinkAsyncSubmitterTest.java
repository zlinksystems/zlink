package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.CloseResult;
import systems.zlink.contracts.errors.ZlinkCloseException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.SendFlags;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.channels.ZLinkChannelRuntimeTestAccess;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.internal.backend.*;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterProvider;
import systems.zlink.framework.runtime.internal.service.ZLinkClassicFanoutLiveness;
import systems.zlink.framework.runtime.messaging.OneWayTestStatus;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;

final class ZLinkChannelSubmissionContractTest {
    @Test
    void oneWaySendWaitsForCapacityWithoutAnAdmissionDeadline() throws Exception {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addClientServerChannel("profile").client().connect("inproc://profile");

        BackpressuredBackend backend = new BackpressuredBackend();
        try (ZLinkFrameworkRuntime runtime =
                ZLinkFrameworkRuntimeTestAccess.start(options, backend)) {
            var result =
                    runtime.client()
                            .sendToChannel("profile", "hello")
                            .submit()
                            .toCompletableFuture();
            java.util.concurrent.atomic.AtomicInteger completions =
                    new java.util.concurrent.atomic.AtomicInteger();
            result.whenComplete((ignored, failure) -> completions.incrementAndGet());
            Thread.sleep(3100);
            Assertions.assertFalse(result.isDone());
            assertEquals(1, backend.submissions);
            backend.admission.complete(null);
            result.get(1, java.util.concurrent.TimeUnit.SECONDS);
            assertEquals(1, backend.submissions);
            assertEquals(1, completions.get());
        }
    }

    @Test
    void fanoutPublishWaitsForLocalAdmissionUntilTheSocketDeadline() {
        RecordingPublishBackend backend = new RecordingPublishBackend();
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        {
            var channel = options.addFanoutChannel("events").enablePublisher("inproc://events");
        }
        ;

        try (ZLinkFrameworkRuntime runtime =
                ZLinkFrameworkRuntimeTestAccess.start(options, backend)) {
            var submission = runtime.fanout().publish("events", "payload").submit();
            var beacon = ZLinkClassicFanoutLiveness.beaconRecord();
            try (Message payload = Message.from(beacon.get(1))) {
                new RecordingPublisher(backend)
                        .publish(
                                new String(beacon.getFirst(), StandardCharsets.UTF_8),
                                List.of(payload),
                                SendFlags.DONT_WAIT);
            }

            assertEquals(0, OneWayTestStatus.status(submission));
            assertEquals(SendFlags.NONE, backend.flags);
        }
    }

    @Test
    void submittingTheSameOneWayCallTwiceFailsWithoutASecondBackendAttempt() {
        RecordingPublishBackend backend = new RecordingPublishBackend();
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addFanoutChannel("events").enablePublisher("inproc://events");

        try (ZLinkFrameworkRuntime runtime =
                ZLinkFrameworkRuntimeTestAccess.start(options, backend)) {
            var call = runtime.fanout().publish("events", "payload");

            assertEquals(0, OneWayTestStatus.status(call.submit()));
            CompletionException duplicate =
                    assertThrows(
                            CompletionException.class,
                            () -> call.submit().toCompletableFuture().join());

            var frameworkError =
                    assertInstanceOf(ZLinkFrameworkException.class, duplicate.getCause());
            assertEquals(ZLinkFrameworkErrorKind.INVALID_OPERATION, frameworkError.kind());
            assertEquals(1, backend.submissions);
        }
    }

    @Test
    void fanoutPublishCompletesAtSynchronousSubmit() {
        RecordingPublishBackend backend = new RecordingPublishBackend();
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addFanoutChannel("events").enablePublisher("inproc://events");

        try (ZLinkFrameworkRuntime runtime =
                ZLinkFrameworkRuntimeTestAccess.start(options, backend)) {
            assertEquals(
                    0,
                    OneWayTestStatus.status(
                            runtime.fanout().publish("events", "payload").submit()));
            assertEquals(1, backend.submissions);
        }
    }

    @Test
    void submit_failsPendingItemWhenSendTimeoutExpires() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofMillis(20));
        options.addClientServerChannel("profile").client().connect("inproc://profile");

        try (ZLinkFrameworkRuntime runtime =
                ZLinkFrameworkRuntimeTestAccess.start(options, new NoReplyBackend())) {
            CompletionException error =
                    Assertions.assertThrows(
                            CompletionException.class,
                            () ->
                                    runtime.client()
                                            .requestToChannel("profile", "hello")
                                            .submit(String.class)
                                            .toCompletableFuture()
                                            .join());

            //  Spec 32-framework-error-model:90 — a reply missing its deadline
            //  is the classified DeadlineExceeded framework exception, not the
            //  raw TimeoutException.
            var timeout = assertInstanceOf(ZLinkFrameworkException.class, error.getCause());
            Assertions.assertEquals(ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED, timeout.kind());
        }
    }

    @Test
    void close_failsPendingItems() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofSeconds(5));
        options.addClientServerChannel("profile").client().connect("inproc://profile");

        ZLinkFrameworkRuntime runtime =
                ZLinkFrameworkRuntimeTestAccess.start(options, new NoReplyBackend());
        var pending =
                runtime.client()
                        .requestToChannel("profile", "hello")
                        .submit(String.class)
                        .toCompletableFuture();

        runtime.close();

        CompletionException error =
                Assertions.assertThrows(CompletionException.class, pending::join);
        //  Spec 32-framework-error-model:118 — a pending request failed by
        //  runtime close is the classified ShuttingDown framework exception,
        //  not a configuration error.
        var closed = assertInstanceOf(ZLinkFrameworkException.class, error.getCause());
        Assertions.assertEquals(ZLinkFrameworkErrorKind.SHUTTING_DOWN, closed.kind());
    }

    @Test
    void requestUsesGlobalDefaultRequestTimeout() {
        RecordingRequestBackend backend = new RecordingRequestBackend();
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofSeconds(2));
        options.addClientServerChannel("profile").client().connect("inproc://profile");

        try (ZLinkFrameworkRuntime runtime =
                ZLinkFrameworkRuntimeTestAccess.start(options, backend)) {
            var call = runtime.client().requestToChannel("profile", "hello");
            long started = System.nanoTime();
            var pending = call.submit(String.class).toCompletableFuture();

            assertTrue(backend.timeout.isPositive());
            assertTrue(backend.timeout.compareTo(Duration.ofSeconds(2)) <= 0);
            assertTrue(
                    backend.timeout
                                    .plusNanos(System.nanoTime() - started)
                                    .compareTo(Duration.ofSeconds(2))
                            >= 0,
                    "only elapsed operation time may be removed from the global default");
            CompletionException failure = assertThrows(CompletionException.class, pending::join);
            assertEquals(
                    ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            Duration elapsed = Duration.ofNanos(System.nanoTime() - started);
            assertTrue(
                    elapsed.compareTo(Duration.ofMillis(1_950)) >= 0
                            && elapsed.compareTo(Duration.ofMillis(2_100)) < 0,
                    "the global default bounds the whole operation: " + elapsed);
        }
    }

    @Test
    void close_ignoresBackendCloseExceptionDuringRuntimeShutdown() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addClientServerChannel("profile").client().connect("inproc://profile");

        ZLinkFrameworkRuntime runtime =
                ZLinkFrameworkRuntimeTestAccess.start(options, new CloseFailureBackend());

        assertDoesNotThrow(runtime::close);
    }

    private static class NoReplyBackend
            implements ZLinkBackendAdapterProvider, ZLinkChannelBackendAdapter {
        @Override
        public ZLinkChannelBackendAdapter createChannelAdapter(ZLinkBackendAdapterOptions options) {
            return this;
        }

        @Override
        public ZLinkSpotBackendAdapter createSpotAdapter(ZLinkBackendAdapterOptions options) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkMonitoringBackendAdapter createMonitoringAdapter(
                ZLinkBackendAdapterOptions options) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkStreamBackendAdapter createStreamAdapter(ZLinkBackendAdapterOptions options) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkBackendContext createContext() {
            return new ZLinkBackendContext() {
                @Override
                public String name() {
                    return "context";
                }

                @Override
                public void shutdown() {}

                @Override
                public void close() {}
            };
        }

        @Override
        public ZLinkBackendDealerSocket createDealerSocket(ZLinkBackendContext context) {
            return new NoReplyDealer();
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

    private static final class RecordingPublishBackend extends NoReplyBackend {
        private SendFlags flags;
        private int submissions;

        @Override
        public ZLinkBackendPublisherSocket createPublisherSocket(
                ZLinkBackendContext context, Duration sendTimeout) {
            return new RecordingPublisher(this);
        }
    }

    private static final class CloseFailureBackend extends NoReplyBackend {
        @Override
        public ZLinkBackendDealerSocket createDealerSocket(ZLinkBackendContext context) {
            return new CloseFailureDealer();
        }
    }

    private static final class BackpressuredBackend extends NoReplyBackend {
        private final CompletableFuture<Void> admission = new CompletableFuture<>();
        private int submissions;

        @Override
        public ZLinkBackendDealerSocket createDealerSocket(ZLinkBackendContext context) {
            return new NoReplyDealer() {
                @Override
                public CompletionStage<Void> send(List<Message> parts) {
                    submissions++;
                    return admission;
                }
            };
        }
    }

    private static final class RecordingRequestBackend extends NoReplyBackend {
        private Duration timeout;

        @Override
        public ZLinkBackendDealerSocket createDealerSocket(ZLinkBackendContext context) {
            return new NoReplyDealer() {

                public CompletionStage<ZLinkBackendReceived> request(
                        List<Message> parts,
                        Duration timeout,
                        Runnable receiveAdmission,
                        CompletableFuture<Void> requestAdmission) {
                    RecordingRequestBackend.this.timeout = timeout;
                    if (isClientServerHello(parts)) {
                        return ZLinkTestAdmissionFactory.acceptedRequest(
                                super.request(parts, timeout, null, null)
                                        .whenComplete(
                                                (received, failure) -> {
                                                    if (failure == null && receiveAdmission != null)
                                                        receiveAdmission.run();
                                                }),
                                requestAdmission);
                    }
                    return ZLinkTestAdmissionFactory.acceptedRequest(
                            new CompletableFuture<
                                            systems.zlink.framework.runtime.internal.backend
                                                    .ZLinkBackendReceived>()
                                    .whenComplete(
                                            (received, failure) -> {
                                                if (failure == null && receiveAdmission != null)
                                                    receiveAdmission.run();
                                            }),
                            requestAdmission);
                }
            };
        }
    }

    private static class NoReplyDealer implements ZLinkBackendDealerSocket {
        private volatile Runnable receiveAdmission;

        @Override
        public Runnable receiveAdmission() {
            return receiveAdmission;
        }

        @Override
        public void setReceiveAdmission(Runnable admission) {
            receiveAdmission = admission;
        }

        @Override
        public String name() {
            return "dealer";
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
        public CompletionStage<Void> send(List<Message> parts) {
            return CompletableFuture.completedFuture(null);
        }

        public CompletionStage<ZLinkBackendReceived> request(
                List<Message> parts,
                Duration timeout,
                Runnable receiveAdmission,
                CompletableFuture<Void> requestAdmission) {
            if (isClientServerHello(parts)) {
                Message response = Message.from(clientServerAdmit());
                return ZLinkTestAdmissionFactory.acceptedRequest(
                        CompletableFuture.completedFuture(
                                        new ZLinkBackendReceived(
                                                ZLinkBackendRequestResult.OK,
                                                Optional.empty(),
                                                Optional.empty(),
                                                Optional.empty(),
                                                List.of(response)))
                                .whenComplete(
                                        (received, failure) -> {
                                            if (failure == null && receiveAdmission != null)
                                                receiveAdmission.run();
                                        }),
                        requestAdmission);
            }
            return ZLinkTestAdmissionFactory.acceptedRequest(
                    new CompletableFuture<
                                    systems.zlink.framework.runtime.internal.backend
                                            .ZLinkBackendReceived>()
                            .whenComplete(
                                    (received, failure) -> {
                                        if (failure == null && receiveAdmission != null)
                                            receiveAdmission.run();
                                    }),
                    requestAdmission);
        }

        @Override
        public ZLinkBackendReceived recv(ZLinkBackendRecvMode mode) {
            return null;
        }

        @Override
        public boolean waitForReadable(Duration timeout) {
            return false;
        }

        @Override
        public void close() {}
    }

    private static boolean isClientServerHello(List<Message> parts) {
        return parts.size() == 1
                && ZLinkChannelRuntimeTestAccess.isClientServerHello(
                        parts.getFirst().toByteArray());
    }

    private static byte[] clientServerAdmit() {
        return ZLinkChannelRuntimeTestAccess.encodeClientServerAdmit(
                "profile", "default", Integer.MAX_VALUE);
    }

    private static final class CloseFailureDealer extends NoReplyDealer {
        @Override
        public void close() {
            throw new ZlinkCloseException(CloseResult.SHUTDOWN);
        }
    }

    private static final class RecordingPublisher implements ZLinkBackendPublisherSocket {
        private final RecordingPublishBackend owner;

        RecordingPublisher(RecordingPublishBackend owner) {
            this.owner = owner;
        }

        @Override
        public String name() {
            return "publisher";
        }

        @Override
        public void bind(String endpoint) {}

        @Override
        public void setChannelName(String channelName) {}

        @Override
        public void setRoutingId(RoutingId routingId) {}

        @Override
        public void setNoDrop(boolean noDrop) {}

        @Override
        public boolean publish(String topic, List<Message> parts, SendFlags flags) {
            record(topic, flags);
            return true;
        }

        private void record(String topic, SendFlags flags) {
            if (!ZLinkClassicFanoutLiveness.isReservedTopic(
                    topic.getBytes(StandardCharsets.UTF_8))) {
                owner.flags = flags;
                owner.submissions++;
            }
        }

        @Override
        public void close() {}
    }

    @SuppressWarnings("unused")
    private static ZLinkBackendReceived received(List<Message> parts) {
        return new ZLinkBackendReceived(
                Optional.of(RoutingId.from("source")), Optional.empty(), Optional.of(1L), parts);
    }
}
