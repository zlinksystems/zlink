package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.RequestSubmission;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.monitoring.ZLinkFlowOrigin;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendDealerSocket;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

final class ZLinkChannelAdmissionTimeoutTest {
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(5);

    @Test
    void fanoutBuilderRejectsInvalidSendTimeouts() {
        for (Duration timeout :
                new Duration[] {
                    Duration.ZERO,
                    Duration.ofNanos(-1),
                    Duration.ofMillis(Integer.MAX_VALUE).plusNanos(1)
                }) {
            DefaultZLinkFrameworkOptions fanoutOptions = new DefaultZLinkFrameworkOptions();
            assertThrows(
                    ZLinkConfigurationException.class,
                    () -> fanoutOptions.addFanoutChannel("fanout").setSendTimeout(timeout));
        }

        Duration maximum = Duration.ofMillis(Integer.MAX_VALUE);
        new DefaultZLinkFrameworkOptions()
                .addFanoutChannel("maximum-fanout")
                .setSendTimeout(maximum);
    }

    @RepeatedTest(5)
    void requestsAdmitWhenServerBecomesReadyWithinRequestTimeout() throws Exception {
        CompletableFuture<Void> bindingAdmitted = new CompletableFuture<>();
        CompletableFuture<List<Message>> bindingReply = new CompletableFuture<>();
        ZLinkClientServerClientRuntime client =
                backpressuredClient(bindingAdmitted, bindingReply, System::nanoTime);
        try {
            var stage =
                    client.requestRecord(
                            Message.from("request"),
                            REQUEST_TIMEOUT,
                            parts -> parts.getFirst().toUtf8String(),
                            null,
                            0L);
            assertFalse(stage.toCompletableFuture().isDone());
            assertFalse(stage.admitted().toCompletableFuture().isDone());
            bindingAdmitted.complete(null);
            stage.admitted().toCompletableFuture().get(2, TimeUnit.SECONDS);
            bindingReply.complete(List.of(Message.from("request")));
            assertEquals("request", stage.toCompletableFuture().get(2, TimeUnit.SECONDS));
        } finally {
            client.close();
        }
    }

    @Test
    void cancelledReadinessDoesNotSubmitAndAdmittedCancellationReachesBinding() {
        CompletableFuture<Void> bindingAdmitted = new CompletableFuture<>();
        CompletableFuture<List<Message>> bindingReply = new CompletableFuture<>();
        ZLinkClientServerClientRuntime client =
                backpressuredClient(bindingAdmitted, bindingReply, System::nanoTime);
        try {
            var pending =
                    client.requestRecord(
                                    Message.from("pending"),
                                    REQUEST_TIMEOUT,
                                    parts -> "ok",
                                    null,
                                    0L)
                            .toCompletableFuture();
            assertTrue(pending.cancel(false));
            assertThrows(
                    java.util.concurrent.CancellationException.class,
                    () -> pending.get(2, TimeUnit.SECONDS));
            assertTrue(bindingAdmitted.isCancelled());
            assertTrue(bindingReply.isCancelled());
        } finally {
            client.close();
        }
    }

    @Test
    void cancelledOrExpiredReadinessReleasesUntransferredPayloadOnce() throws Exception {
        for (boolean cancel : new boolean[] {true, false}) {
            CompletableFuture<Void> bindingAdmitted = new CompletableFuture<>();
            CompletableFuture<List<Message>> bindingReply = new CompletableFuture<>();
            ZLinkClientServerClientRuntime client =
                    backpressuredClient(bindingAdmitted, bindingReply, System::nanoTime);
            try (Message payload = Message.from("untransferred")) {
                var pending =
                        client.requestRecord(
                                        payload,
                                        cancel ? REQUEST_TIMEOUT : Duration.ofMillis(40),
                                        parts -> "ok",
                                        null,
                                        0L)
                                .toCompletableFuture();
                assertFalse(pending.isDone());
                if (cancel) {
                    assertTrue(pending.cancel(false));
                    assertThrows(
                            java.util.concurrent.CancellationException.class,
                            () -> pending.get(2, TimeUnit.SECONDS));
                } else {
                    assertThrows(CompletionException.class, pending::join);
                }
                assertTrue(payload.empty());
                assertTrue(bindingAdmitted.isCancelled());
                assertTrue(bindingReply.isCancelled());
            } finally {
                client.close();
            }
        }
    }

    @Test
    void readinessRejectionRestoresCapturedFlowAndSuppressesUncapturedAmbientFlow()
            throws Exception {
        for (boolean captured : new boolean[] {true, false}) {
            CompletableFuture<Void> bindingAdmitted = new CompletableFuture<>();
            CompletableFuture<List<Message>> bindingReply = new CompletableFuture<>();
            ZLinkClientServerClientRuntime client =
                    backpressuredClient(bindingAdmitted, bindingReply, System::nanoTime);
            ZLinkFlowContext.State original =
                    captured ? ZLinkFlowContext.create(ZLinkFlowOrigin.APPLICATION) : null;
            ZLinkFlowContext.State ambient = ZLinkFlowContext.create(ZLinkFlowOrigin.APPLICATION);
            AtomicReference<ZLinkFlowContext.State> observed = new AtomicReference<>();
            AtomicInteger observedCalls = new AtomicInteger();
            CompletableFuture<String> pending;
            try {
                try (var operation = ZLinkFlowContext.enter(original)) {
                    pending =
                            client.requestRecord(
                                            Message.from("flow"),
                                            Duration.ofMillis(40),
                                            parts -> "ok",
                                            null,
                                            0L,
                                            ZLinkFlowContext.current(),
                                            (value, error) -> {
                                                observedCalls.incrementAndGet();
                                                observed.set(ZLinkFlowContext.current());
                                            })
                                    .toCompletableFuture();
                }
                try (var caller = ZLinkFlowContext.enter(ambient)) {
                    assertThrows(CompletionException.class, pending::join);
                    assertEquals(1, observedCalls.get());
                    assertSame(original, observed.get());
                    assertSame(ambient, ZLinkFlowContext.current());
                }
            } finally {
                client.close();
            }
        }
    }

    private static ZLinkClientServerClientRuntime backpressuredClient(
            CompletableFuture<Void> bindingAdmitted,
            CompletableFuture<List<Message>> bindingReply,
            java.util.function.LongSupplier nanoTime) {
        RequestSubmission submission =
                new RequestSubmission() {
                    @Override
                    public SubmitResult result() {
                        return SubmitResult.BACKPRESSURED;
                    }

                    @Override
                    public java.util.concurrent.CompletionStage<Void> admitted() {
                        return bindingAdmitted;
                    }

                    @Override
                    public java.util.concurrent.CompletionStage<List<Message>> reply() {
                        return bindingReply;
                    }
                };
        var pollerStopped = new java.util.concurrent.CountDownLatch(1);
        ZLinkBackendDealerSocket dealer =
                (ZLinkBackendDealerSocket)
                        Proxy.newProxyInstance(
                                ZLinkChannelAdmissionTimeoutTest.class.getClassLoader(),
                                new Class<?>[] {ZLinkBackendDealerSocket.class},
                                (proxy, method, args) ->
                                        switch (method.getName()) {
                                            case "submitRequestDirect" -> submission;
                                            case "name" -> "backpressured-dealer";
                                            case "waitForClientServerEvents" -> {
                                                Duration timeout = (Duration) args[0];
                                                try {
                                                    yield pollerStopped.await(
                                                                    Math.max(
                                                                            1L, timeout.toMillis()),
                                                                    java.util.concurrent.TimeUnit
                                                                            .MILLISECONDS)
                                                            ? ZLinkBackendDealerSocket
                                                                    .EVENT_OWNER_WAKE
                                                            : 0;
                                                } catch (InterruptedException interrupted) {
                                                    Thread.currentThread().interrupt();
                                                    yield 0;
                                                }
                                            }
                                            case "signalClientServerPoller" -> {
                                                pollerStopped.countDown();
                                                yield null;
                                            }
                                            case "recvMonitorDontWait" -> null;
                                            case "connectionAttemptsSnapshot" -> List.of();
                                            case "setChannelName",
                                                    "configureClientServerOptions",
                                                    "enableClientServerPoller",
                                                    "connect",
                                                    "disconnect",
                                                    "close" ->
                                                    null;
                                            default ->
                                                    throw new UnsupportedOperationException(
                                                            method.getName());
                                        });
        return new ZLinkClientServerClientRuntime(
                "work",
                dealer,
                () -> {},
                (ignoredChannel, ignoredFailure) -> {},
                nanoTime);
    }
}
