package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.errors.ZlinkRequestException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.RequestSubmission;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.channels.ZLinkRequestStage;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.execution.ZLinkExecutionLanePolicy;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendDealerSocket;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRequestMetricProbe;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRequestMetrics;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceCompletionDispatcher;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

final class ZLinkClientServerImmediateRequestLifecycleTest {

    @Test
    void appDirectCompleteCleansSentRequestsMetricsOnceAndClosesLateReply() throws Exception {
        assertAppDirectSettlement(
                "app-complete",
                future -> assertTrue(future.complete("app-value")),
                future -> assertEquals("app-value", future.join()),
                "completed",
                false);
    }

    @Test
    void appDirectCompleteExceptionallyCleansSentRequestsMetricsOnceAndClosesLateReply()
            throws Exception {
        IllegalStateException appFailure = new IllegalStateException("app-boom");
        assertAppDirectSettlement(
                "app-fail",
                future -> assertTrue(future.completeExceptionally(appFailure)),
                future -> {
                    CompletionException thrown =
                            assertThrows(CompletionException.class, future::join);
                    assertSame(appFailure, thrown.getCause());
                },
                "failed",
                true);
    }

    @Test
    void appDirectCancelCleansSentRequestsMetricsOnceAndClosesLateReply() throws Exception {
        assertAppDirectSettlement(
                "app-cancel",
                future -> assertTrue(future.cancel(false)),
                future -> assertThrows(CancellationException.class, future::join),
                "cancelled",
                true);
    }

    @Test
    void appDirectOrTimeoutCleansSentRequestsMetricsOnceAndClosesLateReply() throws Exception {
        assertAppDirectSettlement(
                "app-or-timeout",
                future -> {
                    future.orTimeout(15, TimeUnit.MILLISECONDS);
                    ExecutionException thrown =
                            assertThrows(
                                    ExecutionException.class,
                                    () -> future.get(2, TimeUnit.SECONDS));
                    assertInstanceOf(TimeoutException.class, thrown.getCause());
                },
                future -> assertTrue(future.isCompletedExceptionally()),
                "timed_out",
                true);
    }

    @Test
    void bindingTimeoutCompletesWithDeadlineExceededAndCleansOnce() throws Exception {
        String mesh = "imm-timeout";
        CompletableFuture<List<Message>> bindingReply = new CompletableFuture<>();
        ZLinkClientServerClientRuntime client = newImmediateClient(mesh, bindingReply, null);
        AtomicInteger terminalHookCount = new AtomicInteger();

        try (ZLinkRequestMetricProbe probe = ZLinkRequestMetricProbe.install()) {
            ZLinkRequestMetrics.Series series = ZLinkRequestMetrics.channel(mesh);
            long started = System.nanoTime();
            ZLinkRequestMetrics.start(series);
            ZLinkRequestStage<String> stage =
                    client.requestRecord(
                            Message.from("req"),
                            Duration.ofSeconds(2),
                            parts -> "ok",
                            series,
                            started,
                            null,
                            (f, err) -> terminalHookCount.incrementAndGet(),
                            true);
            assertTrue(stage.admitted().toCompletableFuture().isDone());
            assertEquals(1, client.unansweredSentRequestsForTest());
            assertEquals(1L, probe.inflight(mesh, "channel"));

            bindingReply.completeExceptionally(new ZlinkRequestException(RequestResult.TIMED_OUT));

            CompletionException thrown =
                    assertThrows(
                            CompletionException.class,
                            () ->
                                    stage.toCompletableFuture()
                                            .orTimeout(2, TimeUnit.SECONDS)
                                            .join());
            assertEquals(
                    ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                    assertInstanceOf(ZLinkFrameworkException.class, thrown.getCause()).kind());
            assertEquals(0, client.unansweredSentRequestsForTest());
            assertEquals(0L, probe.inflight(mesh, "channel"));
            assertEquals(1, terminalHookCount.get());
            assertEquals(1L, probe.durationCount(mesh, "channel", "timed_out"));
        } finally {
            client.close();
        }
    }

    @Test
    void replyAndCancelRaceCleansOnceAndClosesReplyParts() throws Exception {
        String mesh = "imm-race";
        try (ZLinkRequestMetricProbe probe = ZLinkRequestMetricProbe.install()) {
            for (int i = 0; i < 20; i++) {
                CompletableFuture<List<Message>> bindingReply = new CompletableFuture<>();
                ZLinkClientServerClientRuntime client =
                        newImmediateClient(mesh + "-" + i, bindingReply, null);
                AtomicInteger terminalHookCount = new AtomicInteger();
                ZLinkRequestMetrics.Series series = ZLinkRequestMetrics.channel(mesh);
                long started = System.nanoTime();
                ZLinkRequestMetrics.start(series);
                try {
                    ZLinkRequestStage<String> stage =
                            client.requestRecord(
                                    Message.from("req"),
                                    Duration.ofSeconds(2),
                                    parts -> "ok",
                                    series,
                                    started,
                                    null,
                                    (f, err) -> terminalHookCount.incrementAndGet(),
                                    true);
                    CompletableFuture<String> future = stage.toCompletableFuture();
                    Message replyPart = Message.from("reply-" + i);
                    CountDownLatch go = new CountDownLatch(1);
                    Thread replier =
                            new Thread(
                                    () -> {
                                        try {
                                            go.await();
                                        } catch (InterruptedException ignored) {
                                            Thread.currentThread().interrupt();
                                        }
                                        if (!bindingReply.complete(List.of(replyPart))) {
                                            replyPart.close();
                                        }
                                    });
                    replier.start();
                    go.countDown();
                    future.cancel(false);
                    replier.join(2000);
                    future.handle((v, e) -> null).get(2, TimeUnit.SECONDS);

                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                    while (!replyPart.empty() && System.nanoTime() < deadline) {
                        Thread.sleep(5);
                    }
                    assertTrue(replyPart.empty(), "reply Message must be closed on race");
                    assertEquals(0, client.unansweredSentRequestsForTest());
                    assertEquals(0L, probe.inflight(mesh, "channel"));
                    assertEquals(1, terminalHookCount.get());
                } finally {
                    client.close();
                }
            }
        }
    }

    @Test
    void runtimeCloseSettlesInFlightImmediateRequestWithShuttingDownAndRejectsNewSubmits()
            throws Exception {
        String mesh = "imm-close";
        CompletableFuture<List<Message>> bindingReply = new CompletableFuture<>();
        ZLinkClientServerClientRuntime client =
                newImmediateClient(
                        mesh,
                        bindingReply,
                        () ->
                                bindingReply.completeExceptionally(
                                        new ZlinkRequestException(RequestResult.TERMINATED)));
        AtomicInteger terminalHookCount = new AtomicInteger();

        try (ZLinkRequestMetricProbe probe = ZLinkRequestMetricProbe.install()) {
            ZLinkRequestMetrics.Series series = ZLinkRequestMetrics.channel(mesh);
            long started = System.nanoTime();
            ZLinkRequestMetrics.start(series);
            ZLinkRequestStage<String> stage =
                    client.requestRecord(
                            Message.from("req"),
                            Duration.ofSeconds(2),
                            parts -> "ok",
                            series,
                            started,
                            null,
                            (f, err) -> terminalHookCount.incrementAndGet(),
                            true);
            assertEquals(1, client.unansweredSentRequestsForTest());
            assertEquals(1L, probe.inflight(mesh, "channel"));

            client.close();

            CompletionException thrown =
                    assertThrows(
                            CompletionException.class,
                            () ->
                                    stage.toCompletableFuture()
                                            .orTimeout(2, TimeUnit.SECONDS)
                                            .join());
            assertEquals(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    assertInstanceOf(ZLinkFrameworkException.class, thrown.getCause()).kind());
            assertEquals(0, client.unansweredSentRequestsForTest());
            assertEquals(0L, probe.inflight(mesh, "channel"));
            assertEquals(1, terminalHookCount.get());

            ZLinkRequestStage<String> afterClose =
                    client.requestRecord(
                            Message.from("after-close"),
                            Duration.ofSeconds(2),
                            parts -> "ok",
                            null,
                            ZLinkRequestMetrics.NO_START);
            CompletionException rejected =
                    assertThrows(
                            CompletionException.class,
                            () -> afterClose.toCompletableFuture().join());
            assertEquals(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    assertInstanceOf(ZLinkFrameworkException.class, rejected.getCause()).kind());
            assertEquals(0, client.unansweredSentRequestsForTest());
        } finally {
            client.close();
        }
    }

    @Test
    void outsideSerialTurnCallbackRunsOnCompletionPool() throws Exception {
        CompletableFuture<List<Message>> bindingReply = new CompletableFuture<>();
        ZLinkClientServerClientRuntime client =
                newImmediateClient("imm-outside", bindingReply, null);
        try {
            ZLinkRequestStage<String> stage =
                    client.requestRecord(
                            Message.from("req"),
                            Duration.ofSeconds(2),
                            parts -> "ok",
                            null,
                            ZLinkRequestMetrics.NO_START);
            AtomicReference<Thread> callbackThread = new AtomicReference<>();
            AtomicReference<Boolean> inCompletion = new AtomicReference<>();
            CountDownLatch observed = new CountDownLatch(1);
            CompletionStage<String> chained =
                    stage.thenApply(
                            value -> {
                                callbackThread.set(Thread.currentThread());
                                inCompletion.set(
                                        ZLinkServiceCompletionDispatcher.isCurrentCompletion());
                                observed.countDown();
                                return value;
                            });

            Thread completer =
                    new Thread(
                            () -> bindingReply.complete(List.of(Message.from("rep"))),
                            "binding-reply");
            completer.start();
            completer.join(2000);

            assertTrue(observed.await(2, TimeUnit.SECONDS));
            assertEquals("ok", chained.toCompletableFuture().get(2, TimeUnit.SECONDS));
            assertNotSame(completer, callbackThread.get());
            assertEquals(Boolean.TRUE, inCompletion.get());
        } finally {
            client.close();
        }
    }

    @Test
    void insideSerialTurnCallbackResumesOnThatLane() throws Exception {
        CompletableFuture<List<Message>> bindingReply = new CompletableFuture<>();
        ZLinkClientServerClientRuntime client =
                newImmediateClient("imm-inside", bindingReply, null);
        AtomicReference<Thread> laneThread = new AtomicReference<>();
        ExecutorService laneExecutor =
                Executors.newSingleThreadExecutor(
                        runnable -> {
                            Thread thread = new Thread(runnable, "test-serial-lane");
                            thread.setDaemon(true);
                            laneThread.set(thread);
                            return thread;
                        });
        ZLinkSerialExecutionQueue queue =
                new ZLinkSerialExecutionQueue(laneExecutor, ZLinkExecutionLanePolicy.generic());
        try {
            AtomicReference<Thread> callbackThread = new AtomicReference<>();
            AtomicReference<Boolean> inCompletion = new AtomicReference<>();
            CountDownLatch submitted = new CountDownLatch(1);
            CountDownLatch callbackDone = new CountDownLatch(1);

            CompletableFuture<Void> admitted = new CompletableFuture<>();
            CompletionStage<Void> turn =
                    queue.enqueue(
                            () -> {
                                ZLinkRequestStage<String> stage =
                                        client.requestRecord(
                                                Message.from("req"),
                                                Duration.ofSeconds(2),
                                                parts -> "ok",
                                                null,
                                                ZLinkRequestMetrics.NO_START);
                                submitted.countDown();
                                return stage.thenAccept(
                                        value -> {
                                            assertEquals("ok", value);
                                            callbackThread.set(Thread.currentThread());
                                            inCompletion.set(
                                                    ZLinkServiceCompletionDispatcher
                                                            .isCurrentCompletion());
                                            callbackDone.countDown();
                                        });
                            },
                            admitted);

            assertTrue(submitted.await(2, TimeUnit.SECONDS));
            Thread completer =
                    new Thread(
                            () -> bindingReply.complete(List.of(Message.from("rep"))),
                            "binding-reply");
            completer.start();
            completer.join(2000);

            assertTrue(callbackDone.await(2, TimeUnit.SECONDS));
            turn.toCompletableFuture().get(2, TimeUnit.SECONDS);
            assertSame(laneThread.get(), callbackThread.get());
            assertEquals(Boolean.FALSE, inCompletion.get());
        } finally {
            laneExecutor.shutdownNow();
            client.close();
        }
    }

    private void assertAppDirectSettlement(
            String mesh,
            Consumer<CompletableFuture<String>> settle,
            Consumer<CompletableFuture<String>> verifyResult,
            String expectedOutcome,
            boolean expectsBindingCancel)
            throws Exception {
        CompletableFuture<List<Message>> bindingReply = new CompletableFuture<>();
        ZLinkClientServerClientRuntime client = newImmediateClient(mesh, bindingReply, null);
        AtomicInteger terminalHookCount = new AtomicInteger();

        try (ZLinkRequestMetricProbe probe = ZLinkRequestMetricProbe.install()) {
            ZLinkRequestMetrics.Series series = ZLinkRequestMetrics.channel(mesh);
            long started = System.nanoTime();
            ZLinkRequestMetrics.start(series);
            ZLinkRequestStage<String> stage =
                    client.requestRecord(
                            Message.from("req"),
                            Duration.ofSeconds(2),
                            parts -> "decoded",
                            series,
                            started,
                            null,
                            (f, err) -> terminalHookCount.incrementAndGet(),
                            true);
            assertTrue(stage.admitted().toCompletableFuture().isDone());
            assertEquals(1, client.unansweredSentRequestsForTest());
            assertEquals(1L, probe.inflight(mesh, "channel"));
            assertEquals(0, terminalHookCount.get());

            CompletableFuture<String> future = stage.toCompletableFuture();
            settle.accept(future);
            verifyResult.accept(future);

            assertEquals(0, client.unansweredSentRequestsForTest());
            assertEquals(0L, probe.inflight(mesh, "channel"));
            assertEquals(1, terminalHookCount.get());
            assertEquals(1L, probe.durationCount(mesh, "channel", expectedOutcome));
            assertEquals(expectsBindingCancel, bindingReply.isCancelled());
            client.awaitSentRequests().toCompletableFuture().get(2, TimeUnit.SECONDS);

            // Simulate a late reply arriving after the app already settled the future.
            Message latePart = Message.from("late-reply");
            if (!bindingReply.isDone()) {
                bindingReply.complete(List.of(latePart));
            } else {
                // Even if bindingReply was cancelled, invoke the immediate reply path directly to
                // prove a racing late reply closes its parts without double-cleaning state.
                ZLinkClientServerClientRuntime.deliverImmediateReply(
                        future, List.of(latePart), null, parts -> "late", null);
            }
            assertTrue(latePart.empty(), "late reply Message must be closed");
            assertEquals(0, client.unansweredSentRequestsForTest());
            assertEquals(0L, probe.inflight(mesh, "channel"));
            assertEquals(1, terminalHookCount.get());
            assertEquals(1L, probe.durationCount(mesh, "channel", expectedOutcome));
        } finally {
            client.close();
        }
    }

    private static ZLinkClientServerClientRuntime newImmediateClient(
            String channelName, CompletableFuture<List<Message>> bindingReply, Runnable onClose) {
        CountDownLatch pollerStopped = new CountDownLatch(1);
        ZLinkBackendDealerSocket dealer =
                (ZLinkBackendDealerSocket)
                        Proxy.newProxyInstance(
                                ZLinkClientServerImmediateRequestLifecycleTest.class
                                        .getClassLoader(),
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
                                    if (method.getName().equals("close")) {
                                        if (onClose != null) {
                                            onClose.run();
                                        }
                                        return null;
                                    }
                                    if (method.getName().equals("setChannelName")
                                            || method.getName()
                                                    .equals("configureClientServerOptions")
                                            || method.getName().equals("enableClientServerPoller")
                                            || method.getName().equals("recvMonitorDontWait")) {
                                        return null;
                                    }
                                    assertEquals("submitRequestDirect", method.getName());
                                    return new RequestSubmission() {
                                        @Override
                                        public SubmitResult result() {
                                            return SubmitResult.OK;
                                        }

                                        @Override
                                        public CompletionStage<Void> admitted() {
                                            return CompletableFuture.completedFuture(null);
                                        }

                                        @Override
                                        public CompletionStage<List<Message>> reply() {
                                            return bindingReply;
                                        }
                                    };
                                });
        return new ZLinkClientServerClientRuntime(
                channelName,
                dealer,
                () -> {},
                (ignoredChannel, ignoredFailure) -> {},
                System::nanoTime);
    }
}
