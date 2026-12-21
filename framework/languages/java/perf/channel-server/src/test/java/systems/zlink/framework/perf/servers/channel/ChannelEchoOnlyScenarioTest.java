package systems.zlink.framework.perf.servers.channel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.channels.ZLinkRequestCall;
import systems.zlink.framework.channels.ZLinkRequestStage;
import systems.zlink.framework.channels.ZLinkRouteClient;
import systems.zlink.framework.channels.ZLinkSendCall;
import systems.zlink.framework.monitoring.ZLinkClientServerRole;
import systems.zlink.framework.monitoring.ZLinkClientServerRuntime;
import systems.zlink.framework.monitoring.ZLinkClientServerStatus;
import systems.zlink.framework.monitoring.ZLinkObservedStatus;
import systems.zlink.framework.monitoring.ZLinkTopologyState;
import systems.zlink.framework.perf.DecimalText;
import systems.zlink.framework.perf.Measurement;
import systems.zlink.framework.perf.ObjectsReadiness;
import systems.zlink.framework.perf.PerfClock;
import systems.zlink.framework.perf.PerfEchoReply;
import systems.zlink.framework.perf.PerfEchoRequest;
import systems.zlink.framework.perf.PerfSnapshot;
import systems.zlink.framework.perf.PerfTriggerRequest;
import systems.zlink.framework.perf.ResetRequest;
import systems.zlink.framework.perf.RoleConfig;
import systems.zlink.framework.spots.ZLinkSpotRequestCall;
import systems.zlink.framework.spots.ZLinkSpotSendCall;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

final class ChannelEchoOnlyScenarioTest {
    private static final String CHANNEL = "ch";

    @Test
    void comparisonOutOfOrderRepliesValidateCapturedIdentity() throws Exception {
        Measurement measurement = new Measurement(comparisonConfig(0.5), true);
        FakeRouteClient client = new FakeRouteClient();
        ChannelEchoOnlyScenario scenario = createScenario(measurement, client);
        scenario.prepare().toCompletableFuture().get(5, TimeUnit.SECONDS);

        CompletableFuture<Void> firstAdmitted = new CompletableFuture<>();
        CompletableFuture<Void> secondAdmitted = new CompletableFuture<>();
        CompletableFuture<PerfEchoReply> firstReply = new CompletableFuture<>();
        CompletableFuture<PerfEchoReply> secondReply = new CompletableFuture<>();
        CountDownLatch firstIssued = new CountDownLatch(1);
        CountDownLatch secondIssued = new CountDownLatch(1);
        client.onSubmit =
                (callIndex, snapshot) -> {
                    if (callIndex == 1) {
                        firstIssued.countDown();
                        return new TestRequestStage<>(firstAdmitted, firstReply);
                    }
                    secondIssued.countDown();
                    return new TestRequestStage<>(secondAdmitted, secondReply);
                };

        assertTrue(
                measurement
                        .start(trigger(measurement, "warmup", "0"), scenario::run)
                        .accepted());
        try {
            assertTrue(firstIssued.await(2, TimeUnit.SECONDS), "first request was not issued");
            firstAdmitted.complete(null);
            assertTrue(
                    secondIssued.await(200, TimeUnit.MILLISECONDS),
                    "comparison stream waited for reply before issuing second request");
            CapturedRequest first = client.captured.get(1);
            CapturedRequest second = client.captured.get(2);
            // Complete out of order after the reused DTO has already moved to the second sequence.
            secondReply.complete(replyFor(second, second.sequence, second.correlationId));
            firstReply.complete(replyFor(first, first.sequence, first.correlationId));
        } finally {
            // Release after the window so that a failed assertion above is not followed by new requests.
            waitUntilPast(measurement.endTicks());
            firstAdmitted.complete(null);
            secondAdmitted.complete(null);
            if (client.captured.size() > 1) {
                CapturedRequest first = client.captured.get(1);
                firstReply.complete(replyFor(first, first.sequence, first.correlationId));
            }
            if (client.captured.size() > 2) {
                CapturedRequest second = client.captured.get(2);
                secondReply.complete(replyFor(second, second.sequence, second.correlationId));
            }
            measurement.phaseTask().get(5, TimeUnit.SECONDS);
        }

        PerfSnapshot snapshot = measurement.snapshot(null);
        assertFalse(measurement.hasErrors(), () -> "unexpected errors: " + measurement.errorEvidence());
        assertEquals("2", snapshot.metrics.get("messages.completed"));
        assertEquals("0", snapshot.metrics.get("messages.failed"));
    }

    @Test
    void comparisonWrongSequenceReplyCountsAsFailure() throws Exception {
        Measurement measurement = new Measurement(comparisonConfig(0.5), true);
        FakeRouteClient client = new FakeRouteClient();
        ChannelEchoOnlyScenario scenario = createScenario(measurement, client);
        scenario.prepare().toCompletableFuture().get(5, TimeUnit.SECONDS);

        CompletableFuture<Void> admitted = new CompletableFuture<>();
        CompletableFuture<PerfEchoReply> reply = new CompletableFuture<>();
        CountDownLatch issued = new CountDownLatch(1);
        client.onSubmit =
                (callIndex, snapshot) -> {
                    issued.countDown();
                    return new TestRequestStage<>(admitted, reply);
                };

        assertTrue(
                measurement
                        .start(trigger(measurement, "warmup", "0"), scenario::run)
                        .accepted());
        try {
            assertTrue(issued.await(2, TimeUnit.SECONDS), "first request was not issued");
            CapturedRequest first = client.captured.get(1);
            reply.complete(replyFor(first, "999", first.correlationId));
            // The admission stays pending, so the stream issues nothing more in the window.
            waitUntilPast(measurement.endTicks());
        } finally {
            admitted.complete(null);
            if (!reply.isDone() && client.captured.size() > 1) {
                CapturedRequest first = client.captured.get(1);
                reply.complete(replyFor(first, "999", first.correlationId));
            }
            measurement.phaseTask().get(5, TimeUnit.SECONDS);
        }

        PerfSnapshot snapshot = measurement.snapshot(null);
        assertTrue(measurement.hasErrors(), "wrong-sequence reply was not counted as failure");
        assertEquals("1", snapshot.metrics.get("messages.failed"));
        assertEquals("0", snapshot.metrics.get("messages.completed"));
    }

    @Test
    void comparisonWarmupWaitsForRemainingRepliesBeforeReset() throws Exception {
        Measurement measurement = new Measurement(comparisonConfig(0.05), true);
        FakeRouteClient client = new FakeRouteClient();
        ChannelEchoOnlyScenario scenario = createScenario(measurement, client);
        scenario.prepare().toCompletableFuture().get(5, TimeUnit.SECONDS);

        CompletableFuture<Void> admitted = new CompletableFuture<>();
        CompletableFuture<PerfEchoReply> reply = new CompletableFuture<>();
        CountDownLatch issued = new CountDownLatch(1);
        client.onSubmit =
                (callIndex, snapshot) -> {
                    issued.countDown();
                    return new TestRequestStage<>(admitted, reply);
                };

        assertTrue(
                measurement
                        .start(trigger(measurement, "warmup", "0"), scenario::run)
                        .accepted());
        try {
            assertTrue(issued.await(2, TimeUnit.SECONDS), "warmup request was not issued");
            waitUntilPast(measurement.endTicks());
            assertFalse(
                    measurement.phaseTask().isDone(),
                    "warmup finished while an echo reply was still pending");
            assertFalse(
                    measurement
                            .reset(
                                    new ResetRequest(
                                            measurement.config().runId(),
                                            measurement.config().cellId(),
                                            "1"),
                                    null)
                            .ok(),
                    "reset succeeded while warmup reply was still pending");
        } finally {
            admitted.complete(null);
            if (client.captured.size() > 1) {
                CapturedRequest first = client.captured.get(1);
                reply.complete(replyFor(first, first.sequence, first.correlationId));
            }
            measurement.phaseTask().get(5, TimeUnit.SECONDS);
        }

        assertTrue(
                measurement
                        .reset(
                                new ResetRequest(
                                        measurement.config().runId(),
                                        measurement.config().cellId(),
                                        "1"),
                                null)
                        .ok());
    }

    private static void waitUntilPast(long endTicks) {
        while (true) {
            long remaining = endTicks - PerfClock.now();
            if (remaining <= 0) {
                return;
            }
            LockSupport.parkNanos(remaining);
        }
    }

    @Test
    void comparisonRequestCompleteRunsOnSingleLoopThread() throws Exception {
        Measurement measurement = new Measurement(comparisonConfig(0.05), true);
        FakeRouteClient client = new FakeRouteClient();
        ChannelEchoOnlyScenario scenario = createScenario(measurement, client);
        scenario.prepare().toCompletableFuture().get(5, TimeUnit.SECONDS);

        Set<Long> accountingThreads = ConcurrentHashMap.newKeySet();
        AtomicInteger probeCalls = new AtomicInteger();
        ExecutorService completionWorker = Executors.newSingleThreadExecutor();
        AtomicLong completionThreadId = new AtomicLong(-1L);
        completionWorker.submit(() -> completionThreadId.set(Thread.currentThread().threadId())).get(2, TimeUnit.SECONDS);
        ThreadProbeException probe = new ThreadProbeException(accountingThreads, probeCalls);
        CountDownLatch firstIssued = new CountDownLatch(1);
        client.onSubmit =
                (callIndex, snapshot) -> {
                    CompletableFuture<Void> admitted = new CompletableFuture<>();
                    CompletableFuture<PerfEchoReply> reply = new CompletableFuture<>();
                    firstIssued.countDown();
                    completionWorker.execute(
                            () -> {
                                reply.completeExceptionally(probe);
                                admitted.complete(null);
                            });
                    return new TestRequestStage<>(admitted, reply);
                };

        try {
            assertTrue(
                    measurement
                            .start(trigger(measurement, "warmup", "0"), scenario::run)
                            .accepted());
            assertTrue(firstIssued.await(2, TimeUnit.SECONDS), "request was not issued");
            measurement.phaseTask().get(5, TimeUnit.SECONDS);
        } finally {
            completionWorker.shutdownNow();
        }

        assertTrue(probeCalls.get() > 0, "probe error was never classified");
        assertEquals(1, accountingThreads.size(), "completions ran on multiple threads: " + accountingThreads);
        assertFalse(
                accountingThreads.contains(completionThreadId.get()),
                "completion ran on the completion worker thread instead of the loop thread");
    }

    @Test
    void comparisonSendCompleteRunsOnSingleLoopThread() throws Exception {
        Measurement measurement = new Measurement(comparisonConfig(0.05, "send"), true);
        FakeRouteClient client = new FakeRouteClient();
        ChannelEchoOnlyScenario scenario = createScenario(measurement, client);
        scenario.prepare().toCompletableFuture().get(5, TimeUnit.SECONDS);

        Set<Long> accountingThreads = ConcurrentHashMap.newKeySet();
        AtomicInteger probeCalls = new AtomicInteger();
        ExecutorService completionWorker = Executors.newSingleThreadExecutor();
        AtomicLong completionThreadId = new AtomicLong(-1L);
        completionWorker.submit(() -> completionThreadId.set(Thread.currentThread().threadId())).get(2, TimeUnit.SECONDS);
        ThreadProbeException probe = new ThreadProbeException(accountingThreads, probeCalls);
        CountDownLatch firstIssued = new CountDownLatch(1);
        client.onSend =
                snapshot -> {
                    CompletableFuture<Void> admitted = new CompletableFuture<>();
                    firstIssued.countDown();
                    completionWorker.execute(() -> admitted.completeExceptionally(probe));
                    return admitted;
                };

        try {
            assertTrue(
                    measurement
                            .start(trigger(measurement, "warmup", "0"), scenario::run)
                            .accepted());
            assertTrue(firstIssued.await(2, TimeUnit.SECONDS), "send was not issued");
            measurement.phaseTask().get(5, TimeUnit.SECONDS);
        } finally {
            completionWorker.shutdownNow();
        }

        assertTrue(probeCalls.get() > 0, "probe error was never classified");
        assertEquals(1, accountingThreads.size(), "completions ran on multiple threads: " + accountingThreads);
        assertFalse(
                accountingThreads.contains(completionThreadId.get()),
                "completion ran on the completion worker thread instead of the loop thread");
    }

    @Test
    void comparisonRequestTimeoutMatchesSection52Deadline() throws Exception {
        Measurement measurement = new Measurement(comparisonConfig(0.05), true);
        FakeRouteClient client = new FakeRouteClient();
        ChannelEchoOnlyScenario scenario = createScenario(measurement, client);
        scenario.prepare().toCompletableFuture().get(5, TimeUnit.SECONDS);

        CompletableFuture<Void> admitted = new CompletableFuture<>();
        CompletableFuture<PerfEchoReply> reply = new CompletableFuture<>();
        CountDownLatch issued = new CountDownLatch(1);
        client.onSubmit =
                (callIndex, snapshot) -> {
                    issued.countDown();
                    return new TestRequestStage<>(admitted, reply);
                };

        assertTrue(
                measurement
                        .start(trigger(measurement, "warmup", "0"), scenario::run)
                        .accepted());
        try {
            assertTrue(issued.await(2, TimeUnit.SECONDS), "request was not issued");
            waitUntilPast(measurement.endTicks());
        } finally {
            admitted.complete(null);
            if (client.captured.size() > 1) {
                CapturedRequest first = client.captured.get(1);
                reply.complete(replyFor(first, first.sequence, first.correlationId));
            }
            measurement.phaseTask().get(5, TimeUnit.SECONDS);
        }

        assertFalse(client.capturedTimeouts.isEmpty(), "request timeout was not recorded");
        CapturedRequest first = client.captured.get(1);
        long issuedTicks = Long.parseLong(first.sentTicks);
        long deadlineTicks =
                measurement.endTicks()
                        + TimeUnit.MILLISECONDS.toNanos(
                                measurement.config().workload().drainTimeoutMs());
        long expectedNs = Math.max(1L, deadlineTicks - issuedTicks);
        assertEquals(Duration.ofNanos(expectedNs), client.capturedTimeouts.getFirst());
    }

    @Test
    void comparisonSendDoesNotAttachThenApply() throws Exception {
        Measurement measurement = new Measurement(comparisonConfig(0.05, "send"), true);
        FakeRouteClient client = new FakeRouteClient();
        ChannelEchoOnlyScenario scenario = createScenario(measurement, client);
        scenario.prepare().toCompletableFuture().get(5, TimeUnit.SECONDS);

        AtomicInteger thenApplyCalls = new AtomicInteger();
        CountDownLatch firstIssued = new CountDownLatch(1);
        client.onSend =
                snapshot -> {
                    firstIssued.countDown();
                    return new ThenApplyCountingStage<>(
                            CompletableFuture.completedFuture(null), thenApplyCalls);
                };

        assertTrue(
                measurement
                        .start(trigger(measurement, "warmup", "0"), scenario::run)
                        .accepted());
        assertTrue(firstIssued.await(2, TimeUnit.SECONDS), "send was not issued");
        measurement.phaseTask().get(5, TimeUnit.SECONDS);

        assertEquals(0, thenApplyCalls.get(), "send attached an extra thenApply stage");
    }

    private static RoleConfig comparisonConfig(double seconds) {
        return comparisonConfig(seconds, "request");
    }

    private static RoleConfig comparisonConfig(double seconds, String mode) {
        return new RoleConfig(
                "run",
                "stream-clientserver-comparison/1024/test",
                "a".repeat(64),
                "java",
                "channel",
                0,
                "stream-clientserver-comparison",
                mode,
                "ordinary",
                "clientserver",
                CHANNEL,
                null,
                Map.of(),
                "tcp://127.0.0.1:1",
                "",
                "",
                true,
                "None",
                true,
                null,
                List.of(),
                List.of(),
                null,
                null,
                null,
                "Immediate",
                new RoleConfig.Workload(
                        1024,
                        seconds,
                        seconds,
                        null,
                        1,
                        1,
                        null,
                        5000,
                        5000,
                        5000,
                        5000),
                null,
                Map.of());
    }

    private static PerfTriggerRequest trigger(Measurement measurement, String phase, String seq) {
        return new PerfTriggerRequest(
                measurement.config().runId(), measurement.config().cellId(), seq, phase);
    }

    private static ChannelEchoOnlyScenario createScenario(
            Measurement measurement, FakeRouteClient client) {
        ZLinkClientServerRuntime runtime =
                new ZLinkClientServerRuntime() {
                    @Override
                    public ZLinkClientServerStatus snapshot(String channelName) {
                        return new ZLinkClientServerStatus(
                                channelName,
                                ZLinkClientServerRole.CLIENT,
                                ZLinkTopologyState.READY,
                                true,
                                1,
                                List.of(),
                                1L,
                                Instant.EPOCH);
                    }

                    @Override
                    public Flow.Publisher<ZLinkObservedStatus<ZLinkClientServerStatus>> observe(
                            String channelName, int capacity) {
                        return subscriber -> {};
                    }

                    @Override
                    public boolean isReady(String channelName) {
                        return true;
                    }
                };
        return new ChannelEchoOnlyScenario(
                client,
                measurement,
                null,
                runtime,
                new ObjectsReadiness(false, "pending"));
    }

    private static PerfEchoReply replyFor(
            CapturedRequest request, String sequence, String correlationId) {
        return new PerfEchoReply(
                request.runId,
                request.cellId,
                request.resetSeq,
                request.phase,
                request.clientId,
                sequence,
                correlationId,
                DecimalText.of(PerfClock.now()),
                PerfClock.DOMAIN,
                request.payload);
    }

    private record CapturedRequest(
            String runId,
            String cellId,
            String resetSeq,
            String phase,
            int clientId,
            String sequence,
            String correlationId,
            String sentTicks,
            String payload) {
        static CapturedRequest from(PerfEchoRequest request) {
            return new CapturedRequest(
                    request.runId(),
                    request.cellId(),
                    request.resetSeq(),
                    request.phase(),
                    request.clientId(),
                    request.sequence(),
                    request.correlationId(),
                    request.sentTicks(),
                    request.payload());
        }
    }

    private static final class ThreadProbeException extends RuntimeException {
        private static final StackWalker WALKER = StackWalker.getInstance();
        private final Set<Long> threads;
        private final AtomicInteger calls;

        ThreadProbeException(Set<Long> threads, AtomicInteger calls) {
            super("thread-probe");
            this.threads = threads;
            this.calls = calls;
        }

        @Override
        public String getMessage() {
            // CompletableFuture.wrapInCompletionException calls toString()->getMessage() on the
            // completing thread; only record the thread that actually classifies the error.
            boolean inRecordError =
                    WALKER.walk(
                            frames ->
                                    frames.anyMatch(
                                            frame ->
                                                    frame.getClassName()
                                                                    .equals(
                                                                            Measurement.class
                                                                                    .getName())
                                                            && frame.getMethodName()
                                                                    .equals("recordError")));
            if (inRecordError) {
                calls.incrementAndGet();
                threads.add(Thread.currentThread().threadId());
            }
            return "thread-probe";
        }
    }

    private static final class ThenApplyCountingStage<T> implements CompletionStage<T> {
        private final CompletionStage<T> delegate;
        private final AtomicInteger thenApplyCalls;

        ThenApplyCountingStage(CompletionStage<T> delegate, AtomicInteger thenApplyCalls) {
            this.delegate = delegate;
            this.thenApplyCalls = thenApplyCalls;
        }

        @Override
        public <U> CompletionStage<U> thenApply(java.util.function.Function<? super T, ? extends U> fn) {
            thenApplyCalls.incrementAndGet();
            return delegate.thenApply(fn);
        }

        @Override
        public <U> CompletionStage<U> thenApplyAsync(java.util.function.Function<? super T, ? extends U> fn) {
            return delegate.thenApplyAsync(fn);
        }

        @Override
        public <U> CompletionStage<U> thenApplyAsync(
                java.util.function.Function<? super T, ? extends U> fn,
                java.util.concurrent.Executor executor) {
            return delegate.thenApplyAsync(fn, executor);
        }

        @Override
        public CompletionStage<Void> thenAccept(java.util.function.Consumer<? super T> action) {
            return delegate.thenAccept(action);
        }

        @Override
        public CompletionStage<Void> thenAcceptAsync(java.util.function.Consumer<? super T> action) {
            return delegate.thenAcceptAsync(action);
        }

        @Override
        public CompletionStage<Void> thenAcceptAsync(
                java.util.function.Consumer<? super T> action,
                java.util.concurrent.Executor executor) {
            return delegate.thenAcceptAsync(action, executor);
        }

        @Override
        public CompletionStage<Void> thenRun(Runnable action) {
            return delegate.thenRun(action);
        }

        @Override
        public CompletionStage<Void> thenRunAsync(Runnable action) {
            return delegate.thenRunAsync(action);
        }

        @Override
        public CompletionStage<Void> thenRunAsync(
                Runnable action, java.util.concurrent.Executor executor) {
            return delegate.thenRunAsync(action, executor);
        }

        @Override
        public <U, V> CompletionStage<V> thenCombine(
                CompletionStage<? extends U> other,
                java.util.function.BiFunction<? super T, ? super U, ? extends V> fn) {
            return delegate.thenCombine(other, fn);
        }

        @Override
        public <U, V> CompletionStage<V> thenCombineAsync(
                CompletionStage<? extends U> other,
                java.util.function.BiFunction<? super T, ? super U, ? extends V> fn) {
            return delegate.thenCombineAsync(other, fn);
        }

        @Override
        public <U, V> CompletionStage<V> thenCombineAsync(
                CompletionStage<? extends U> other,
                java.util.function.BiFunction<? super T, ? super U, ? extends V> fn,
                java.util.concurrent.Executor executor) {
            return delegate.thenCombineAsync(other, fn, executor);
        }

        @Override
        public <U> CompletionStage<Void> thenAcceptBoth(
                CompletionStage<? extends U> other,
                java.util.function.BiConsumer<? super T, ? super U> action) {
            return delegate.thenAcceptBoth(other, action);
        }

        @Override
        public <U> CompletionStage<Void> thenAcceptBothAsync(
                CompletionStage<? extends U> other,
                java.util.function.BiConsumer<? super T, ? super U> action) {
            return delegate.thenAcceptBothAsync(other, action);
        }

        @Override
        public <U> CompletionStage<Void> thenAcceptBothAsync(
                CompletionStage<? extends U> other,
                java.util.function.BiConsumer<? super T, ? super U> action,
                java.util.concurrent.Executor executor) {
            return delegate.thenAcceptBothAsync(other, action, executor);
        }

        @Override
        public CompletionStage<Void> runAfterBoth(CompletionStage<?> other, Runnable action) {
            return delegate.runAfterBoth(other, action);
        }

        @Override
        public CompletionStage<Void> runAfterBothAsync(CompletionStage<?> other, Runnable action) {
            return delegate.runAfterBothAsync(other, action);
        }

        @Override
        public CompletionStage<Void> runAfterBothAsync(
                CompletionStage<?> other,
                Runnable action,
                java.util.concurrent.Executor executor) {
            return delegate.runAfterBothAsync(other, action, executor);
        }

        @Override
        public <U> CompletionStage<U> applyToEither(
                CompletionStage<? extends T> other,
                java.util.function.Function<? super T, U> fn) {
            return delegate.applyToEither(other, fn);
        }

        @Override
        public <U> CompletionStage<U> applyToEitherAsync(
                CompletionStage<? extends T> other,
                java.util.function.Function<? super T, U> fn) {
            return delegate.applyToEitherAsync(other, fn);
        }

        @Override
        public <U> CompletionStage<U> applyToEitherAsync(
                CompletionStage<? extends T> other,
                java.util.function.Function<? super T, U> fn,
                java.util.concurrent.Executor executor) {
            return delegate.applyToEitherAsync(other, fn, executor);
        }

        @Override
        public CompletionStage<Void> acceptEither(
                CompletionStage<? extends T> other,
                java.util.function.Consumer<? super T> action) {
            return delegate.acceptEither(other, action);
        }

        @Override
        public CompletionStage<Void> acceptEitherAsync(
                CompletionStage<? extends T> other,
                java.util.function.Consumer<? super T> action) {
            return delegate.acceptEitherAsync(other, action);
        }

        @Override
        public CompletionStage<Void> acceptEitherAsync(
                CompletionStage<? extends T> other,
                java.util.function.Consumer<? super T> action,
                java.util.concurrent.Executor executor) {
            return delegate.acceptEitherAsync(other, action, executor);
        }

        @Override
        public CompletionStage<Void> runAfterEither(CompletionStage<?> other, Runnable action) {
            return delegate.runAfterEither(other, action);
        }

        @Override
        public CompletionStage<Void> runAfterEitherAsync(
                CompletionStage<?> other, Runnable action) {
            return delegate.runAfterEitherAsync(other, action);
        }

        @Override
        public CompletionStage<Void> runAfterEitherAsync(
                CompletionStage<?> other,
                Runnable action,
                java.util.concurrent.Executor executor) {
            return delegate.runAfterEitherAsync(other, action, executor);
        }

        @Override
        public <U> CompletionStage<U> thenCompose(
                java.util.function.Function<? super T, ? extends CompletionStage<U>> fn) {
            return delegate.thenCompose(fn);
        }

        @Override
        public <U> CompletionStage<U> thenComposeAsync(
                java.util.function.Function<? super T, ? extends CompletionStage<U>> fn) {
            return delegate.thenComposeAsync(fn);
        }

        @Override
        public <U> CompletionStage<U> thenComposeAsync(
                java.util.function.Function<? super T, ? extends CompletionStage<U>> fn,
                java.util.concurrent.Executor executor) {
            return delegate.thenComposeAsync(fn, executor);
        }

        @Override
        public <U> CompletionStage<U> handle(
                java.util.function.BiFunction<? super T, Throwable, ? extends U> fn) {
            return delegate.handle(fn);
        }

        @Override
        public <U> CompletionStage<U> handleAsync(
                java.util.function.BiFunction<? super T, Throwable, ? extends U> fn) {
            return delegate.handleAsync(fn);
        }

        @Override
        public <U> CompletionStage<U> handleAsync(
                java.util.function.BiFunction<? super T, Throwable, ? extends U> fn,
                java.util.concurrent.Executor executor) {
            return delegate.handleAsync(fn, executor);
        }

        @Override
        public CompletionStage<T> whenComplete(
                java.util.function.BiConsumer<? super T, ? super Throwable> action) {
            return delegate.whenComplete(action);
        }

        @Override
        public CompletionStage<T> whenCompleteAsync(
                java.util.function.BiConsumer<? super T, ? super Throwable> action) {
            return delegate.whenCompleteAsync(action);
        }

        @Override
        public CompletionStage<T> whenCompleteAsync(
                java.util.function.BiConsumer<? super T, ? super Throwable> action,
                java.util.concurrent.Executor executor) {
            return delegate.whenCompleteAsync(action, executor);
        }

        @Override
        public CompletionStage<T> exceptionally(
                java.util.function.Function<Throwable, ? extends T> fn) {
            return delegate.exceptionally(fn);
        }

        @Override
        public CompletableFuture<T> toCompletableFuture() {
            return delegate.toCompletableFuture();
        }
    }

    @FunctionalInterface
    private interface SubmitHook {
        TestRequestStage<PerfEchoReply> submit(int callIndex, CapturedRequest snapshot);
    }

    @FunctionalInterface
    private interface SendHook {
        CompletionStage<Void> send(CapturedRequest snapshot);
    }

    private static final class TestRequestStage<T> extends CompletableFuture<T>
            implements ZLinkRequestStage<T> {
        private final CompletableFuture<Void> admitted;

        TestRequestStage(CompletableFuture<Void> admitted, CompletableFuture<T> reply) {
            this.admitted = admitted;
            reply.whenComplete(
                    (value, error) -> {
                        if (error == null) complete(value);
                        else completeExceptionally(error);
                    });
        }

        @Override
        public CompletionStage<Void> admitted() {
            return admitted;
        }
    }

    private static final class FakeRouteClient implements ZLinkRouteClient {
        final List<CapturedRequest> captured = new CopyOnWriteArrayList<>();
        final List<Duration> capturedTimeouts = new CopyOnWriteArrayList<>();
        volatile SubmitHook onSubmit;
        volatile SendHook onSend;

        @Override
        public ZLinkSendCall sendToChannel(String channelName, Object message) {
            CapturedRequest snapshot = CapturedRequest.from((PerfEchoRequest) message);
            return () -> {
                SendHook hook = onSend;
                return hook == null ? CompletableFuture.completedFuture(null) : hook.send(snapshot);
            };
        }

        @Override
        public ZLinkRequestCall requestToChannel(String channelName, Object request) {
            // Mirror ZLinkChannelCalls: snapshot the mutable DTO before submit returns.
            CapturedRequest snapshot = CapturedRequest.from((PerfEchoRequest) request);
            int index = captured.size();
            captured.add(snapshot);
            return new ZLinkRequestCall() {
                @Override
                public ZLinkRequestCall timeout(Duration timeout) {
                    if (index > 0) {
                        capturedTimeouts.add(timeout);
                    }
                    return this;
                }

                @Override
                @SuppressWarnings("unchecked")
                public <TReply> ZLinkRequestStage<TReply> submit(Class<TReply> replyType) {
                    if (index == 0) {
                        return (ZLinkRequestStage<TReply>)
                                new TestRequestStage<>(
                                        CompletableFuture.completedFuture(null),
                                        CompletableFuture.completedFuture(
                                                replyFor(
                                                        snapshot,
                                                        snapshot.sequence,
                                                        snapshot.correlationId)));
                    }
                    return (ZLinkRequestStage<TReply>) onSubmit.submit(index, snapshot);
                }

                @Override
                public <TReply> CompletionStage<TReply> yield(Class<TReply> replyType) {
                    throw new UnsupportedOperationException();
                }
            };
        }

        @Override
        public ZLinkSendCall sendToNode(String meshName, RoutingId target, Object message) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkSpotSendCall sendToSpot(String spotId, Object message) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkRequestCall requestToNode(String meshName, RoutingId target, Object request) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkSpotRequestCall requestToSpot(String spotId, Object request) {
            throw new UnsupportedOperationException();
        }
    }
}
