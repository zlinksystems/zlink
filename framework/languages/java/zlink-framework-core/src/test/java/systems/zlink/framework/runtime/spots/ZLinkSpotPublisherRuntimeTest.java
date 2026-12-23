package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.execution.ZLinkExecutionLanePolicy;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics;
import systems.zlink.framework.runtime.messaging.ZLinkApplicationMetadata;
import systems.zlink.framework.runtime.messaging.ZLinkStringMessageSerializer;

import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

final class ZLinkSpotPublisherRuntimeTest {
    @Test
    void closeRejectsDroppedPublishAndPreventsNotYetStartedWorker() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var calls = new AtomicInteger();
        var worker =
                new java.util.concurrent.ThreadPoolExecutor(
                        1,
                        1,
                        0,
                        TimeUnit.MILLISECONDS,
                        new java.util.concurrent.LinkedBlockingQueue<Runnable>()) {
                    @Override
                    protected void beforeExecute(Thread thread, Runnable task) {
                        entered.countDown();
                        awaitUninterruptibly(release);
                    }
                };
        var runtime = runtime(calls::incrementAndGet, 1, worker);
        try {
            var held = submit(runtime, "not-started");
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            var dropped = submit(runtime, "dropped");
            assertFalse(dropped.isDone());
            runtime.close();
            assertEquals(5, dropped.get(3, TimeUnit.SECONDS).status());
            release.countDown();
            assertEquals(5, held.get(3, TimeUnit.SECONDS).status());
            assertEquals(0, calls.get());
        } finally {
            release.countDown();
            runtime.close();
            worker.shutdownNow();
        }
    }

    @Test
    void handoffAdmitsBeforeItsTargetProcessingCompletes() throws Exception {
        var firstStarted = new CountDownLatch(1);
        var secondStarted = new CountDownLatch(1);
        var releaseFirst = new CountDownLatch(1);
        var releaseSecond = new CountDownLatch(1);
        var calls = new AtomicInteger();
        var runtime =
                runtime(
                        () -> {
                            if (calls.incrementAndGet() == 1) {
                                firstStarted.countDown();
                                await(releaseFirst);
                            } else {
                                secondStarted.countDown();
                                await(releaseSecond);
                            }
                        },
                        1);
        try {
            submit(runtime, "first");
            assertTrue(firstStarted.await(3, TimeUnit.SECONDS));
            var second =
                    runtime.call(
                                    "mesh",
                                    "channel",
                                    "topic",
                                    Message.from(new byte[] {2}),
                                    Optional.empty())
                            .submit()
                            .toCompletableFuture();
            assertFalse(second.isDone());
            releaseFirst.countDown();
            assertTrue(secondStarted.await(3, TimeUnit.SECONDS));
            second.get(3, TimeUnit.SECONDS);
            assertFalse(second.cancel(false));
        } finally {
            releaseFirst.countDown();
            releaseSecond.countDown();
            runtime.close();
        }
    }

    @Test
    void publicCancellationBeforeAdmissionDoesNotStartTargetProcessing() throws Exception {
        var started = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var calls = new AtomicInteger();
        var runtime =
                runtime(
                        () -> {
                            calls.incrementAndGet();
                            started.countDown();
                            await(release);
                        },
                        1);
        try {
            submit(runtime, "first");
            assertTrue(started.await(3, TimeUnit.SECONDS));
            var second =
                    runtime.call(
                                    "mesh",
                                    "channel",
                                    "topic",
                                    Message.from(new byte[] {2}),
                                    Optional.empty())
                            .submit()
                            .toCompletableFuture();
            assertFalse(second.isDone());
            assertTrue(second.cancel(false));
            release.countDown();
        } finally {
            release.countDown();
            runtime.close();
        }
        assertEquals(1, calls.get());
    }

    @Test
    void privateAdmissionCancellationHasOneWinnerAcrossRepeatedCallers() throws Exception {
        var started = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var calls = new AtomicInteger();
        var runtime =
                runtime(
                        () -> {
                            calls.incrementAndGet();
                            started.countDown();
                            await(release);
                        },
                        1);
        try {
            submit(runtime, "first");
            assertTrue(started.await(3, TimeUnit.SECONDS));
            var queued = submit(runtime, "queued");
            var race = new CountDownLatch(1);
            var first =
                    CompletableFuture.supplyAsync(
                            () -> {
                                await(race);
                                return queued.cancel(false);
                            });
            var second =
                    CompletableFuture.supplyAsync(
                            () -> {
                                await(race);
                                return queued.cancel(false);
                            });
            race.countDown();
            assertEquals(
                    1,
                    (first.get(3, TimeUnit.SECONDS) ? 1 : 0)
                            + (second.get(3, TimeUnit.SECONDS) ? 1 : 0));
            assertFalse(queued.cancel(false));
            release.countDown();
        } finally {
            release.countDown();
            runtime.close();
        }
        assertEquals(1, calls.get());
    }

    @Test
    void manualPublicCompletionDoesNotCompleteThePrivateAdmissionOwner() throws Exception {
        var started = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var secondStarted = new CountDownLatch(1);
        var calls = new AtomicInteger();
        var runtime =
                runtime(
                        () -> {
                            if (calls.incrementAndGet() == 1) {
                                started.countDown();
                                await(release);
                            } else secondStarted.countDown();
                        },
                        1);
        try {
            submit(runtime, "first");
            assertTrue(started.await(3, TimeUnit.SECONDS));
            var second =
                    runtime.call(
                                    "mesh",
                                    "channel",
                                    "topic",
                                    Message.from(new byte[] {2}),
                                    Optional.empty())
                            .submit()
                            .toCompletableFuture();
            assertTrue(second.complete(null));
            release.countDown();
            assertTrue(secondStarted.await(3, TimeUnit.SECONDS));
        } finally {
            release.countDown();
            runtime.close();
        }
        assertEquals(2, calls.get());
    }

    @Test
    void publishContinuationRetainsSubmittingSerialTurn() throws Exception {
        CountDownLatch firstCoreStarted = new CountDownLatch(1);
        CountDownLatch releaseFirstCore = new CountDownLatch(1);
        CountDownLatch secondSubmitted = new CountDownLatch(1);
        AtomicInteger coreCalls = new AtomicInteger();
        AtomicBoolean secondWasPending = new AtomicBoolean();
        AtomicBoolean continuationIsCurrent = new AtomicBoolean();
        ZLinkSpotPublisherRuntime runtime =
                runtime(
                        () -> {
                            if (coreCalls.incrementAndGet() == 1) {
                                firstCoreStarted.countDown();
                                await(releaseFirstCore);
                            }
                        },
                        1);
        ZLinkSerialExecutionQueue queue =
                new ZLinkSerialExecutionQueue(Runnable::run, ZLinkExecutionLanePolicy.spot());
        try (runtime) {
            runtime.publish("mesh", "channel", "topic", "occupied").submit();
            assertTrue(firstCoreStarted.await(1, TimeUnit.SECONDS));

            CompletionStage<Void> dispatch =
                    queue.enqueue(
                            () -> {
                                CompletionStage<Void> publish =
                                        runtime.publish("mesh", "channel", "topic", "payload")
                                                .submit();
                                secondWasPending.set(!publish.toCompletableFuture().isDone());
                                secondSubmitted.countDown();
                                return publish.thenRun(
                                        () -> continuationIsCurrent.set(queue.isCurrent()));
                            },
                            null);

            assertTrue(secondSubmitted.await(1, TimeUnit.SECONDS));
            assertTrue(secondWasPending.get());
            releaseFirstCore.countDown();

            dispatch.toCompletableFuture().get(3, TimeUnit.SECONDS);

            assertTrue(continuationIsCurrent.get());
        } finally {
            releaseFirstCore.countDown();
            queue.close();
        }
    }

    @Test
    void committedPublishCompletesNormallyWithoutPublishMonitoring() throws Exception {
        AtomicInteger coreCalls = new AtomicInteger();
        AtomicInteger publishMetrics = new AtomicInteger();
        ZLinkSpotPublisherRuntime runtime = runtime(coreCalls::incrementAndGet);
        try (runtime;
                AutoCloseable ignored =
                        ZLinkRuntimeMetrics.install(
                                new systems.zlink.framework.runtime.internal.metrics
                                        .ZLinkRuntimeMetrics.Sink() {
                                    @Override
                                    public void add(
                                            String name, long delta, Map<String, String> tags) {
                                        if (name.contains("multicast")
                                                || name.equals("zlink.fanout.published")) {
                                            publishMetrics.incrementAndGet();
                                        }
                                    }
                                })) {
            ZLinkOneWayPublishAdmission result = submit(runtime, "partial").join();

            assertEquals(0, result.status());
            assertEquals(0, publishMetrics.get());
            assertTrue(awaitCount(coreCalls, 1));
            assertEquals(1, coreCalls.get());
        }
    }

    @Test
    void targetSubmissionFailureAfterStartRemainsSuccessful() {
        ZLinkSpotPublisherRuntime runtime =
                runtime(
                        () -> {
                            throw new ZlinkSubmitException(SubmitResult.NOT_CONNECTED);
                        });
        try (runtime) {
            ZLinkOneWayPublishAdmission result = submit(runtime, "unreachable").join();

            assertEquals(0, result.status());
        }
    }

    @Test
    void noSubscriberAfterStartCompletesNormally() throws Exception {
        AtomicInteger coreCalls = new AtomicInteger();
        ZLinkSpotPublisherRuntime runtime =
                runtime(
                        () -> {
                            coreCalls.incrementAndGet();
                            throw new ZlinkSubmitException(SubmitResult.NOT_FOUND);
                        });
        try (runtime) {
            ZLinkOneWayPublishAdmission result = submit(runtime, "missing").join();

            assertEquals(0, result.status());
            assertTrue(awaitCount(coreCalls, 1));
            assertEquals(1, coreCalls.get());
        }
    }

    @Test
    void cancellationAfterCommitDoesNotReplaceTheCorePublishResult() throws Exception {
        CountDownLatch committed = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger coreCalls = new AtomicInteger();
        ZLinkSpotPublisherRuntime runtime =
                runtime(
                        () -> {
                            coreCalls.incrementAndGet();
                            committed.countDown();
                            await(release);
                        });
        try (runtime) {
            CompletableFuture<ZLinkOneWayPublishAdmission> result = submit(runtime, "committed");
            assertTrue(committed.await(1, TimeUnit.SECONDS));

            assertFalse(result.cancel(false));
            assertTrue(result.isDone());
            assertEquals(0, result.join().status());
            release.countDown();

            assertEquals(1, coreCalls.get());
        } finally {
            release.countDown();
        }
    }

    @Test
    void shutdownAfterCommitDoesNotReplaceTheCorePublishResult() throws Exception {
        CountDownLatch committed = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger coreCalls = new AtomicInteger();
        ZLinkSpotPublisherRuntime runtime =
                runtime(
                        () -> {
                            coreCalls.incrementAndGet();
                            committed.countDown();
                            awaitUninterruptibly(release);
                        });
        try {
            CompletableFuture<ZLinkOneWayPublishAdmission> result = submit(runtime, "committed");
            assertTrue(committed.await(1, TimeUnit.SECONDS));
            assertTrue(result.isDone());
            assertEquals(0, result.join().status());

            runtime.close();
            release.countDown();

            assertEquals(1, coreCalls.get());
        } finally {
            release.countDown();
            runtime.close();
        }
    }

    @Test
    void boundedExecutorHandoffWaitsForWorkerCapacity() throws Exception {
        int workerCount = Math.max(2, Runtime.getRuntime().availableProcessors());
        CountDownLatch started = new CountDownLatch(workerCount);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger coreCalls = new AtomicInteger();
        CountDownLatch everyPublishStarted = new CountDownLatch(1);
        ZLinkSpotPublisherRuntime runtime =
                runtime(
                        () -> {
                            if (coreCalls.incrementAndGet() == workerCount + 3) {
                                everyPublishStarted.countDown();
                            }
                            started.countDown();
                            await(release);
                        });
        List<CompletableFuture<ZLinkOneWayPublishAdmission>> committed = new ArrayList<>();
        try (runtime) {
            for (int index = 0; index < workerCount; index++) {
                committed.add(submit(runtime, "held-" + index));
            }
            assertTrue(started.await(2, TimeUnit.SECONDS));

            CompletableFuture<ZLinkOneWayPublishAdmission> queued = submit(runtime, "queued");
            CompletableFuture<ZLinkOneWayPublishAdmission> next = submit(runtime, "next");
            assertFalse(queued.isDone());
            assertFalse(next.isDone());
            assertEquals(workerCount, coreCalls.get());
            release.countDown();
            committed.forEach(CompletableFuture::join);
            assertEquals(0, queued.join().status());
            assertEquals(0, next.get(2, TimeUnit.SECONDS).status());
            assertEquals(0, submit(runtime, "recovered").get(2, TimeUnit.SECONDS).status());
            assertTrue(everyPublishStarted.await(2, TimeUnit.SECONDS));
            assertEquals(workerCount + 3, coreCalls.get());
        } finally {
            release.countDown();
        }
    }

    @Test
    void closedRuntimeRejectsNewPublishAsShutdownWithoutCoreCall() {
        AtomicInteger coreCalls = new AtomicInteger();
        ZLinkSpotPublisherRuntime runtime =
                runtime(
                        () -> {
                            coreCalls.incrementAndGet();
                        });
        runtime.close();

        ZLinkOneWayPublishAdmission result = submit(runtime, "after-close").join();

        assertEquals(5, result.status());
        assertEquals(0, coreCalls.get());
    }

    private static CompletableFuture<ZLinkOneWayPublishAdmission> submit(
            ZLinkSpotPublisherRuntime runtime, String payload) {
        return runtime.submitAsync(
                        "mesh",
                        "channel",
                        "topic",
                        Message.from(payload.getBytes(StandardCharsets.UTF_8)),
                        Optional.empty(),
                        ZLinkApplicationMetadata.empty())
                .toCompletableFuture();
    }

    private static ZLinkSpotPublisherRuntime runtime(Runnable publish) {
        return runtime(publish, Math.max(2, Runtime.getRuntime().availableProcessors()));
    }

    private static ZLinkSpotPublisherRuntime runtime(Runnable publish, int parallelism) {
        return runtime(publish, parallelism, null);
    }

    private static ZLinkSpotPublisherRuntime runtime(
            Runnable publish,
            int parallelism,
            java.util.concurrent.ThreadPoolExecutor multicastExecutor) {

        ZLinkStringMessageSerializer serializer = new ZLinkStringMessageSerializer();
        ZLinkSpotPublisherRuntime runtime =
                new ZLinkSpotPublisherRuntime(
                        serializer,
                        new ZLinkSpotRouteMessages(serializer),
                        parallelism,
                        ignored ->
                                systems.zlink.framework.runtime.channels
                                        .ZLinkChannelContentTypeFrame.DEFAULT_CONTENT_TYPE,
                        null,
                        multicastExecutor);
        AtomicInteger proxyClose = new AtomicInteger();
        ZLinkInternalSpotNode node =
                (ZLinkInternalSpotNode)
                        Proxy.newProxyInstance(
                                ZLinkInternalSpotNode.class.getClassLoader(),
                                new Class<?>[] {ZLinkInternalSpotNode.class},
                                (ignored, method, arguments) ->
                                        switch (method.getName()) {
                                            case "publish" -> {
                                                publish.run();
                                                yield null;
                                            }
                                            case "name" -> "publisher-node";
                                            case "close" -> {
                                                proxyClose.incrementAndGet();
                                                yield null;
                                            }
                                            default -> defaultValue(method.getReturnType());
                                        });
        runtime.register("mesh", node);
        return runtime;
    }

    private static Object defaultValue(Class<?> type) {
        if (!type.isPrimitive()) {
            return null;
        }
        if (type == boolean.class) {
            return false;
        }
        if (type == char.class) {
            return '\0';
        }
        return 0;
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new AssertionError(error);
        }
    }

    private static void awaitUninterruptibly(CountDownLatch latch) {
        boolean interrupted = false;
        while (true) {
            try {
                latch.await();
                break;
            } catch (InterruptedException ignored) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private static boolean awaitCount(AtomicInteger value, int expected)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (value.get() != expected && System.nanoTime() < deadline) {
            Thread.sleep(1);
        }
        return value.get() == expected;
    }
}
