package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.channels.ZLinkRequestHandler;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

final class ZLinkServiceCompletionDispatcherTest {
    public record EchoReq(String text) {}

    public record EchoRes(String text) {}

    public static final class EchoHandler implements ZLinkRequestHandler<EchoReq, EchoRes> {
        @Override
        public CompletionStage<EchoRes> handle(EchoReq request, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture(new EchoRes("echo:" + request.text()));
        }
    }

    @Test
    void defaultWorkerCountAllocatesHalfOfBudgetWithMinimumTwo() {
        // Matches C++ available_processor_count.hpp: half of max(2, cpus - 4), minimum 2.
        assertEquals(2, ZLinkServiceCompletionDispatcher.defaultWorkerCount(1));
        assertEquals(2, ZLinkServiceCompletionDispatcher.defaultWorkerCount(4));
        assertEquals(2, ZLinkServiceCompletionDispatcher.defaultWorkerCount(8));
        assertEquals(6, ZLinkServiceCompletionDispatcher.defaultWorkerCount(16));
        assertEquals(14, ZLinkServiceCompletionDispatcher.defaultWorkerCount(32));
        assertEquals(
                ZLinkServiceCompletionDispatcher.defaultWorkerCount(
                        Runtime.getRuntime().availableProcessors()),
                ZLinkServiceCompletionDispatcher.INSTANCE.workerCount());
    }

    @Test
    void blockedCallbackLeavesOtherCompletionsProgressingAndShowsEightCoreDifference()
            throws Exception {
        // New 8-core default (2 workers): 1 blocked callback still lets other completions proceed;
        // 2 concurrently blocked callbacks occupy all workers until one unblocks.
        assertConcurrentBlockingBoundary(ZLinkServiceCompletionDispatcher.defaultWorkerCount(8), 2);
        // Previous 8-core default (8 workers): up to 7 concurrently blocked callbacks still let
        // other completions proceed; 8 concurrently blocked callbacks occupy all workers.
        assertConcurrentBlockingBoundary(8, 8);
    }

    @Test
    void blockedRequestCompletionCallbackDoesNotStallOtherRequestsAndReceives() throws Exception {
        var store = new ZLinkInMemoryLocationRepository();
        var serverOpts = new DefaultZLinkFrameworkOptions();
        serverOpts.addLocationStore(store);
        serverOpts
                .addClientServerChannel("completion-progress")
                .server()
                .setBindHost("127.0.0.1")
                .listen()
                .addRequestHandler(EchoHandler.class, EchoReq.class, EchoRes.class);

        try (ZLinkFrameworkRuntime server =
                ZLinkFrameworkRuntimeTestAccess.start(
                        serverOpts, new ZLinkJavaBackendAdapterFactory())) {
            String endpoint =
                    server.listenerStatus(ZLinkListenerKind.CLIENT_SERVER, "completion-progress")
                            .endpoint();

            var clientOpts = new DefaultZLinkFrameworkOptions();
            clientOpts.addLocationStore(store);
            clientOpts.addClientServerChannel("completion-progress").client().connect(endpoint);

            try (ZLinkFrameworkRuntime client =
                    ZLinkFrameworkRuntimeTestAccess.start(
                            clientOpts, new ZLinkJavaBackendAdapterFactory())) {
                var blockedEntered = new CountDownLatch(1);
                var releaseBlocker = new CountDownLatch(1);
                try {
                    CompletionStage<EchoRes> first =
                            client.client()
                                    .requestToChannel("completion-progress", new EchoReq("first"))
                                    .timeout(Duration.ofSeconds(10))
                                    .submit(EchoRes.class)
                                    .whenComplete(
                                            (reply, error) -> {
                                                blockedEntered.countDown();
                                                awaitLatch(releaseBlocker);
                                            });
                    assertTrue(
                            blockedEntered.await(10, TimeUnit.SECONDS),
                            "first completion callback should enter the completion pool");

                    var sawCompletionContext = new AtomicBoolean();
                    EchoRes secondReply =
                            client.client()
                                    .requestToChannel("completion-progress", new EchoReq("second"))
                                    .timeout(Duration.ofSeconds(10))
                                    .submit(EchoRes.class)
                                    .whenComplete(
                                            (reply, error) ->
                                                    sawCompletionContext.set(
                                                            ZLinkServiceCompletionDispatcher
                                                                    .isCurrentCompletion()))
                                    .toCompletableFuture()
                                    .get(10, TimeUnit.SECONDS);
                    assertEquals("echo:second", secondReply.text());
                    assertTrue(sawCompletionContext.get());

                    releaseBlocker.countDown();
                    EchoRes firstReply = first.toCompletableFuture().get(10, TimeUnit.SECONDS);
                    assertEquals("echo:first", firstReply.text());
                } finally {
                    releaseBlocker.countDown();
                }
            }
        }
    }

    private static void assertConcurrentBlockingBoundary(int workerCount, int expectedBoundary)
            throws Exception {
        assertEquals(expectedBoundary, workerCount);
        var dispatcher = new ZLinkServiceCompletionDispatcher(workerCount, false);
        var releaseFirstBatch = new CountDownLatch(1);
        var releaseFinalBlocker = new CountDownLatch(1);
        try {
            int nonSaturatingCount = workerCount - 1;
            var entered = new CountDownLatch(nonSaturatingCount);
            for (int i = 0; i < nonSaturatingCount; i++) {
                dispatcher.executeTask(
                        () -> {
                            entered.countDown();
                            awaitLatch(releaseFirstBatch);
                        });
            }
            assertTrue(
                    entered.await(5, TimeUnit.SECONDS),
                    "expected " + nonSaturatingCount + " blocked callbacks to start");

            // While (workerCount - 1) callbacks are blocked, another completion still runs.
            var progressed = new CompletableFuture<Boolean>();
            dispatcher.executeTask(
                    () ->
                            progressed.complete(
                                    ZLinkServiceCompletionDispatcher.isCurrentCompletion()));
            assertTrue(progressed.get(5, TimeUnit.SECONDS));

            // Blocking the remaining worker saturates the pool; the next completion waits until
            // a blocker releases.
            var finalBlockerEntered = new CountDownLatch(1);
            dispatcher.executeTask(
                    () -> {
                        finalBlockerEntered.countDown();
                        awaitLatch(releaseFinalBlocker);
                    });
            assertTrue(finalBlockerEntered.await(5, TimeUnit.SECONDS));

            var queuedWhileSaturated = new CompletableFuture<Void>();
            dispatcher.executeTask(() -> queuedWhileSaturated.complete(null));
            assertFalse(
                    queuedWhileSaturated.isDone(),
                    "expected completion to wait when all " + workerCount + " workers are blocked");

            releaseFinalBlocker.countDown();
            queuedWhileSaturated.get(5, TimeUnit.SECONDS);
        } finally {
            releaseFinalBlocker.countDown();
            releaseFirstBatch.countDown();
            assertTrue(dispatcher.shutdownAndAwait(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void executeSetsAndRestoresIsCurrentCompletionOnSuccessAndFailure() throws Exception {
        assertFalse(ZLinkServiceCompletionDispatcher.isCurrentCompletion());
        var dispatcher = new ZLinkServiceCompletionDispatcher(2, false);
        Logger logger = Logger.getLogger(ZLinkServiceCompletionDispatcher.class.getName());
        var logged = new CompletableFuture<Throwable>();
        Handler listener =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        if (record.getThrown() != null) {
                            logged.complete(record.getThrown());
                        }
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        logger.addHandler(listener);
        var blockerEntered = new CountDownLatch(1);
        var releaseBlocker = new CountDownLatch(1);
        try {
            // Pin one of the two workers so every subsequent task and raw probe runs on the same
            // worker thread and observes whether inCompletion was restored between turns.
            dispatcher.executeTask(
                    () -> {
                        blockerEntered.countDown();
                        awaitLatch(releaseBlocker);
                    });
            assertTrue(blockerEntered.await(5, TimeUnit.SECONDS));

            var workerThread = new AtomicReference<Thread>();
            var seenOnSuccess = new CompletableFuture<Boolean>();
            dispatcher.executeTask(
                    () -> {
                        workerThread.set(Thread.currentThread());
                        seenOnSuccess.complete(
                                ZLinkServiceCompletionDispatcher.isCurrentCompletion());
                    });
            assertTrue(seenOnSuccess.get(5, TimeUnit.SECONDS));

            var afterSuccess = new CompletableFuture<Boolean>();
            dispatcher.executeRawForTest(
                    () -> {
                        assertSame(workerThread.get(), Thread.currentThread());
                        afterSuccess.complete(
                                ZLinkServiceCompletionDispatcher.isCurrentCompletion());
                    });
            assertFalse(
                    afterSuccess.get(5, TimeUnit.SECONDS),
                    "isCurrentCompletion must be restored to false after a normal task");

            var expectedFailure = new IllegalStateException("execute failure");
            dispatcher.executeTask(
                    () -> {
                        assertSame(workerThread.get(), Thread.currentThread());
                        assertTrue(ZLinkServiceCompletionDispatcher.isCurrentCompletion());
                        throw expectedFailure;
                    });
            assertSame(expectedFailure, logged.get(5, TimeUnit.SECONDS));

            var afterFailure = new CompletableFuture<Boolean>();
            dispatcher.executeRawForTest(
                    () -> {
                        assertSame(workerThread.get(), Thread.currentThread());
                        afterFailure.complete(
                                ZLinkServiceCompletionDispatcher.isCurrentCompletion());
                    });
            assertFalse(
                    afterFailure.get(5, TimeUnit.SECONDS),
                    "isCurrentCompletion must be restored to false after a failing task");
        } finally {
            releaseBlocker.countDown();
            logger.removeHandler(listener);
            assertTrue(dispatcher.shutdownAndAwait(5, TimeUnit.SECONDS));
        }
        assertFalse(ZLinkServiceCompletionDispatcher.isCurrentCompletion());
    }

    @Test
    void executeForwardsLoggingFailureToUncaughtExceptionHandler() throws Exception {
        var uncaught = new CompletableFuture<Throwable>();
        var taskFailure = new IllegalStateException("task failure");
        var loggingFailure = new RuntimeException("logging failure");
        Logger throwingLogger =
                new Logger("test.completion.throwing", null) {
                    @Override
                    public boolean isLoggable(java.util.logging.Level level) {
                        throw loggingFailure;
                    }
                };
        var dispatcher =
                new ZLinkServiceCompletionDispatcher(
                        2, false, (thread, error) -> uncaught.complete(error), throwingLogger);
        try {
            dispatcher.executeTask(
                    () -> {
                        throw taskFailure;
                    });
            assertSame(loggingFailure, uncaught.get(5, TimeUnit.SECONDS));
        } finally {
            assertTrue(dispatcher.shutdownAndAwait(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void shutdownDrainsAllAcceptedCompletionsWithoutLoss() throws Exception {
        int workers = 2;
        var dispatcher = new ZLinkServiceCompletionDispatcher(workers, false);
        int totalTasks = 64;
        var completed = new AtomicInteger();
        var gate = new CountDownLatch(1);
        var startedBoth = new CountDownLatch(workers);

        try {
            for (int i = 0; i < workers; i++) {
                dispatcher.executeTask(
                        () -> {
                            startedBoth.countDown();
                            awaitLatch(gate);
                            completed.incrementAndGet();
                        });
            }
            assertTrue(startedBoth.await(5, TimeUnit.SECONDS));

            for (int i = workers; i < totalTasks; i++) {
                if ((i & 1) == 0) {
                    dispatcher.executeTask(completed::incrementAndGet);
                } else {
                    var item =
                            new ZLinkServiceCompletionDispatcher.WorkItem() {
                                @Override
                                void dispatch() {
                                    completed.incrementAndGet();
                                }
                            };
                    dispatcher.register(item);
                    dispatcher.post(item);
                }
            }

            dispatcher.initiateShutdown();
            assertTrue(dispatcher.isShutdown());
            assertEquals(0, completed.get());

            gate.countDown();
            assertTrue(dispatcher.shutdownAndAwait(5, TimeUnit.SECONDS));
            assertEquals(totalTasks, completed.get());
        } finally {
            gate.countDown();
        }
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(10, TimeUnit.SECONDS)) {
                throw new AssertionError("latch await timed out");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError(interrupted);
        }
    }
}
