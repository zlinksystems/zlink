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
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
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
    void defaultWorkerCountMatchesS1BudgetHalfWithMinimumTwo() {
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
        var store = new ZLinkInMemoryLocationStore();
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
        try {
            var expectedFailure = new IllegalStateException("execute failure");
            var seenOnSuccess = new CompletableFuture<Boolean>();
            dispatcher.executeTask(
                    () ->
                            seenOnSuccess.complete(
                                    ZLinkServiceCompletionDispatcher.isCurrentCompletion()));
            assertTrue(seenOnSuccess.get(5, TimeUnit.SECONDS));

            dispatcher.executeTask(
                    () -> {
                        assertTrue(ZLinkServiceCompletionDispatcher.isCurrentCompletion());
                        throw expectedFailure;
                    });
            assertSame(expectedFailure, logged.get(5, TimeUnit.SECONDS));

            // Next task still runs and sees clean isCurrentCompletion state.
            var afterFailure = new CompletableFuture<Boolean>();
            dispatcher.executeTask(
                    () ->
                            afterFailure.complete(
                                    ZLinkServiceCompletionDispatcher.isCurrentCompletion()));
            assertTrue(afterFailure.get(5, TimeUnit.SECONDS));
        } finally {
            logger.removeHandler(listener);
            assertTrue(dispatcher.shutdownAndAwait(5, TimeUnit.SECONDS));
        }
        assertFalse(ZLinkServiceCompletionDispatcher.isCurrentCompletion());
    }

    @Test
    void shutdownDrainsAllAcceptedCompletionsWithoutLoss() throws Exception {
        var dispatcher = new ZLinkServiceCompletionDispatcher(2, false);
        int totalTasks = 64;
        var completed = new AtomicInteger();
        var gate = new CountDownLatch(1);
        var startedFirst = new CountDownLatch(1);

        dispatcher.executeTask(
                () -> {
                    startedFirst.countDown();
                    awaitLatch(gate);
                    completed.incrementAndGet();
                });
        assertTrue(startedFirst.await(5, TimeUnit.SECONDS));

        for (int i = 1; i < totalTasks; i++) {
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

        // Release the gate from another thread shortly after shutdown starts so queued items drain.
        var releaser =
                new Thread(
                        () -> {
                            try {
                                Thread.sleep(50);
                            } catch (InterruptedException ignored) {
                                Thread.currentThread().interrupt();
                            }
                            gate.countDown();
                        });
        releaser.start();

        assertTrue(dispatcher.shutdownAndAwait(5, TimeUnit.SECONDS));
        releaser.join(5_000);
        assertEquals(totalTasks, completed.get());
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
