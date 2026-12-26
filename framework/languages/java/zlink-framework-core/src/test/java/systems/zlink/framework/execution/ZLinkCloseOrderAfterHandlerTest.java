package systems.zlink.framework.execution;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

final class ZLinkCloseOrderAfterHandlerTest {
    private static final long WAIT_SECONDS = 5;

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void closeTransitionWaitsForYieldedHandlerContinuation(boolean sharedGate) throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        ZLinkSerialExecutionQueue queue =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        if (sharedGate) {
            new ZLinkSerialExecutionQueue.SharedSpotGate(queue);
        }
        try {
            List<String> events = new CopyOnWriteArrayList<>();
            CompletableFuture<Void> handlerStarted = new CompletableFuture<>();
            CompletableFuture<Void> asyncWork = new CompletableFuture<>();
            CompletableFuture<Void> closeStarted = new CompletableFuture<>();
            AtomicBoolean committed = new AtomicBoolean();

            var handler =
                    queue.enqueue(
                                    () -> {
                                        events.add("handler-start");
                                        handlerStarted.complete(null);
                                        return ZLinkSerialExecutionQueue.yieldCurrent(asyncWork)
                                                .thenRun(() -> events.add("handler-end"));
                                    },
                                    null)
                            .toCompletableFuture();
            handlerStarted.get(WAIT_SECONDS, TimeUnit.SECONDS);
            // Wait until the yielded turn has released the worker thread.
            executor.submit(() -> {}).get(WAIT_SECONDS, TimeUnit.SECONDS);

            var close =
                    queue.enqueueCloseTransition(
                                    () -> {
                                        events.add("close-start");
                                        closeStarted.complete(null);
                                        committed.set(true);
                                        return queue.commitLifecycleTransition();
                                    },
                                    ignored -> CompletableFuture.completedFuture(null),
                                    committed::get,
                                    ignored -> false)
                            .toCompletableFuture();
            executor.submit(() -> {}).get(WAIT_SECONDS, TimeUnit.SECONDS);

            assertFalse(
                    closeStarted.isDone(),
                    "Close must not start while a handler is yielded on async work");

            asyncWork.complete(null);
            handler.get(WAIT_SECONDS, TimeUnit.SECONDS);
            close.get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertEquals(List.of("handler-start", "handler-end", "close-start"), events);
        } finally {
            queue.close();
            executor.shutdownNow();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void closeTransitionWaitsAcrossMultipleYields(boolean sharedGate) throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        ZLinkSerialExecutionQueue queue =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        if (sharedGate) {
            new ZLinkSerialExecutionQueue.SharedSpotGate(queue);
        }
        try {
            List<String> events = new CopyOnWriteArrayList<>();
            CompletableFuture<Void> handlerStarted = new CompletableFuture<>();
            CompletableFuture<Void> firstAsync = new CompletableFuture<>();
            CompletableFuture<Void> firstResumed = new CompletableFuture<>();
            CompletableFuture<Void> secondAsync = new CompletableFuture<>();
            CompletableFuture<Void> closeStarted = new CompletableFuture<>();
            AtomicBoolean committed = new AtomicBoolean();

            var handler =
                    queue.enqueue(
                                    () -> {
                                        events.add("handler-start");
                                        handlerStarted.complete(null);
                                        return ZLinkSerialExecutionQueue.yieldCurrent(firstAsync)
                                                .thenCompose(
                                                        ignored -> {
                                                            events.add("after-first-yield");
                                                            firstResumed.complete(null);
                                                            return ZLinkSerialExecutionQueue
                                                                    .yieldCurrent(secondAsync);
                                                        })
                                                .thenRun(() -> events.add("handler-end"));
                                    },
                                    null)
                            .toCompletableFuture();
            handlerStarted.get(WAIT_SECONDS, TimeUnit.SECONDS);
            executor.submit(() -> {}).get(WAIT_SECONDS, TimeUnit.SECONDS);

            var close =
                    queue.enqueueCloseTransition(
                                    () -> {
                                        events.add("close-start");
                                        closeStarted.complete(null);
                                        committed.set(true);
                                        return queue.commitLifecycleTransition();
                                    },
                                    ignored -> CompletableFuture.completedFuture(null),
                                    committed::get,
                                    ignored -> false)
                            .toCompletableFuture();
            executor.submit(() -> {}).get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertFalse(closeStarted.isDone(), "Close must wait during the first yield");

            firstAsync.complete(null);
            firstResumed.get(WAIT_SECONDS, TimeUnit.SECONDS);
            executor.submit(() -> {}).get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertFalse(closeStarted.isDone(), "Close must wait during the second yield");

            secondAsync.complete(null);
            handler.get(WAIT_SECONDS, TimeUnit.SECONDS);
            close.get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertEquals(
                    List.of("handler-start", "after-first-yield", "handler-end", "close-start"),
                    events);
        } finally {
            queue.close();
            executor.shutdownNow();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void closeTransitionWaitsForAllYieldedHandlers(boolean sharedGate) throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        ZLinkSerialExecutionQueue queue =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        if (sharedGate) {
            new ZLinkSerialExecutionQueue.SharedSpotGate(queue);
        }
        try {
            List<String> events = new CopyOnWriteArrayList<>();
            CompletableFuture<Void> firstStarted = new CompletableFuture<>();
            CompletableFuture<Void> secondStarted = new CompletableFuture<>();
            CompletableFuture<Void> firstAsync = new CompletableFuture<>();
            CompletableFuture<Void> secondAsync = new CompletableFuture<>();
            CompletableFuture<Void> closeStarted = new CompletableFuture<>();
            AtomicBoolean committed = new AtomicBoolean();

            var first =
                    queue.enqueue(
                                    () -> {
                                        events.add("h1-start");
                                        firstStarted.complete(null);
                                        return ZLinkSerialExecutionQueue.yieldCurrent(firstAsync)
                                                .thenRun(() -> events.add("h1-end"));
                                    },
                                    null)
                            .toCompletableFuture();
            firstStarted.get(WAIT_SECONDS, TimeUnit.SECONDS);
            executor.submit(() -> {}).get(WAIT_SECONDS, TimeUnit.SECONDS);

            var second =
                    queue.enqueue(
                                    () -> {
                                        events.add("h2-start");
                                        secondStarted.complete(null);
                                        return ZLinkSerialExecutionQueue.yieldCurrent(secondAsync)
                                                .thenRun(() -> events.add("h2-end"));
                                    },
                                    null)
                            .toCompletableFuture();
            secondStarted.get(WAIT_SECONDS, TimeUnit.SECONDS);
            executor.submit(() -> {}).get(WAIT_SECONDS, TimeUnit.SECONDS);

            var close =
                    queue.enqueueCloseTransition(
                                    () -> {
                                        events.add("close-start");
                                        closeStarted.complete(null);
                                        committed.set(true);
                                        return queue.commitLifecycleTransition();
                                    },
                                    ignored -> CompletableFuture.completedFuture(null),
                                    committed::get,
                                    ignored -> false)
                            .toCompletableFuture();
            executor.submit(() -> {}).get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertFalse(closeStarted.isDone());

            firstAsync.complete(null);
            first.get(WAIT_SECONDS, TimeUnit.SECONDS);
            executor.submit(() -> {}).get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertFalse(
                    closeStarted.isDone(),
                    "Close must wait until the second yielded handler completes");

            secondAsync.complete(null);
            second.get(WAIT_SECONDS, TimeUnit.SECONDS);
            close.get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertTrue(events.indexOf("h1-end") < events.indexOf("close-start"));
            assertTrue(events.indexOf("h2-end") < events.indexOf("close-start"));
        } finally {
            queue.close();
            executor.shutdownNow();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void lifecycleTransitionWaitsForYieldedHandlerContinuation(boolean sharedGate)
            throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        ZLinkSerialExecutionQueue queue =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        if (sharedGate) {
            new ZLinkSerialExecutionQueue.SharedSpotGate(queue);
        }
        try {
            List<String> events = new CopyOnWriteArrayList<>();
            CompletableFuture<Void> handlerStarted = new CompletableFuture<>();
            CompletableFuture<Void> asyncWork = new CompletableFuture<>();
            CompletableFuture<Void> transitionStarted = new CompletableFuture<>();

            var handler =
                    queue.enqueue(
                                    () -> {
                                        events.add("handler-start");
                                        handlerStarted.complete(null);
                                        return ZLinkSerialExecutionQueue.yieldCurrent(asyncWork)
                                                .thenRun(() -> events.add("handler-end"));
                                    },
                                    null)
                            .toCompletableFuture();
            handlerStarted.get(WAIT_SECONDS, TimeUnit.SECONDS);
            executor.submit(() -> {}).get(WAIT_SECONDS, TimeUnit.SECONDS);

            var transition =
                    queue.enqueueLifecycleTransition(
                                    () -> {
                                        events.add("transition-start");
                                        transitionStarted.complete(null);
                                        return CompletableFuture.completedFuture(null);
                                    },
                                    ignored -> CompletableFuture.completedFuture(null),
                                    () -> false,
                                    ignored -> false)
                            .toCompletableFuture();
            executor.submit(() -> {}).get(WAIT_SECONDS, TimeUnit.SECONDS);

            assertFalse(
                    transitionStarted.isDone(),
                    "Lifecycle transition must wait for yielded handler continuation");

            asyncWork.complete(null);
            handler.get(WAIT_SECONDS, TimeUnit.SECONDS);
            transition.get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertEquals(List.of("handler-start", "handler-end", "transition-start"), events);
        } finally {
            queue.close();
            executor.shutdownNow();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void preReadyCloseWaitsForActivationFirstMessageYield(boolean sharedGate) throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        ZLinkSerialExecutionQueue queue =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        if (sharedGate) {
            new ZLinkSerialExecutionQueue.SharedSpotGate(queue);
        }
        try {
            List<String> events = new CopyOnWriteArrayList<>();
            CompletableFuture<Void> initEntered = new CompletableFuture<>();
            CompletableFuture<Void> firstStarted = new CompletableFuture<>();
            CompletableFuture<Void> firstAsync = new CompletableFuture<>();
            CompletableFuture<Void> closeStarted = new CompletableFuture<>();
            AtomicBoolean committed = new AtomicBoolean();
            Object firstMessage = new Object();

            var prepared =
                    queue.prepareActivation(
                                    () -> {
                                        initEntered.complete(null);
                                        return CompletableFuture.completedFuture(null);
                                    })
                            .toCompletableFuture();
            initEntered.get(WAIT_SECONDS, TimeUnit.SECONDS);
            prepared.get(WAIT_SECONDS, TimeUnit.SECONDS);

            var first =
                    queue.enqueueMessage(
                                    firstMessage,
                                    ignored -> true,
                                    () -> {
                                        events.add("first-start");
                                        firstStarted.complete(null);
                                        return ZLinkSerialExecutionQueue.yieldCurrent(firstAsync)
                                                .thenRun(() -> events.add("first-end"));
                                    },
                                    () -> {},
                                    null)
                            .toCompletableFuture();

            var close =
                    queue.enqueueCloseTransition(
                                    () -> {
                                        events.add("close-start");
                                        closeStarted.complete(null);
                                        committed.set(true);
                                        return queue.commitLifecycleTransition();
                                    },
                                    ignored -> CompletableFuture.completedFuture(null),
                                    committed::get,
                                    ignored -> true)
                            .toCompletableFuture();

            queue.openActivationPreparationAdmission(msg -> msg == firstMessage)
                    .toCompletableFuture()
                    .get(WAIT_SECONDS, TimeUnit.SECONDS);
            firstStarted.get(WAIT_SECONDS, TimeUnit.SECONDS);
            executor.submit(() -> {}).get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertFalse(
                    closeStarted.isDone(),
                    "Pre-Ready close must wait for the first message's yielded async work");

            firstAsync.complete(null);
            first.get(WAIT_SECONDS, TimeUnit.SECONDS);
            queue.finishActivationPreparation()
                    .toCompletableFuture()
                    .get(WAIT_SECONDS, TimeUnit.SECONDS);
            close.get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertEquals(List.of("first-start", "first-end", "close-start"), events);
        } finally {
            queue.close();
            executor.shutdownNow();
        }
    }
}
