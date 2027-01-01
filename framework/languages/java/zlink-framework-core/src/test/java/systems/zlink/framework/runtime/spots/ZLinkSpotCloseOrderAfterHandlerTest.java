package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode;
import systems.zlink.framework.execution.ZLinkExecutionLanePolicy;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

final class ZLinkSpotCloseOrderAfterHandlerTest {
    private static final long WAIT_SECONDS = 5;

    private enum SpotKind {
        SPOT_WIDE_USER,
        PER_ACTOR_USER,
        INSTANCE;

        ZLinkSpotSerialExecutor createExecutor(ExecutorService executor) {
            ZLinkSerialExecutionQueue spotQueue =
                    new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
            return switch (this) {
                case SPOT_WIDE_USER ->
                        new ZLinkSpotSerialExecutor(
                                spotQueue,
                                executor,
                                executor,
                                ZLinkUserSpotExecutionMode.SPOT_WIDE,
                                false);
                case PER_ACTOR_USER ->
                        new ZLinkSpotSerialExecutor(
                                spotQueue,
                                executor,
                                executor,
                                ZLinkUserSpotExecutionMode.PER_ACTOR,
                                false);
                case INSTANCE ->
                        new ZLinkSpotSerialExecutor(
                                spotQueue,
                                executor,
                                executor,
                                ZLinkUserSpotExecutionMode.SPOT_WIDE,
                                true);
            };
        }
    }

    @ParameterizedTest
    @EnumSource(SpotKind.class)
    void externalCloseWaitsForYieldedSpotHandler(SpotKind kind) throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        ZLinkSpotSerialExecutor serials = kind.createExecutor(executor);
        try {
            List<String> events = new CopyOnWriteArrayList<>();
            CompletableFuture<Void> handlerStarted = new CompletableFuture<>();
            CompletableFuture<Void> asyncWork = new CompletableFuture<>();
            CompletableFuture<Void> closeStarted = new CompletableFuture<>();
            AtomicBoolean committed = new AtomicBoolean();

            var handler =
                    serials.executeSpot(
                                    () -> {
                                        events.add("handler-start");
                                        handlerStarted.complete(null);
                                        return ZLinkSerialExecutionQueue.yieldCurrent(asyncWork)
                                                .thenRun(() -> events.add("handler-end"));
                                    })
                            .toCompletableFuture();
            handlerStarted.get(WAIT_SECONDS, TimeUnit.SECONDS);
            executor.submit(() -> {}).get(WAIT_SECONDS, TimeUnit.SECONDS);

            var close =
                    serials.enqueueClose(
                                    () -> {
                                        events.add("close-start");
                                        closeStarted.complete(null);
                                        committed.set(true);
                                        return serials.commitClose();
                                    },
                                    committed::get)
                            .toCompletableFuture();
            executor.submit(() -> {}).get(WAIT_SECONDS, TimeUnit.SECONDS);

            assertFalse(
                    closeStarted.isDone(),
                    kind + " close must not start while Spot handler is yielded");

            asyncWork.complete(null);
            handler.get(WAIT_SECONDS, TimeUnit.SECONDS);
            close.get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertEquals(List.of("handler-start", "handler-end", "close-start"), events);
        } finally {
            serials.closeAsync().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
            executor.shutdownNow();
        }
    }

    @Test
    void perActorSeparateActorQueueYieldDoesNotBlockSpotQueueClose() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        ZLinkSpotSerialExecutor serials = SpotKind.PER_ACTOR_USER.createExecutor(executor);
        try {
            CompletableFuture<Void> actorStarted = new CompletableFuture<>();
            CompletableFuture<Void> asyncWork = new CompletableFuture<>();
            CompletableFuture<Void> closeStarted = new CompletableFuture<>();
            AtomicBoolean committed = new AtomicBoolean();

            var actor =
                    serials.claimActorQueue("actor-1")
                            .toCompletableFuture()
                            .get(WAIT_SECONDS, TimeUnit.SECONDS);
            var actorTurn =
                    actor.executeActor(
                                    () -> {
                                        actorStarted.complete(null);
                                        return ZLinkSerialExecutionQueue.yieldCurrent(asyncWork);
                                    },
                                    null)
                            .toCompletableFuture();
            actorStarted.get(WAIT_SECONDS, TimeUnit.SECONDS);
            executor.submit(() -> {}).get(WAIT_SECONDS, TimeUnit.SECONDS);

            // At the queue layer (without membership check), a PerActor Spot's close waits on
            // spotQueue only; User Spot close refuses with HAS_ACTORS while the Actor is a member.
            var close =
                    serials.enqueueClose(
                                    () -> {
                                        closeStarted.complete(null);
                                        committed.set(true);
                                        return serials.commitClose();
                                    },
                                    committed::get)
                            .toCompletableFuture();
            closeStarted.get(WAIT_SECONDS, TimeUnit.SECONDS);
            close.get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertTrue(closeStarted.isDone());
            assertFalse(actorTurn.isDone());

            asyncWork.complete(null);
            actorTurn.get(WAIT_SECONDS, TimeUnit.SECONDS);
        } finally {
            serials.closeAsync().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
            executor.shutdownNow();
        }
    }

    @Test
    void spotWideMemberActorYieldWaitsBeforeSpotQueueClose() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        ZLinkSpotSerialExecutor serials = SpotKind.SPOT_WIDE_USER.createExecutor(executor);
        try {
            List<String> events = new CopyOnWriteArrayList<>();
            CompletableFuture<Void> actorStarted = new CompletableFuture<>();
            CompletableFuture<Void> asyncWork = new CompletableFuture<>();
            CompletableFuture<Void> closeStarted = new CompletableFuture<>();
            AtomicBoolean committed = new AtomicBoolean();

            var actor =
                    serials.claimActorQueue("actor-1")
                            .toCompletableFuture()
                            .get(WAIT_SECONDS, TimeUnit.SECONDS);
            var actorTurn =
                    actor.executeActor(
                                    () -> {
                                        events.add("actor-start");
                                        actorStarted.complete(null);
                                        return ZLinkSerialExecutionQueue.yieldCurrent(asyncWork)
                                                .thenRun(() -> events.add("actor-end"));
                                    },
                                    null)
                            .toCompletableFuture();
            actorStarted.get(WAIT_SECONDS, TimeUnit.SECONDS);
            executor.submit(() -> {}).get(WAIT_SECONDS, TimeUnit.SECONDS);

            // On a shared SpotWide gate, yielded member Actor continuations are tracked on
            // spotQueue, so Spot close waits for the member Actor handler to finish as well.
            var close =
                    serials.enqueueClose(
                                    () -> {
                                        events.add("close-start");
                                        closeStarted.complete(null);
                                        committed.set(true);
                                        return serials.commitClose();
                                    },
                                    committed::get)
                            .toCompletableFuture();
            executor.submit(() -> {}).get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertFalse(
                    closeStarted.isDone(),
                    "SpotWide close must wait while a member Actor handler is yielded");

            asyncWork.complete(null);
            actorTurn.get(WAIT_SECONDS, TimeUnit.SECONDS);
            close.get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertEquals(List.of("actor-start", "actor-end", "close-start"), events);
        } finally {
            serials.closeAsync().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
            executor.shutdownNow();
        }
    }

    @ParameterizedTest
    @EnumSource(ZLinkUserSpotExecutionMode.class)
    void messageRunsDuringSuspendedLifecycleEvenWhenCloseIsQueuedBehindIt(
            ZLinkUserSpotExecutionMode mode) throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        ZLinkSerialExecutionQueue spotQueue =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        ZLinkSpotSerialExecutor serials =
                new ZLinkSpotSerialExecutor(spotQueue, executor, executor, mode, false);
        try {
            List<String> events = new CopyOnWriteArrayList<>();
            CompletableFuture<Void> joinStarted = new CompletableFuture<>();
            CompletableFuture<Void> joinIo = new CompletableFuture<>();
            CompletableFuture<Void> closeStarted = new CompletableFuture<>();
            CompletableFuture<Void> messageRan = new CompletableFuture<>();
            AtomicBoolean committed = new AtomicBoolean();

            var join =
                    serials.enqueueSpotLifecycleAdmission(
                                    () -> {
                                        events.add("join-start");
                                        joinStarted.complete(null);
                                        return ZLinkSerialExecutionQueue.yieldCurrent(joinIo)
                                                .thenRun(() -> events.add("join-end"));
                                    })
                            .toCompletableFuture();
            joinStarted.get(WAIT_SECONDS, TimeUnit.SECONDS);
            executor.submit(() -> {}).get(WAIT_SECONDS, TimeUnit.SECONDS);

            var close =
                    serials.enqueueClose(
                                    () -> {
                                        events.add("close-start");
                                        closeStarted.complete(null);
                                        committed.set(true);
                                        return serials.commitClose();
                                    },
                                    committed::get)
                            .toCompletableFuture();
            executor.submit(() -> {}).get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertFalse(closeStarted.isDone(), "Close must wait behind yielded lifecycle work");

            var message =
                    serials.executeSpot(
                                    () -> {
                                        events.add("message");
                                        messageRan.complete(null);
                                        return CompletableFuture.completedFuture(null);
                                    })
                            .toCompletableFuture();
            messageRan.get(WAIT_SECONDS, TimeUnit.SECONDS);
            message.get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertFalse(
                    closeStarted.isDone(),
                    "Queued close must not start before the earlier lifecycle work finishes");

            joinIo.complete(null);
            join.get(WAIT_SECONDS, TimeUnit.SECONDS);
            close.get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertEquals(List.of("join-start", "message", "join-end", "close-start"), events);
        } finally {
            serials.closeAsync().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
            executor.shutdownNow();
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void perActorCloseWaitsForRunningAndYieldedTimerCallbacks(boolean yielded) throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        ZLinkSerialExecutionQueue spotQueue =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        ZLinkSpotSerialExecutor serials =
                new ZLinkSpotSerialExecutor(
                        spotQueue, executor, executor, ZLinkUserSpotExecutionMode.PER_ACTOR, false);
        try {
            List<String> events = new CopyOnWriteArrayList<>();
            CompletableFuture<Void> timerStarted = new CompletableFuture<>();
            CompletableFuture<Void> timerIo = new CompletableFuture<>();
            CompletableFuture<Void> closeStarted = new CompletableFuture<>();
            AtomicBoolean committed = new AtomicBoolean();

            var timer =
                    serials.executeTimer(
                                    "t",
                                    ignored -> {
                                        events.add("timer-start");
                                        timerStarted.complete(null);
                                        CompletionStage<Void> work =
                                                yielded
                                                        ? ZLinkSerialExecutionQueue.yieldCurrent(
                                                                timerIo)
                                                        : timerIo;
                                        return work.thenRun(() -> events.add("timer-end"));
                                    })
                            .toCompletableFuture();
            timerStarted.get(WAIT_SECONDS, TimeUnit.SECONDS);
            executor.submit(() -> {}).get(WAIT_SECONDS, TimeUnit.SECONDS);

            var close =
                    serials.enqueueClose(
                                    () -> {
                                        events.add("close-start");
                                        closeStarted.complete(null);
                                        committed.set(true);
                                        return serials.commitClose();
                                    },
                                    committed::get)
                            .toCompletableFuture();
            // Drain the single worker twice so both spotQueue Close entry and timerQueue barrier
            // scheduling complete deterministically before asserting.
            executor.submit(() -> {}).get(WAIT_SECONDS, TimeUnit.SECONDS);
            executor.submit(() -> {}).get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertFalse(
                    closeStarted.isDone(),
                    "PerActor close must wait for active/yielded timer callback (yielded="
                            + yielded
                            + ")");

            timerIo.complete(null);
            timer.get(WAIT_SECONDS, TimeUnit.SECONDS);
            close.get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertEquals(List.of("timer-start", "timer-end", "close-start"), events);
        } finally {
            serials.closeAsync().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
            executor.shutdownNow();
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void perActorQueuedTimerTickWaitsWhileCloseIsInProgressAndResumesIfUncommitted(
            boolean closeFails) throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        ZLinkSerialExecutionQueue spotQueue =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        ZLinkSpotSerialExecutor serials =
                new ZLinkSpotSerialExecutor(
                        spotQueue, executor, executor, ZLinkUserSpotExecutionMode.PER_ACTOR, false);
        try {
            List<String> events = new CopyOnWriteArrayList<>();
            CompletableFuture<Void> timer1Started = new CompletableFuture<>();
            CompletableFuture<Void> timer1Io = new CompletableFuture<>();
            CompletableFuture<Void> timer2Started = new CompletableFuture<>();
            CompletableFuture<Void> closeStarted = new CompletableFuture<>();
            CompletableFuture<Void> closeIo = new CompletableFuture<>();

            var timer1 =
                    serials.executeTimer(
                                    "t",
                                    ignored -> {
                                        events.add("timer1-start");
                                        timer1Started.complete(null);
                                        return timer1Io.thenRun(() -> events.add("timer1-end"));
                                    })
                            .toCompletableFuture();
            timer1Started.get(WAIT_SECONDS, TimeUnit.SECONDS);

            var timer2 =
                    serials.executeTimer(
                                    "t",
                                    ignored -> {
                                        events.add("timer2");
                                        timer2Started.complete(null);
                                        return CompletableFuture.completedFuture(null);
                                    })
                            .toCompletableFuture();

            var close =
                    serials.enqueueClose(
                                    () -> {
                                        events.add("close-start");
                                        closeStarted.complete(null);
                                        return ZLinkSerialExecutionQueue.yieldCurrent(closeIo)
                                                .whenComplete(
                                                        (ignored, failure) ->
                                                                events.add(
                                                                        failure == null
                                                                                ? "close-end"
                                                                                : "close-failed"));
                                    },
                                    () -> false)
                            .toCompletableFuture();
            // Drain the single worker twice so Close enters spotQueue and posts its timer barrier
            // before timer1 completes.
            executor.submit(() -> {}).get(WAIT_SECONDS, TimeUnit.SECONDS);
            executor.submit(() -> {}).get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertFalse(closeStarted.isDone(), "Close must wait for running timer1");
            assertFalse(timer2Started.isDone(), "timer2 must wait behind running timer1");

            timer1Io.complete(null);
            timer1.get(WAIT_SECONDS, TimeUnit.SECONDS);
            closeStarted.get(WAIT_SECONDS, TimeUnit.SECONDS);
            executor.submit(() -> {}).get(WAIT_SECONDS, TimeUnit.SECONDS);
            executor.submit(() -> {}).get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertFalse(
                    timer2Started.isDone(),
                    "Queued PerActor timer tick must not start while Close is in progress");

            if (closeFails) {
                closeIo.completeExceptionally(new IllegalStateException("uncommitted close error"));
                org.junit.jupiter.api.Assertions.assertThrows(
                        java.util.concurrent.ExecutionException.class,
                        () -> close.get(WAIT_SECONDS, TimeUnit.SECONDS));
            } else {
                closeIo.complete(null);
                close.get(WAIT_SECONDS, TimeUnit.SECONDS);
            }
            timer2Started.get(WAIT_SECONDS, TimeUnit.SECONDS);
            timer2.get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertEquals(
                    List.of(
                            "timer1-start",
                            "timer1-end",
                            "close-start",
                            closeFails ? "close-failed" : "close-end",
                            "timer2"),
                    events);
        } finally {
            serials.closeAsync().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
            executor.shutdownNow();
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void perActorYieldedTimerContinuationWaitsWhileExecutionIsPaused(boolean withQueuedClose)
            throws Exception {
        class ToggleExecution
                implements systems.zlink.framework.runtime.internal.execution
                                .ZLinkSpotCloseCallAccess.ExecutionPolicy,
                        systems.zlink.framework.runtime.internal.execution
                                .ZLinkExecutionAvailability {
            private volatile boolean paused;

            @Override
            public void check(boolean application) {}

            @Override
            public void checkStarted(boolean application) {}

            @Override
            public systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess
                            .StartOutcome
                    tryStart(boolean application) {
                return application && paused
                        ? systems.zlink.framework.runtime.internal.execution
                                .ZLinkSpotCloseCallAccess.StartOutcome.PAUSED
                        : systems.zlink.framework.runtime.internal.execution
                                .ZLinkSpotCloseCallAccess.StartOutcome.ALLOW;
            }

            @Override
            public boolean paused() {
                return paused;
            }

            @Override
            public void onResume(Runnable action) {}

            @Override
            public void lifecycleSettled() {}
        }

        ExecutorService executor = Executors.newSingleThreadExecutor();
        ZLinkSerialExecutionQueue spotQueue =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        ToggleExecution availability = new ToggleExecution();
        systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess.executionPolicy(
                spotQueue, availability);
        ZLinkSpotSerialExecutor serials =
                new ZLinkSpotSerialExecutor(
                        spotQueue, executor, executor, ZLinkUserSpotExecutionMode.PER_ACTOR, false);
        try {
            List<String> events = new CopyOnWriteArrayList<>();
            CompletableFuture<Void> timerStarted = new CompletableFuture<>();
            CompletableFuture<Void> timerIo = new CompletableFuture<>();
            CompletableFuture<Void> timerResumed = new CompletableFuture<>();
            CompletableFuture<Void> closeStarted = new CompletableFuture<>();
            AtomicBoolean committed = new AtomicBoolean();

            var timer =
                    serials.executeTimer(
                                    "t",
                                    ignored -> {
                                        events.add("timer-start");
                                        timerStarted.complete(null);
                                        return ZLinkSerialExecutionQueue.yieldCurrent(timerIo)
                                                .thenRun(
                                                        () -> {
                                                            events.add("timer-resumed");
                                                            timerResumed.complete(null);
                                                        });
                                    })
                            .toCompletableFuture();
            timerStarted.get(WAIT_SECONDS, TimeUnit.SECONDS);
            executor.submit(() -> {}).get(WAIT_SECONDS, TimeUnit.SECONDS);

            availability.paused = true;
            CompletableFuture<Void> close = null;
            if (withQueuedClose) {
                close =
                        serials.enqueueClose(
                                        () -> {
                                            events.add("close-start");
                                            closeStarted.complete(null);
                                            committed.set(true);
                                            return serials.commitClose();
                                        },
                                        committed::get)
                                .toCompletableFuture();
                executor.submit(() -> {}).get(WAIT_SECONDS, TimeUnit.SECONDS);
                executor.submit(() -> {}).get(WAIT_SECONDS, TimeUnit.SECONDS);
            }

            timerIo.complete(null);
            executor.submit(() -> {}).get(WAIT_SECONDS, TimeUnit.SECONDS);
            executor.submit(() -> {}).get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertFalse(
                    timerResumed.isDone(),
                    "PerActor timer continuation must wait while execution is paused");
            if (withQueuedClose) {
                assertFalse(
                        closeStarted.isDone(),
                        "Close must wait behind paused PerActor timer continuation");
            }

            availability.paused = false;
            serials.resumeExecution();
            timerResumed.get(WAIT_SECONDS, TimeUnit.SECONDS);
            timer.get(WAIT_SECONDS, TimeUnit.SECONDS);
            if (close != null) {
                close.get(WAIT_SECONDS, TimeUnit.SECONDS);
                assertEquals(List.of("timer-start", "timer-resumed", "close-start"), events);
            } else {
                assertEquals(List.of("timer-start", "timer-resumed"), events);
            }
        } finally {
            serials.closeAsync().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
            executor.shutdownNow();
        }
    }

    @Test
    void perActorTimerWaitsWhileActivationPreparationIsActive() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        ZLinkSerialExecutionQueue spotQueue =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        ZLinkSpotSerialExecutor serials =
                new ZLinkSpotSerialExecutor(
                        spotQueue, executor, executor, ZLinkUserSpotExecutionMode.PER_ACTOR, false);
        try {
            CompletableFuture<Void> timerRan = new CompletableFuture<>();
            var prepared =
                    serials.prepareActivation(() -> CompletableFuture.completedFuture("ok"))
                            .toCompletableFuture();
            prepared.get(WAIT_SECONDS, TimeUnit.SECONDS);

            var timer =
                    serials.executeTimer(
                                    "t",
                                    ignored -> {
                                        timerRan.complete(null);
                                        return CompletableFuture.completedFuture(null);
                                    })
                            .toCompletableFuture();
            executor.submit(() -> {}).get(WAIT_SECONDS, TimeUnit.SECONDS);
            executor.submit(() -> {}).get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertFalse(
                    timerRan.isDone(),
                    "PerActor timer must wait while activation preparation is active");

            serials.finishActivationPreparation()
                    .toCompletableFuture()
                    .get(WAIT_SECONDS, TimeUnit.SECONDS);
            timerRan.get(WAIT_SECONDS, TimeUnit.SECONDS);
            timer.get(WAIT_SECONDS, TimeUnit.SECONDS);
        } finally {
            serials.closeAsync().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
            executor.shutdownNow();
        }
    }
}
