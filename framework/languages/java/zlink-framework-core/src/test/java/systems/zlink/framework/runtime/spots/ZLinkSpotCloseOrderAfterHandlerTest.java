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
}
