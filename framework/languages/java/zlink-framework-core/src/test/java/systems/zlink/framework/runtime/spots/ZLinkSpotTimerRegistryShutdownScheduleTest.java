package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerInstanceOwner;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkTimerTick;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Delayed;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

final class ZLinkSpotTimerRegistryShutdownScheduleTest {
    @Test
    void publishDispatchCompletionDoesNotScheduleAfterCloseShutsDownExecutor() throws Exception {
        var rejected = new AtomicInteger();
        var rejectedLatch = new CountDownLatch(1);
        var executor =
                new ScheduledThreadPoolExecutor(1) {
                    @Override
                    public ScheduledFuture<?> schedule(
                            Runnable command, long delay, TimeUnit unit) {
                        try {
                            return super.schedule(command, delay, unit);
                        } catch (RejectedExecutionException ex) {
                            rejected.incrementAndGet();
                            rejectedLatch.countDown();
                            throw ex;
                        }
                    }
                };
        var holdLane = new AtomicBoolean();
        var heldLaneWork = new LinkedBlockingQueue<Runnable>();
        var lane =
                new ZLinkStateLane(
                        work -> {
                            if (holdLane.get()) {
                                heldLaneWork.add(work);
                            } else {
                                work.run();
                            }
                        });
        var handlerStarted = new CountDownLatch(1);
        var handlerGate = new CompletableFuture<Void>();
        var registryRef = new AtomicReference<ZLinkSpotTimerRegistry>();
        var closeRan = new AtomicBoolean();
        var closeDone = new CountDownLatch(1);
        var registry =
                new ZLinkSpotTimerRegistry(
                        "spot-shutdown-dispatch",
                        executor,
                        new ZLinkHandlerInstanceOwner(
                                ignored -> new AsyncHandler(handlerStarted, handlerGate)),
                        List.of(),
                        "test",
                        (timerName, operation) ->
                                operation
                                        .get()
                                        .whenComplete(
                                                (ignored, failure) -> {
                                                    if (closeRan.compareAndSet(false, true)) {
                                                        registryRef
                                                                .get()
                                                                .closeAsync()
                                                                .toCompletableFuture()
                                                                .join();
                                                        executor.shutdownNow();
                                                        closeDone.countDown();
                                                    }
                                                }),
                        lane);
        registryRef.set(registry);
        registry.setSpot(new TestSpot());
        try {
            registry.add("tick", Duration.ofMillis(1), AsyncHandler.class, null)
                    .toCompletableFuture()
                    .orTimeout(5, TimeUnit.SECONDS)
                    .join();
            assertTrue(handlerStarted.await(5, TimeUnit.SECONDS));

            holdLane.set(true);
            handlerGate.complete(null);
            Runnable completeTurn = heldLaneWork.poll(5, TimeUnit.SECONDS);
            assertTrue(completeTurn != null, "expected completeDispatch lane turn");
            holdLane.set(false);
            completeTurn.run();

            assertTrue(closeDone.await(5, TimeUnit.SECONDS));
            rejectedLatch.await(100, TimeUnit.MILLISECONDS);
            assertEquals(
                    0, rejected.get(), "publishDispatchCompletion must not hit shut-down executor");
        } finally {
            holdLane.set(false);
            registry.close();
            executor.shutdownNow();
        }
    }

    @Test
    void addRacingWithCloseAndExecutorShutdownDoesNotFailWithRejectedExecution() {
        var registryRef = new AtomicReference<ZLinkSpotTimerRegistry>();
        var closeOnCancel = new AtomicBoolean(true);
        var executorRef = new AtomicReference<ScheduledThreadPoolExecutor>();
        var executor =
                new ScheduledThreadPoolExecutor(1) {
                    @Override
                    public ScheduledFuture<?> schedule(
                            Runnable command, long delay, TimeUnit unit) {
                        ScheduledFuture<?> delegate = super.schedule(command, delay, unit);
                        return new HookedScheduledFuture(
                                delegate,
                                () -> {
                                    if (closeOnCancel.compareAndSet(true, false)) {
                                        registryRef.get().closeAsync().toCompletableFuture().join();
                                        executorRef.get().shutdownNow();
                                    }
                                });
                    }
                };
        executorRef.set(executor);
        var lane = new ZLinkStateLane(Runnable::run);
        var registry =
                new ZLinkSpotTimerRegistry(
                        "spot-shutdown-add",
                        executor,
                        new ZLinkHandlerInstanceOwner(ignored -> new NoopHandler()),
                        List.of(),
                        "test",
                        (timerName, operation) -> operation.get(),
                        lane);
        registryRef.set(registry);
        registry.setSpot(new TestSpot());
        try {
            registry.add("timer", Duration.ofSeconds(10), NoopHandler.class, null)
                    .toCompletableFuture()
                    .orTimeout(5, TimeUnit.SECONDS)
                    .join();
            var replacement =
                    registry.add("timer", Duration.ofSeconds(10), NoopHandler.class, null)
                            .toCompletableFuture()
                            .orTimeout(5, TimeUnit.SECONDS)
                            .join();
            assertTrue(replacement.isDisposed());
        } finally {
            registry.close();
            executor.shutdownNow();
        }
    }

    @Test
    void publishScheduleHandlesShutdownRejectionAfterDisposedCheckAndRethrowsNonShutdown() {
        var shutdownOnSchedule = new AtomicBoolean(true);
        var executor =
                new ScheduledThreadPoolExecutor(1) {
                    @Override
                    public ScheduledFuture<?> schedule(
                            Runnable command, long delay, TimeUnit unit) {
                        if (shutdownOnSchedule.compareAndSet(true, false)) {
                            shutdownNow();
                        }
                        return super.schedule(command, delay, unit);
                    }
                };
        var lane = new ZLinkStateLane(Runnable::run);
        var registry =
                new ZLinkSpotTimerRegistry(
                        "spot-shutdown-race",
                        executor,
                        new ZLinkHandlerInstanceOwner(ignored -> new NoopHandler()),
                        List.of(),
                        "test",
                        (timerName, operation) -> operation.get(),
                        lane);
        registry.setSpot(new TestSpot());
        try {
            registry.add("timer", Duration.ofSeconds(10), NoopHandler.class, null)
                    .toCompletableFuture()
                    .orTimeout(5, TimeUnit.SECONDS)
                    .join();
        } finally {
            registry.close();
            executor.shutdownNow();
        }

        var expected = new RejectedExecutionException("non-shutdown rejection");
        var rejectingExecutor =
                new ScheduledThreadPoolExecutor(1) {
                    @Override
                    public ScheduledFuture<?> schedule(
                            Runnable command, long delay, TimeUnit unit) {
                        throw expected;
                    }
                };
        var rejectingRegistry =
                new ZLinkSpotTimerRegistry(
                        "spot-non-shutdown-reject",
                        rejectingExecutor,
                        new ZLinkHandlerInstanceOwner(ignored -> new NoopHandler()),
                        List.of(),
                        "test",
                        (timerName, operation) -> operation.get(),
                        new ZLinkStateLane(Runnable::run));
        rejectingRegistry.setSpot(new TestSpot());
        try {
            var thrown =
                    assertThrows(
                            CompletionException.class,
                            () ->
                                    rejectingRegistry
                                            .add(
                                                    "timer",
                                                    Duration.ofSeconds(10),
                                                    NoopHandler.class,
                                                    null)
                                            .toCompletableFuture()
                                            .orTimeout(5, TimeUnit.SECONDS)
                                            .join());
            assertSame(expected, thrown.getCause());
        } finally {
            rejectingRegistry.close();
            rejectingExecutor.shutdownNow();
        }
    }

    public static final class AsyncHandler {
        private final CountDownLatch started;
        private final CompletableFuture<Void> gate;

        AsyncHandler(CountDownLatch started, CompletableFuture<Void> gate) {
            this.started = started;
            this.gate = gate;
        }

        public CompletionStage<Void> handle(ZLinkSpot<?> spot, ZLinkTimerTick tick) {
            started.countDown();
            return gate;
        }
    }

    public static final class NoopHandler {
        public void handle(ZLinkSpot<?> spot, ZLinkTimerTick tick) {}
    }

    private static final class HookedScheduledFuture implements ScheduledFuture<Object> {
        private final ScheduledFuture<?> delegate;
        private final Runnable onCancel;

        HookedScheduledFuture(ScheduledFuture<?> delegate, Runnable onCancel) {
            this.delegate = delegate;
            this.onCancel = onCancel;
        }

        @Override
        public boolean cancel(boolean mayInterruptIfRunning) {
            boolean result = delegate.cancel(mayInterruptIfRunning);
            onCancel.run();
            return result;
        }

        @Override
        public boolean isCancelled() {
            return delegate.isCancelled();
        }

        @Override
        public boolean isDone() {
            return delegate.isDone();
        }

        @Override
        public Object get() throws InterruptedException, ExecutionException {
            return delegate.get();
        }

        @Override
        public Object get(long timeout, TimeUnit unit)
                throws InterruptedException, ExecutionException, TimeoutException {
            return delegate.get(timeout, unit);
        }

        @Override
        public long getDelay(TimeUnit unit) {
            return delegate.getDelay(unit);
        }

        @Override
        public int compareTo(Delayed other) {
            return delegate.compareTo(other);
        }
    }

    private static final class TestSpot implements ZLinkSpot<ZLinkActor> {
        @Override
        public ZLinkSpotContext context() {
            return null;
        }

        @Override
        public CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }
    }
}
