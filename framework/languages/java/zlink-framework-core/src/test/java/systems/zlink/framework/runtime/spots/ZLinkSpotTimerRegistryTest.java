package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.execution.ZLinkExecutionLanePolicy;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerInstanceOwner;
import systems.zlink.framework.runtime.locations.ZLinkTimerAdmissionTestRuntime;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkTimer;
import systems.zlink.framework.spots.ZLinkTimerOptions;
import systems.zlink.framework.spots.ZLinkTimerOverrunPolicy;
import systems.zlink.framework.spots.ZLinkTimerTick;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Delayed;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Supplier;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.Stream;

final class ZLinkSpotTimerRegistryTest {
    static Stream<Arguments> admissionCases() {
        return Stream.of(false, true)
                .flatMap(
                        stop ->
                                Arrays.stream(ZLinkTimerOverrunPolicy.values())
                                        .map(policy -> Arguments.of(stop, policy)));
    }

    @ParameterizedTest
    @MethodSource("admissionCases")
    void admissionRejectionPreservesTickWithoutHandlerFailureOrRescheduling(
            boolean stop, ZLinkTimerOverrunPolicy policy) throws Exception {
        var executor = new ZLinkRelocatedTimerRebindTest.ManualScheduler();
        var calls = new ArrayList<ZLinkTimerTick>();
        var errors = new AtomicInteger();
        var attempts = new AtomicInteger();
        var hold = new AtomicBoolean();
        var queued = new AtomicReference<Supplier<CompletionStage<Void>>>();
        var queuedCompletion = new CompletableFuture<Void>();
        var logger = Logger.getLogger(ZLinkSpotTimerRegistry.class.getName());
        var observer =
                new Handler() {
                    public void publish(LogRecord record) {
                        errors.incrementAndGet();
                    }

                    public void flush() {}

                    public void close() {}
                };
        ZLinkTelemetryTestFence.awaitIdle();
        logger.addHandler(observer);
        var leaseExecutor = new ScheduledThreadPoolExecutor(1);
        var now = new AtomicLong();
        var runtime = ZLinkTimerAdmissionTestRuntime.create(now, leaseExecutor);
        runtime.start(RoutingId.from("timer-node")).toCompletableFuture().join();
        var execution = runtime.execution(() -> true, () -> {});
        execution.ready().toCompletableFuture().join();
        now.set(Duration.ofSeconds(25).toNanos());
        ZLinkTimerAdmissionTestRuntime.latch(runtime);
        var handlers = new ZLinkHandlerInstanceOwner(ignored -> new PreservedTickHandler(calls));
        var registry =
                new ZLinkSpotTimerRegistry(
                        "spot",
                        executor,
                        handlers,
                        List.of(),
                        "test",
                        new ZLinkSpotTimerRegistry.Dispatch() {
                            public boolean paused() {
                                return execution.paused();
                            }

                            public CompletionStage<Void> enqueue(
                                    String name, Supplier<CompletionStage<Void>> operation) {
                                attempts.incrementAndGet();
                                try {
                                    runtime.ensureOwnerAdmissionOpen();
                                    if (hold.get()) {
                                        queued.set(operation);
                                        return queuedCompletion;
                                    }
                                    return operation.get();
                                } catch (RuntimeException failure) {
                                    return CompletableFuture.failedFuture(failure);
                                }
                            }
                        },
                        new ZLinkStateLane(Runnable::run));
        registry.setSpot(new TestSpot());
        execution.onResume(registry::resume);
        try {
            var timer =
                    registry.add(
                                    "timer",
                                    Duration.ofMillis(1),
                                    PreservedTickHandler.class,
                                    new ZLinkTimerOptions(policy, 1, stop))
                            .toCompletableFuture()
                            .join();
            var due = executor.due.poll(2, TimeUnit.SECONDS);
            assertNotNull(due);
            due.run();
            ZLinkTelemetryTestFence.awaitIdle();
            assertEquals(0, errors.get(), "admission rejection is not a handler failure");
            assertEquals(0, calls.size());
            assertFalse(timer.isDisposed());
            assertTrue(registry.hasActiveTimers());
            assertTrue(
                    executor.due.isEmpty(), "closed admission must not schedule another attempt");
            assertEquals(0, attempts.get());
            var frozen = registry.freeze().timers().getFirst();
            var preserved = frozen.pendingTick().orElseThrow().tick();
            assertEquals(0, frozen.schedule().deliveryIndex());
            registry.resume();
            assertEquals(0, calls.size());
            assertTrue(executor.due.isEmpty());
            assertEquals(0, attempts.get());
            hold.set(true);
            assertTrue(runtime.renewOwnerLeaseOnce().toCompletableFuture().join());
            assertEquals(0, calls.size());
            assertEquals(1, attempts.get());
            registry.resume();
            assertEquals(1, attempts.get(), "a queued tick must not be submitted twice on wake");
            queued.get().get().toCompletableFuture().join();
            queuedCompletion.complete(null);
            assertEquals(List.of(preserved), calls);
            assertEquals(1, calls.getFirst().deliveryIndex());
            ZLinkTelemetryTestFence.awaitIdle();
            assertEquals(0, errors.get());
            assertTrue(runtime.renewOwnerLeaseOnce().toCompletableFuture().join());
            assertEquals(1, calls.size());
            assertEquals(1, attempts.get());
        } finally {
            registry.close();
            handlers.close();
            runtime.close();
            leaseExecutor.shutdownNow();
            executor.shutdownNow();
            logger.removeHandler(observer);
        }
    }

    private static ZLinkSpotTimerRegistry laneProbeRegistry(
            ScheduledExecutorService executor,
            ZLinkStateLane lane,
            AtomicReference<Thread> pausedOn,
            List<ZLinkTimerTick> calls,
            CountDownLatch tickDelivered) {
        return new ZLinkSpotTimerRegistry(
                "spot",
                executor,
                new ZLinkHandlerInstanceOwner(
                        ignored -> new PreservedTickHandler(calls, tickDelivered)),
                List.of(),
                "test",
                new ZLinkSpotTimerRegistry.Dispatch() {
                    public boolean paused() {
                        pausedOn.set(Thread.currentThread());
                        return false;
                    }

                    public CompletionStage<Void> enqueue(
                            String name, Supplier<CompletionStage<Void>> operation) {
                        return operation.get();
                    }
                },
                lane);
    }

    /** A successful inline claim proves the lane is idle: no owner, empty mailbox, released. */
    private static void awaitIdleLane(ZLinkStateLane lane) {
        var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (lane.tryRunNow(() -> null) == null) {
            assertTrue(System.nanoTime() < deadline, "state lane never became idle");
            Thread.onSpinWait();
        }
    }

    @Test
    void idleStateLaneTurnRunsOnTheFiringThreadWithoutAHop() throws Exception {
        var executor = new ZLinkRelocatedTimerRebindTest.ManualScheduler();
        var pausedOn = new AtomicReference<Thread>();
        var calls = new ArrayList<ZLinkTimerTick>();
        var lane = new ZLinkStateLane();
        var registry = laneProbeRegistry(executor, lane, pausedOn, calls, new CountDownLatch(1));
        try {
            registry.setSpot(new TestSpot());
            registry.add(
                            "timer",
                            Duration.ofMillis(1),
                            PreservedTickHandler.class,
                            new ZLinkTimerOptions(ZLinkTimerOverrunPolicy.values()[0], 1, false))
                    .toCompletableFuture()
                    .join();
            var due = executor.due.poll(2, TimeUnit.SECONDS);
            assertNotNull(due);
            awaitIdleLane(lane);
            due.run();
            assertSame(
                    Thread.currentThread(),
                    pausedOn.get(),
                    "an idle state lane runs the turn on the calling thread");
        } finally {
            registry.close();
            executor.shutdownNow();
        }
    }

    @Test
    void busyStateLaneDoesNotBlockTheTimerThread() throws Exception {
        var executor = new ZLinkRelocatedTimerRebindTest.ManualScheduler();
        var lane = new ZLinkStateLane();
        var pausedOn = new AtomicReference<Thread>();
        var calls = new ArrayList<ZLinkTimerTick>();
        var tickDelivered = new CountDownLatch(1);
        var registry = laneProbeRegistry(executor, lane, pausedOn, calls, tickDelivered);
        var release = new CountDownLatch(1);
        var held = new CountDownLatch(1);
        try {
            registry.setSpot(new TestSpot());
            registry.add(
                            "timer",
                            Duration.ofMillis(1),
                            PreservedTickHandler.class,
                            new ZLinkTimerOptions(ZLinkTimerOverrunPolicy.values()[0], 1, false))
                    .toCompletableFuture()
                    .join();
            var due = executor.due.poll(2, TimeUnit.SECONDS);
            assertNotNull(due);
            lane.runAsync(
                    () -> {
                        held.countDown();
                        try {
                            release.await();
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                        }
                        return null;
                    });
            assertTrue(held.await(2, TimeUnit.SECONDS));
            var timerThread = new Thread(due::run, "test-timer-thread");
            timerThread.start();
            timerThread.join(2_000);
            boolean blocked = timerThread.isAlive();
            release.countDown();
            timerThread.join(2_000);
            assertFalse(blocked, "the timer thread must not wait for a busy state lane");
            assertTrue(
                    tickDelivered.await(2, TimeUnit.SECONDS),
                    "the queued turn must deliver the tick after the lane finishes");
            assertEquals(1, calls.size(), "the tick is delivered after the lane turn finishes");
        } finally {
            release.countDown();
            registry.close();
            executor.shutdownNow();
        }
    }

    public static final class PreservedTickHandler {
        private final java.util.List<ZLinkTimerTick> calls;
        private final CountDownLatch tickDelivered;

        PreservedTickHandler(java.util.List<ZLinkTimerTick> calls) {
            this(calls, new CountDownLatch(0));
        }

        PreservedTickHandler(java.util.List<ZLinkTimerTick> calls, CountDownLatch tickDelivered) {
            this.calls = calls;
            this.tickDelivered = tickDelivered;
        }

        public void handle(ZLinkSpot<?> spot, ZLinkTimerTick tick) {
            calls.add(tick);
            tickDelivered.countDown();
        }
    }

    @Test
    void infrastructureResumeRetainsGateThroughTimerHandlerAwait() throws Exception {
        var scheduledTick = new AtomicReference<Runnable>();
        var scheduler =
                new ScheduledThreadPoolExecutor(1) {
                    @Override
                    public ScheduledFuture<?> schedule(
                            Runnable command, long delay, TimeUnit unit) {
                        scheduledTick.set(command);
                        return super.schedule(() -> {}, 1, TimeUnit.HOURS);
                    }
                };
        var executor = Executors.newSingleThreadExecutor();
        var queue =
                new systems.zlink.framework.execution.ZLinkSerialExecutionQueue(
                        executor,
                        systems.zlink.framework.execution.ZLinkExecutionLanePolicy.spot());
        var releaseOwner = new CompletableFuture<Void>();
        var ownerEntered = new CompletableFuture<Void>();
        var attempted = new CompletableFuture<Void>();
        var handlerEntered = new CountDownLatch(1);
        var releaseHandler = new CompletableFuture<Void>();
        var siblingEntered = new AtomicBoolean();
        var laneRef = new AtomicReference<ZLinkStateLane>();
        var registry =
                new ZLinkSpotTimerRegistry(
                        "spot",
                        scheduler,
                        ignored -> new BlockingTimerHandler(handlerEntered, releaseHandler),
                        List.of(),
                        "test",
                        (timerName, operation) -> {
                            laneRef.get()
                                    .runAsync(
                                            () -> {
                                                ownerEntered.complete(null);
                                                releaseOwner.join();
                                                return null;
                                            });
                            ownerEntered.join();
                            return queue.enqueue(
                                    () -> {
                                        var completion = operation.get();
                                        attempted.complete(null);
                                        return completion;
                                    },
                                    null);
                        });
        registry.setSpot(new TestSpot());
        try {
            registry.add("timer", Duration.ofDays(1), BlockingTimerHandler.class, null)
                    .toCompletableFuture()
                    .get(3, TimeUnit.SECONDS);
            var lane = registry.stateLane;
            laneRef.set(lane);
            scheduledTick.get().run();
            attempted.get(3, TimeUnit.SECONDS);
            queue.enqueue(() -> CompletableFuture.completedFuture(null), null)
                    .toCompletableFuture()
                    .get(3, TimeUnit.SECONDS);
            releaseOwner.complete(null);
            assertTrue(handlerEntered.await(3, TimeUnit.SECONDS));
            executor.submit(() -> {}).get(3, TimeUnit.SECONDS);
            var sibling =
                    queue.enqueue(
                            () -> {
                                siblingEntered.set(true);
                                return CompletableFuture.completedFuture(null);
                            },
                            null);
            executor.submit(() -> {}).get(3, TimeUnit.SECONDS);
            boolean overlapped = siblingEntered.get();
            releaseHandler.complete(null);
            sibling.toCompletableFuture().get(3, TimeUnit.SECONDS);
            assertFalse(overlapped, "ordinary timer handler await must retain the resumed gate");
            assertTrue(siblingEntered.get());
        } finally {
            releaseOwner.complete(null);
            releaseHandler.complete(null);
            registry.closeAsync().toCompletableFuture().get(3, TimeUnit.SECONDS);
            scheduler.shutdownNow();
            queue.close();
            executor.shutdownNow();
        }
    }

    @Test
    void throwingCallbackConsumesItsNominalTick() throws Exception {
        var scheduledTicks = new java.util.concurrent.LinkedBlockingQueue<Runnable>();
        var scheduler =
                new ScheduledThreadPoolExecutor(1) {
                    @Override
                    public ScheduledFuture<?> schedule(
                            Runnable command, long delay, TimeUnit unit) {
                        scheduledTicks.add(command);
                        return super.schedule(() -> {}, 1, TimeUnit.HOURS);
                    }
                };
        scheduler.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
        var delivered = new ArrayList<ZLinkTimerTick>();
        var handler =
                new Object() {
                    public void handle(ZLinkSpot<?> spot, ZLinkTimerTick tick) {
                        delivered.add(tick);
                        throw new IllegalStateException("timer failure");
                    }
                };
        var registry =
                new ZLinkSpotTimerRegistry(
                        "spot",
                        scheduler,
                        ignored -> handler,
                        List.of(),
                        "test",
                        (timerName, operation) -> operation.get());
        registry.setSpot(new TestSpot());
        try {
            registry.add(
                            "timer",
                            Duration.ofDays(1),
                            handler.getClass(),
                            new ZLinkTimerOptions(
                                    ZLinkTimerOverrunPolicy.SKIP_LATE_TICKS, 1, false))
                    .toCompletableFuture()
                    .join();
            for (int index = 0; index < 3; index++) {
                scheduledTicks.take().run();
            }
            scheduledTicks.take();
            assertEquals(
                    List.of(1L, 2L, 3L),
                    delivered.stream().map(ZLinkTimerTick::deliveryIndex).toList());
            assertEquals(
                    List.of(1L, 2L, 3L),
                    delivered.stream().map(ZLinkTimerTick::scheduledIndex).toList());
            assertEquals(
                    List.of(0L, 0L, 0L),
                    delivered.stream().map(ZLinkTimerTick::skippedTicks).toList());
        } finally {
            registry.closeAsync().toCompletableFuture().join();
            scheduler.shutdown();
            assertTrue(scheduler.awaitTermination(3, TimeUnit.SECONDS));
        }
    }

    @Test
    void cancelWhileOwnerIsBusyPreventsHandlerAfterGateReacquisition() throws Exception {
        var scheduledTick = new AtomicReference<Runnable>();
        var scheduler =
                new ScheduledThreadPoolExecutor(1) {
                    @Override
                    public ScheduledFuture<?> schedule(
                            Runnable command, long delay, TimeUnit unit) {
                        scheduledTick.set(command);
                        return super.schedule(() -> {}, 1, TimeUnit.HOURS);
                    }
                };
        var queue = new systems.zlink.framework.execution.ZLinkSerialExecutionQueue();
        var releaseOwner = new CompletableFuture<Void>();
        var ownerEntered = new CompletableFuture<Void>();
        var attempted = new CompletableFuture<Void>();
        var releaseGate = new CompletableFuture<Void>();
        var gateEntered = new CompletableFuture<Void>();
        var handled = new AtomicBoolean();
        var registryRef = new AtomicReference<ZLinkSpotTimerRegistry>();
        var registry =
                new ZLinkSpotTimerRegistry(
                        "spot",
                        scheduler,
                        ignored -> new PreviousTimerHandler(handled),
                        List.of(),
                        "test",
                        (timerName, operation) -> {
                            try {
                                var lane = registryRef.get().stateLane;
                                lane.runAsync(
                                        () -> {
                                            ownerEntered.complete(null);
                                            releaseOwner.join();
                                            return null;
                                        });
                                ownerEntered.get(3, TimeUnit.SECONDS);
                            } catch (TimeoutException failure) {
                                return CompletableFuture.failedFuture(failure);
                            } catch (ExecutionException failure) {
                                return CompletableFuture.failedFuture(failure.getCause());
                            } catch (InterruptedException failure) {
                                Thread.currentThread().interrupt();
                                return CompletableFuture.failedFuture(failure);
                            }
                            return queue.enqueue(
                                    () -> {
                                        var completion = operation.get();
                                        attempted.complete(null);
                                        return completion;
                                    },
                                    null);
                        });
        registryRef.set(registry);
        registry.setSpot(new TestSpot());
        try {
            var timer =
                    registry.add("timer", Duration.ofMillis(1), PreviousTimerHandler.class, null)
                            .toCompletableFuture()
                            .get(3, TimeUnit.SECONDS);
            CompletableFuture.runAsync(scheduledTick.get());
            attempted.get(3, TimeUnit.SECONDS);
            var other =
                    queue.enqueue(
                            () -> {
                                gateEntered.complete(null);
                                return releaseGate;
                            },
                            null);
            gateEntered.get(3, TimeUnit.SECONDS);
            var cancelled = timer.cancel();
            releaseOwner.complete(null);
            cancelled.toCompletableFuture().get(3, TimeUnit.SECONDS);
            assertFalse(handled.get());
            releaseGate.complete(null);
            other.toCompletableFuture().get(3, TimeUnit.SECONDS);
            queue.enqueue(() -> CompletableFuture.completedFuture(null), null)
                    .toCompletableFuture()
                    .get(3, TimeUnit.SECONDS);
            assertFalse(handled.get());
        } finally {
            releaseOwner.complete(null);
            releaseGate.complete(null);
            registry.closeAsync().toCompletableFuture().get(3, TimeUnit.SECONDS);
            scheduler.shutdownNow();
            queue.close();
        }
    }

    @Test
    void emptyCanonicalTimerEnvelopeRestoresAsNoTimers() {
        var decoded =
                ZLinkSpotTimerRelocationEnvelope.decode(
                        ZLinkSpotTimerRelocationEnvelope.encodeCanonical(List.of()),
                        ignored -> TimerHandler.class);

        assertEquals(List.of(), decoded.timers());
    }

    @Test
    void reusesTimerHandlerForTheSpotActivation() throws Exception {
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
        CountDownLatch handled = new CountDownLatch(2);
        AtomicInteger creates = new AtomicInteger();
        AtomicInteger destroys = new AtomicInteger();
        AtomicInteger preparations = new AtomicInteger();
        ZLinkHandlerActivator activator =
                new ZLinkHandlerActivator() {
                    @Override
                    public void prepare(Class<?> handlerType) {
                        preparations.incrementAndGet();
                    }

                    @Override
                    public Object create(Class<?> handlerType) {
                        creates.incrementAndGet();
                        return new CountingTimerHandler(handled);
                    }

                    @Override
                    public void destroy(Object instance) {
                        destroys.incrementAndGet();
                    }
                };
        ZLinkHandlerInstanceOwner handlers = new ZLinkHandlerInstanceOwner(activator);
        ZLinkSpotTimerRegistry registry =
                new ZLinkSpotTimerRegistry(
                        "spot",
                        executor,
                        handlers,
                        List.of(),
                        "test",
                        (timerName, operation) -> operation.get());
        registry.setSpot(new TestSpot());

        try {
            registry.add("timer", Duration.ofMillis(1), CountingTimerHandler.class, null)
                    .toCompletableFuture()
                    .join();
            assertEquals(1, preparations.get());
            assertTrue(handled.await(2, TimeUnit.SECONDS));
            assertEquals(1, creates.get());
        } finally {
            registry.close();
            handlers.close();
            executor.shutdownNow();
        }
        assertEquals(1, destroys.get());
    }

    @Test
    void omittedTimerOptionsKeepTickingAfterAnUnhandledException() throws Exception {
        var executor = new ZLinkRelocatedTimerRebindTest.ManualScheduler();
        AtomicInteger ticks = new AtomicInteger();
        ZLinkHandlerActivator activator =
                new ZLinkHandlerActivator() {
                    @Override
                    public Object create(Class<?> handlerType) {
                        return new ThrowingTimerHandler(ticks);
                    }

                    @Override
                    public void destroy(Object instance) {}
                };
        ZLinkHandlerInstanceOwner handlers = new ZLinkHandlerInstanceOwner(activator);
        ZLinkSpotTimerRegistry registry =
                new ZLinkSpotTimerRegistry(
                        "spot",
                        executor,
                        handlers,
                        List.of(),
                        "test",
                        (timerName, operation) -> operation.get());
        registry.setSpot(new TestSpot());

        try {
            registry.add("timer", Duration.ofMillis(5), ThrowingTimerHandler.class, null)
                    .toCompletableFuture()
                    .join();
            var due = executor.due.poll(2, TimeUnit.SECONDS);
            assertNotNull(due, "registration must schedule the first tick");
            for (int expectedTicks = 1; expectedTicks <= 2; expectedTicks++) {
                due.run();
                due = executor.due.poll(2, TimeUnit.SECONDS);
                assertNotNull(due, "an unhandled exception must not prevent the next tick");
                assertEquals(expectedTicks, ticks.get());
            }
        } finally {
            registry.close();
            handlers.close();
            executor.shutdownNow();
        }
    }

    @Test
    void dispatchesTimerHandlerThroughSpotExecutionPolicy() throws Exception {
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
        CountDownLatch handled = new CountDownLatch(1);
        AtomicBoolean enteredDispatch = new AtomicBoolean();
        TimerHandler handler = new TimerHandler(handled, enteredDispatch);
        ZLinkSpotTimerRegistry registry =
                new ZLinkSpotTimerRegistry(
                        "spot",
                        executor,
                        ignored -> handler,
                        List.of(),
                        "test",
                        (timerName, operation) -> {
                            enteredDispatch.set(true);
                            return operation.get();
                        });
        registry.setSpot(new TestSpot());

        try {
            registry.add("timer", Duration.ofMillis(1), TimerHandler.class, null);
            assertTrue(handled.await(2, TimeUnit.SECONDS));
            assertTrue(enteredDispatch.get());
        } finally {
            registry.close();
            executor.shutdownNow();
        }
    }

    @Test
    void concurrentCancelWaitsForRunningCallbackAndSharesCompletion() throws Exception {
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
        CountDownLatch started = new CountDownLatch(1);
        CompletableFuture<Void> release = new CompletableFuture<>();
        ZLinkSpotTimerRegistry registry =
                new ZLinkSpotTimerRegistry(
                        "spot",
                        executor,
                        ignored -> new BlockingTimerHandler(started, release),
                        List.of(),
                        "test",
                        (timerName, operation) -> operation.get());
        registry.setSpot(new TestSpot());

        try {
            ZLinkTimer timer =
                    registry.add("timer", Duration.ofMillis(1), BlockingTimerHandler.class, null)
                            .toCompletableFuture()
                            .get(1, TimeUnit.SECONDS);
            assertTrue(started.await(2, TimeUnit.SECONDS));

            CompletionStage<Void> first = timer.cancel();
            CompletionStage<Void> second = timer.cancel();
            assertSame(first, second);
            assertFalse(first.toCompletableFuture().isDone());
            assertFalse(second.toCompletableFuture().isDone());

            release.complete(null);
            CompletableFuture.allOf(first.toCompletableFuture(), second.toCompletableFuture())
                    .get(1, TimeUnit.SECONDS);
        } finally {
            release.complete(null);
            registry.close();
            executor.shutdownNow();
        }
    }

    @Test
    void concurrentCancelCallersObserveTheSameResourceCleanupFailure() {
        RuntimeException cleanupFailure = new RuntimeException("timer resource cleanup failed");
        ScheduledExecutorService executor = new FailingCancelScheduledExecutor(cleanupFailure);
        ZLinkSpotTimerRegistry registry =
                new ZLinkSpotTimerRegistry(
                        "spot",
                        executor,
                        ignored -> new PreviousTimerHandler(new AtomicBoolean()),
                        List.of(),
                        "test",
                        (timerName, operation) -> operation.get());
        registry.setSpot(new TestSpot());

        try {
            ZLinkTimer timer =
                    registry.add("timer", Duration.ofHours(1), PreviousTimerHandler.class, null)
                            .toCompletableFuture()
                            .join();

            CompletionStage<Void> first = timer.cancel();
            CompletionStage<Void> second = timer.cancel();
            assertSame(first, second);
            Throwable firstResult =
                    assertThrows(
                                    java.util.concurrent.CompletionException.class,
                                    () -> first.toCompletableFuture().join())
                            .getCause();
            Throwable secondResult =
                    assertThrows(
                                    java.util.concurrent.CompletionException.class,
                                    () -> second.toCompletableFuture().join())
                            .getCause();
            assertSame(cleanupFailure, firstResult);
            assertSame(firstResult, secondResult);
        } finally {
            registry.close();
            executor.shutdownNow();
        }
    }

    @Test
    void replacingTimerNameSuppressesPreviousGeneration() throws Exception {
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
        CountDownLatch replacementHandled = new CountDownLatch(1);
        AtomicBoolean previousHandled = new AtomicBoolean();
        ZLinkSpotTimerRegistry registry =
                new ZLinkSpotTimerRegistry(
                        "spot",
                        executor,
                        type ->
                                type == PreviousTimerHandler.class
                                        ? new PreviousTimerHandler(previousHandled)
                                        : new ReplacementTimerHandler(replacementHandled),
                        List.of(),
                        "test",
                        (timerName, operation) -> operation.get());
        registry.setSpot(new TestSpot());

        try {
            registry.add("timer", Duration.ofMillis(250), PreviousTimerHandler.class, null);
            registry.add("timer", Duration.ofMillis(1), ReplacementTimerHandler.class, null);

            assertTrue(replacementHandled.await(2, TimeUnit.SECONDS));
            Thread.sleep(300);
            assertFalse(previousHandled.get());
        } finally {
            registry.close();
            executor.shutdownNow();
        }
    }

    @Test
    void relocationEnvelopeRestoresPendingTickWithoutRunningItAtSource() throws Exception {
        ScheduledExecutorService sourceExecutor = Executors.newSingleThreadScheduledExecutor();
        CountDownLatch pending = new CountDownLatch(1);
        AtomicReference<Supplier<CompletionStage<Void>>> queued = new AtomicReference<>();
        CompletableFuture<Void> queuedCompletion = new CompletableFuture<>();
        AtomicBoolean sourceHandled = new AtomicBoolean();
        ZLinkSpotTimerRegistry source =
                new ZLinkSpotTimerRegistry(
                        "source",
                        sourceExecutor,
                        ignored -> new PreviousTimerHandler(sourceHandled),
                        List.of(),
                        "source",
                        (timerName, operation) -> {
                            queued.set(operation);
                            pending.countDown();
                            return queuedCompletion;
                        });
        source.setSpot(new TestSpot());

        ZLinkSpotTimerRegistry.FrozenTimers frozen;
        byte[] encoded;
        try {
            source.add("timer", Duration.ofMillis(1), PreviousTimerHandler.class, null);
            assertTrue(pending.await(2, TimeUnit.SECONDS));
            frozen = source.freeze();
            encoded = ZLinkSpotTimerRelocationEnvelope.encode(frozen);

            queued.get()
                    .get()
                    .whenComplete(
                            (ignored, failure) -> {
                                if (failure == null) {
                                    queuedCompletion.complete(null);
                                } else {
                                    queuedCompletion.completeExceptionally(failure);
                                }
                            });
            queuedCompletion.get(1, TimeUnit.SECONDS);
            assertFalse(sourceHandled.get());
        } finally {
            source.close();
            sourceExecutor.shutdownNow();
        }

        ScheduledExecutorService targetExecutor = Executors.newSingleThreadScheduledExecutor();
        CountDownLatch restored = new CountDownLatch(1);
        AtomicReference<ZLinkTimerTick> restoredTick = new AtomicReference<>();
        ZLinkSpotTimerRegistry target =
                new ZLinkSpotTimerRegistry(
                        "target",
                        targetExecutor,
                        ignored -> new RestoredTimerHandler(restored, restoredTick),
                        List.of(),
                        "target",
                        (timerName, operation) -> operation.get());
        target.setSpot(new TestSpot());
        try {
            var decoded =
                    ZLinkSpotTimerRelocationEnvelope.decode(
                            encoded, ignored -> RestoredTimerHandler.class);
            long expectedScheduledIndex =
                    decoded.timers().getFirst().pendingTick().orElseThrow().scheduledIndex();
            target.stageRestore(decoded);

            assertFalse(
                    restored.await(100, TimeUnit.MILLISECONDS),
                    "staged timers must not run before aggregate publication");
            target.publishStagedRestore();

            assertTrue(restored.await(2, TimeUnit.SECONDS));
            assertEquals(1, restoredTick.get().deliveryIndex());
            assertEquals(expectedScheduledIndex, restoredTick.get().scheduledIndex());
        } finally {
            target.close();
            targetExecutor.shutdownNow();
        }
    }

    @Test
    void relocationEnvelopeIsCanonicalForScheduledTimers() {
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
        ZLinkSpotTimerRegistry registry =
                new ZLinkSpotTimerRegistry(
                        "spot",
                        executor,
                        ignored -> new PreviousTimerHandler(new AtomicBoolean()),
                        List.of(),
                        "test",
                        (timerName, operation) -> operation.get());
        registry.setSpot(new TestSpot());
        try {
            registry.add("z-timer", Duration.ofHours(1), PreviousTimerHandler.class, null)
                    .toCompletableFuture()
                    .join();
            registry.add("a-timer", Duration.ofHours(1), PreviousTimerHandler.class, null)
                    .toCompletableFuture()
                    .join();
            byte[] first = ZLinkSpotTimerRelocationEnvelope.encode(registry.freeze());
            byte[] second =
                    ZLinkSpotTimerRelocationEnvelope.encode(
                            ZLinkSpotTimerRelocationEnvelope.decode(
                                    first, ignored -> PreviousTimerHandler.class));

            assertArrayEquals(first, second);
        } finally {
            registry.close();
            executor.shutdownNow();
        }
    }

    @Test
    void relocationAbortResumesTheExistingTimerHandle() throws Exception {
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
        CountDownLatch handled = new CountDownLatch(1);
        ZLinkSpotTimerRegistry registry =
                new ZLinkSpotTimerRegistry(
                        "spot",
                        executor,
                        ignored -> new ReplacementTimerHandler(handled),
                        List.of(),
                        "test",
                        (timerName, operation) -> operation.get());
        registry.setSpot(new TestSpot());
        try {
            ZLinkTimer timer =
                    registry.add(
                                    "timer",
                                    Duration.ofMillis(100),
                                    ReplacementTimerHandler.class,
                                    null)
                            .toCompletableFuture()
                            .get(1, TimeUnit.SECONDS);
            registry.freeze();
            Thread.sleep(150);
            assertEquals(1, handled.getCount());
            assertFalse(timer.isDisposed());

            registry.resume();
            assertTrue(handled.await(2, TimeUnit.SECONDS));
            assertFalse(timer.isDisposed());
        } finally {
            registry.close();
            executor.shutdownNow();
        }
    }

    @Test
    void dispatchObserverSeesFinalizedTimerBeforeEnqueueReturns() throws Exception {
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
        AtomicReference<ZLinkSpotTimerRegistry> owner = new AtomicReference<>();
        CompletableFuture<ZLinkSpotTimerRegistry.FrozenTimers> frozen = new CompletableFuture<>();
        ZLinkSpotTimerRegistry registry =
                new ZLinkSpotTimerRegistry(
                        "spot",
                        executor,
                        ignored -> new PreviousTimerHandler(new AtomicBoolean()),
                        List.of(),
                        "test",
                        (timerName, operation) ->
                                operation
                                        .get()
                                        .thenRun(() -> frozen.complete(owner.get().freeze())));
        owner.set(registry);
        registry.setSpot(new TestSpot());
        try {
            registry.add("timer", Duration.ofMillis(1), PreviousTimerHandler.class, null);
            var timers = frozen.get(2, TimeUnit.SECONDS).timers();
            assertEquals(1, timers.size());
            assertTrue(timers.getFirst().nextScheduledAt().isPresent());
            assertTrue(timers.getFirst().pendingTick().isEmpty());
        } finally {
            registry.close();
            executor.shutdownNow();
        }
    }

    @Test
    void failedTimerIsTerminalBeforeTheNextSpotTurn() throws Exception {
        assertTimerTerminalBeforeTheNextSpotTurn(true);
    }

    @Test
    void cancelledTimerIsTerminalBeforeTheNextSpotTurn() throws Exception {
        assertTimerTerminalBeforeTheNextSpotTurn(false);
    }

    private static void assertTimerTerminalBeforeTheNextSpotTurn(boolean failHandler)
            throws Exception {
        var stateWork = new LinkedBlockingQueue<Runnable>();
        var holdStateWork = new AtomicBoolean();
        var lane =
                new ZLinkStateLane(
                        work -> {
                            if (holdStateWork.get()) stateWork.add(work);
                            else work.run();
                        });
        var started = new CountDownLatch(1);
        var handler = new CompletableFuture<Void>();
        var serial = new ZLinkRelocatedTimerLifecycleTest.DirectExecutor();
        var queue = new ZLinkSerialExecutionQueue(serial, ZLinkExecutionLanePolicy.spot());
        try (serial;
                var scheduler = new ZLinkRelocatedTimerRebindTest.ManualScheduler();
                var registry =
                        new ZLinkSpotTimerRegistry(
                                "spot",
                                scheduler,
                                new ZLinkHandlerInstanceOwner(
                                        ignored -> new BlockingTimerHandler(started, handler)),
                                List.of(),
                                "timer-terminal",
                                (name, operation) -> queue.enqueue(operation, null),
                                lane)) {
            registry.setSpot(new TestSpot());
            var timer =
                    registry.add(
                                    "timer",
                                    Duration.ofMillis(1),
                                    BlockingTimerHandler.class,
                                    new ZLinkTimerOptions(
                                            ZLinkTimerOverrunPolicy.SKIP_LATE_TICKS, 1, true))
                            .toCompletableFuture()
                            .get(2, TimeUnit.SECONDS);
            var due = scheduler.due.poll(2, TimeUnit.SECONDS);
            assertNotNull(due);
            due.run();
            assertTrue(started.await(2, TimeUnit.SECONDS));

            if (!failHandler) {
                // A repeating timer that returns normally is terminal only if it was cancelled.
                assertFalse(timer.cancel().toCompletableFuture().isDone());
                assertTrue(timer.isDisposed());
            }
            var nextTurn =
                    queue.enqueueLifecycleBarrier(
                                    () -> {
                                        boolean disposed = timer.isDisposed();
                                        var terminal = timer.cancel().toCompletableFuture();
                                        assertAll(
                                                () ->
                                                        assertTrue(
                                                                disposed,
                                                                "timer disposed at next turn"),
                                                () ->
                                                        assertTrue(
                                                                terminal.isDone(),
                                                                "cancel completed at next turn"));
                                        return terminal;
                                    })
                            .toCompletableFuture();
            assertFalse(nextTurn.isDone(), "timer callback still owns the Spot turn");

            // Hold timer completion work until the handler has returned to the Spot gate.
            holdStateWork.set(true);
            try {
                if (failHandler) {
                    handler.completeExceptionally(new RuntimeException("timer failed"));
                } else {
                    handler.complete(null);
                }
            } finally {
                holdStateWork.set(false);
                var completion = stateWork.poll();
                assertNotNull(completion, "handler completion was submitted to the state lane");
                completion.run();
            }
            nextTurn.get(2, TimeUnit.SECONDS);
        }
    }

    @Test
    void slowFailureObserverDoesNotDelayTimerCompletion() throws Exception {
        var executor = new ZLinkRelocatedTimerRebindTest.ManualScheduler();
        var registry =
                new ZLinkSpotTimerRegistry(
                        "spot",
                        executor,
                        ignored -> new ThrowingTimerHandler(new AtomicInteger()),
                        List.of(),
                        "slow-observer",
                        (timerName, operation) -> operation.get());
        registry.setSpot(new TestSpot());
        var logger = Logger.getLogger(ZLinkSpotTimerRegistry.class.getName());
        var delivered = new CompletableFuture<Thread>();
        var timeout = Duration.ofSeconds(2);
        var observerEntered = new CountDownLatch(1);
        var releaseObserver = new CountDownLatch(1);
        var observer =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        if (!record.getMessage().contains("source=slow-observer")) return;
                        observerEntered.countDown();
                        try {
                            releaseObserver.await();
                            delivered.complete(Thread.currentThread());
                        } catch (InterruptedException failure) {
                            Thread.currentThread().interrupt();
                            delivered.completeExceptionally(failure);
                        }
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        logger.addHandler(observer);
        try {
            var timer =
                    registry.add(
                                    "timer",
                                    Duration.ofMillis(1),
                                    ThrowingTimerHandler.class,
                                    new ZLinkTimerOptions(
                                            ZLinkTimerOverrunPolicy.SKIP_LATE_TICKS, 1, true))
                            .toCompletableFuture()
                            .join();
            var due = executor.due.poll(timeout.toNanos(), TimeUnit.NANOSECONDS);
            assertNotNull(due);
            long start = System.nanoTime();
            due.run();
            var elapsed = Duration.ofNanos(System.nanoTime() - start);
            System.out.println("Timer completion elapsed: " + elapsed);
            assertTrue(
                    elapsed.compareTo(Duration.ofMillis(250)) < 0,
                    () -> "scheduler work took " + elapsed + " with a blocked JUL handler");
            long deadline = System.nanoTime() + timeout.toNanos();
            while (!timer.isDisposed() && System.nanoTime() < deadline) {
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
            }
            assertTrue(timer.isDisposed(), "timer automatically disposed before cancel");
            assertTrue(observerEntered.await(timeout.toNanos(), TimeUnit.NANOSECONDS));
            timer.cancel().toCompletableFuture().get(timeout.toNanos(), TimeUnit.NANOSECONDS);
            assertFalse(delivered.isDone(), "JUL handler is still waiting");
            releaseObserver.countDown();
            assertEquals(
                    "zlink-process-telemetry",
                    delivered.get(timeout.toNanos(), TimeUnit.NANOSECONDS).getName());
        } finally {
            releaseObserver.countDown();
            logger.removeHandler(observer);
            registry.close();
            executor.shutdownNow();
        }
    }

    @Test
    void failureObserverCanFreezeTheNextLogicalTimerAction() throws Exception {
        var executor = new ZLinkRelocatedTimerRebindTest.ManualScheduler();
        CompletableFuture<ZLinkSpotTimerRegistry.FrozenTimers> frozen = new CompletableFuture<>();
        ZLinkSpotTimerRegistry registry =
                new ZLinkSpotTimerRegistry(
                        "spot",
                        executor,
                        ignored -> new ThrowingTimerHandler(new AtomicInteger()),
                        List.of(),
                        "freeze-observer",
                        (timerName, operation) -> operation.get());
        registry.setSpot(new TestSpot());
        Logger logger = Logger.getLogger(ZLinkSpotTimerRegistry.class.getName());
        Handler observer =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        if (!record.getMessage().contains("source=freeze-observer")) return;
                        try {
                            frozen.complete(registry.freeze());
                        } catch (RuntimeException failure) {
                            frozen.completeExceptionally(failure);
                        }
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        logger.addHandler(observer);
        try {
            registry.add("timer", Duration.ofMillis(1), ThrowingTimerHandler.class, null);
            var due = executor.due.poll(2, TimeUnit.SECONDS);
            assertNotNull(due);
            due.run();
            var timers = frozen.get(2, TimeUnit.SECONDS).timers();
            assertEquals(1, timers.size());
            assertTrue(timers.getFirst().nextScheduledAt().isPresent());
            assertTrue(timers.getFirst().pendingTick().isEmpty());
        } finally {
            logger.removeHandler(observer);
            registry.close();
            executor.shutdownNow();
        }
    }

    @Test
    void failureObserverSeesStoppedTimerRemoved() throws Exception {
        var executor = new ZLinkRelocatedTimerRebindTest.ManualScheduler();
        CompletableFuture<ZLinkSpotTimerRegistry.FrozenTimers> frozen = new CompletableFuture<>();
        ZLinkSpotTimerRegistry registry =
                new ZLinkSpotTimerRegistry(
                        "spot",
                        executor,
                        ignored -> new ThrowingTimerHandler(new AtomicInteger()),
                        List.of(),
                        "stop-freeze-observer",
                        (timerName, operation) -> operation.get());
        registry.setSpot(new TestSpot());
        Logger logger = Logger.getLogger(ZLinkSpotTimerRegistry.class.getName());
        Handler observer =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        if (!record.getMessage().contains("source=stop-freeze-observer")) return;
                        try {
                            frozen.complete(registry.freeze());
                        } catch (RuntimeException failure) {
                            frozen.completeExceptionally(failure);
                        }
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        logger.addHandler(observer);
        try {
            registry.add(
                    "timer",
                    Duration.ofMillis(1),
                    ThrowingTimerHandler.class,
                    new ZLinkTimerOptions(ZLinkTimerOverrunPolicy.SKIP_LATE_TICKS, 1, true));
            var due = executor.due.poll(2, TimeUnit.SECONDS);
            assertNotNull(due);
            due.run();
            assertTrue(frozen.get(2, TimeUnit.SECONDS).timers().isEmpty());
        } finally {
            logger.removeHandler(observer);
            registry.close();
            executor.shutdownNow();
        }
    }

    @Test
    void relocationEnvelopeRejectsTrailingBytes() {
        ZLinkFrameworkException failure =
                assertThrows(
                        ZLinkFrameworkException.class,
                        () ->
                                ZLinkSpotTimerRelocationEnvelope.decode(
                                        new byte[] {0, 1, 2, 3},
                                        ignored -> PreviousTimerHandler.class));
        //  Spec 32-framework-error-model:42 — an unverifiable relocation payload
        //  is DataLost, not a configuration error.
        assertEquals(ZLinkFrameworkErrorKind.DATA_LOST, failure.kind());
    }

    public static final class TimerHandler {
        private final CountDownLatch handled;
        private final AtomicBoolean enteredDispatch;

        TimerHandler(CountDownLatch handled, AtomicBoolean enteredDispatch) {
            this.handled = handled;
            this.enteredDispatch = enteredDispatch;
        }

        public void handle(ZLinkSpot<?> spot, ZLinkTimerTick tick) {
            if (enteredDispatch.get()) {
                handled.countDown();
            }
        }
    }

    public static final class CountingTimerHandler {
        private final CountDownLatch handled;

        CountingTimerHandler(CountDownLatch handled) {
            this.handled = handled;
        }

        public void handle(ZLinkSpot<?> spot, ZLinkTimerTick tick) {
            handled.countDown();
        }
    }

    public static final class BlockingTimerHandler {
        private final CountDownLatch started;
        private final CompletionStage<Void> release;

        BlockingTimerHandler(CountDownLatch started, CompletionStage<Void> release) {
            this.started = started;
            this.release = release;
        }

        public CompletionStage<Void> handle(ZLinkSpot<?> spot, ZLinkTimerTick tick) {
            started.countDown();
            return release;
        }
    }

    public static final class ThrowingTimerHandler {
        private final AtomicInteger ticks;

        ThrowingTimerHandler(AtomicInteger ticks) {
            this.ticks = ticks;
        }

        public void handle(ZLinkSpot<?> spot, ZLinkTimerTick tick) {
            ticks.incrementAndGet();
            throw new RuntimeException("timer handler failure");
        }
    }

    public static final class PreviousTimerHandler {
        private final AtomicBoolean handled;

        PreviousTimerHandler(AtomicBoolean handled) {
            this.handled = handled;
        }

        public void handle(ZLinkSpot<?> spot, ZLinkTimerTick tick) {
            handled.set(true);
        }
    }

    public static final class ReplacementTimerHandler {
        private final CountDownLatch handled;

        ReplacementTimerHandler(CountDownLatch handled) {
            this.handled = handled;
        }

        public void handle(ZLinkSpot<?> spot, ZLinkTimerTick tick) {
            handled.countDown();
        }
    }

    public static final class RestoredTimerHandler {
        private final CountDownLatch handled;
        private final AtomicReference<ZLinkTimerTick> tick;

        RestoredTimerHandler(CountDownLatch handled, AtomicReference<ZLinkTimerTick> tick) {
            this.handled = handled;
            this.tick = tick;
        }

        public void handle(ZLinkSpot<?> spot, ZLinkTimerTick value) {
            if (tick.compareAndSet(null, value)) {
                handled.countDown();
            }
        }
    }

    private static final class FailingCancelScheduledExecutor extends ScheduledThreadPoolExecutor {
        private final RuntimeException failure;

        FailingCancelScheduledExecutor(RuntimeException failure) {
            super(1);
            this.failure = failure;
        }

        @Override
        public ScheduledFuture<?> schedule(Runnable command, long delay, TimeUnit unit) {
            return new FailingCancelScheduledFuture(super.schedule(command, delay, unit), failure);
        }
    }

    private static final class FailingCancelScheduledFuture implements ScheduledFuture<Object> {
        private final ScheduledFuture<?> delegate;
        private final RuntimeException failure;

        FailingCancelScheduledFuture(ScheduledFuture<?> delegate, RuntimeException failure) {
            this.delegate = delegate;
            this.failure = failure;
        }

        @Override
        public boolean cancel(boolean mayInterruptIfRunning) {
            delegate.cancel(mayInterruptIfRunning);
            throw failure;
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
