package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.testing.ZLinkLocationStoreTestAdapter;

import java.time.Duration;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

final class ZLinkLocationRuntimeShutdownScheduleTest {
    @Test
    void
            withinRenewTimeoutAfterCloseFailsStageWithShuttingDownInsteadOfThrowingRejectedExecution() {
        var clock = new AtomicLong(1L);
        var scheduler = new ScheduledThreadPoolExecutor(1);
        var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(
                                new ZLinkLocationStoreTestAdapter() {}),
                        "shutdown-schedule-owner",
                        Duration.ofSeconds(15),
                        Duration.ofSeconds(1),
                        Duration.ofSeconds(5),
                        clock::get,
                        scheduler);
        runtime.close();

        var stage = runtime.withinRenewTimeout(new CompletableFuture<Void>());
        var thrown =
                assertThrows(CompletionException.class, () -> stage.toCompletableFuture().join());
        var error = assertInstanceOf(ZLinkFrameworkException.class, thrown.getCause());
        assertEquals(ZLinkFrameworkErrorKind.SHUTTING_DOWN, error.kind());
    }

    @Test
    void withinRenewTimeoutRacingWithCloseBeforeScheduleFailsStageWithShuttingDown() {
        var clock = new AtomicLong(1L);
        var runtimeRef = new AtomicReference<ZLinkLocationRuntime>();
        var closeOnSchedule = new AtomicBoolean(true);
        var scheduler =
                new ScheduledThreadPoolExecutor(1) {
                    @Override
                    public <V> ScheduledFuture<V> schedule(
                            Callable<V> callable, long delay, TimeUnit unit) {
                        if (closeOnSchedule.compareAndSet(true, false)) {
                            runtimeRef.get().close();
                        }
                        return super.schedule(callable, delay, unit);
                    }
                };
        var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(
                                new ZLinkLocationStoreTestAdapter() {}),
                        "shutdown-race-owner",
                        Duration.ofSeconds(15),
                        Duration.ofSeconds(1),
                        Duration.ofSeconds(5),
                        clock::get,
                        scheduler);
        runtimeRef.set(runtime);
        try {
            var stage = runtime.withinRenewTimeout(new CompletableFuture<Void>());
            var thrown =
                    assertThrows(
                            CompletionException.class, () -> stage.toCompletableFuture().join());
            var error = assertInstanceOf(ZLinkFrameworkException.class, thrown.getCause());
            assertEquals(ZLinkFrameworkErrorKind.SHUTTING_DOWN, error.kind());
        } finally {
            runtime.close();
        }
    }

    @Test
    void withinRenewTimeoutRethrowsNonShutdownRejection() {
        var clock = new AtomicLong(1L);
        var expected = new RejectedExecutionException("queue full");
        var scheduler =
                new ScheduledThreadPoolExecutor(1) {
                    @Override
                    public <V> ScheduledFuture<V> schedule(
                            Callable<V> callable, long delay, TimeUnit unit) {
                        throw expected;
                    }
                };
        try (var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(
                                new ZLinkLocationStoreTestAdapter() {}),
                        "non-shutdown-rejection-owner",
                        Duration.ofSeconds(15),
                        Duration.ofSeconds(1),
                        Duration.ofSeconds(5),
                        clock::get,
                        scheduler)) {
            var thrown =
                    assertThrows(
                            RejectedExecutionException.class,
                            () -> runtime.withinRenewTimeout(new CompletableFuture<Void>()));
            assertSame(expected, thrown);
        }
    }

    @Test
    void withinRenewTimeoutAlreadyScheduledFailsWithShuttingDownOnClose() {
        var clock = new AtomicLong(1L);
        var scheduler = new ScheduledThreadPoolExecutor(1);
        var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(
                                new ZLinkLocationStoreTestAdapter() {}),
                        "already-scheduled-close-owner",
                        Duration.ofSeconds(15),
                        Duration.ofSeconds(1),
                        Duration.ofSeconds(30),
                        clock::get,
                        scheduler);
        var pendingStoreOp = new CompletableFuture<String>();
        var stage = runtime.withinRenewTimeout(pendingStoreOp).toCompletableFuture();
        assertFalse(stage.isDone());

        runtime.close();

        var thrown =
                assertThrows(
                        CompletionException.class,
                        () -> stage.orTimeout(2, TimeUnit.SECONDS).join());
        var error = assertInstanceOf(ZLinkFrameworkException.class, thrown.getCause());
        assertEquals(ZLinkFrameworkErrorKind.SHUTTING_DOWN, error.kind());

        // A late Store response after close must not overwrite the SHUTTING_DOWN failure.
        pendingStoreOp.complete("late-success");
        var thrownAfterLate = assertThrows(CompletionException.class, stage::join);
        assertEquals(
                ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                assertInstanceOf(ZLinkFrameworkException.class, thrownAfterLate.getCause()).kind());
    }

    @Test
    void withinRenewTimeoutRemovesCompletedEntryImmediately() {
        var clock = new AtomicLong(1L);
        var scheduler = new ScheduledThreadPoolExecutor(1);
        try (var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(
                                new ZLinkLocationStoreTestAdapter() {}),
                        "cleanup-after-complete-owner",
                        Duration.ofSeconds(15),
                        Duration.ofSeconds(1),
                        Duration.ofSeconds(30),
                        clock::get,
                        scheduler)) {
            var pendingStoreOp = new CompletableFuture<String>();
            var stage = runtime.withinRenewTimeout(pendingStoreOp).toCompletableFuture();
            assertEquals(1, runtime.pendingDeadlineCompletionCount());

            pendingStoreOp.complete("done");
            assertEquals("done", stage.join());
            assertEquals(0, runtime.pendingDeadlineCompletionCount());
        }
    }
}
