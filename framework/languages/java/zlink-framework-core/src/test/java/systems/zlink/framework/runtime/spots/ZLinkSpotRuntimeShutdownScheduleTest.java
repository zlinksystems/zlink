package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;

import java.time.Instant;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

final class ZLinkSpotRuntimeShutdownScheduleTest {
    @Test
    void closeAsyncKeepsTimerExecutorOpenUntilInfrastructureTasksFinish() throws Exception {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(new ZLinkInMemoryLocationRepository());
        options.addRouteMesh("close-infra-timer")
                .listen("inproc://close-infra-timer-" + System.nanoTime())
                .objects()
                .server();
        try (var framework = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            var host = ZLinkFrameworkRuntimeTestAccess.spots(framework);
            var infra = (ExecutorService) host.infrastructureExecutor();
            var started = new CountDownLatch(1);
            var infraShutdownObserved = new AtomicBoolean();
            var cleanupRanImmediately = new AtomicBoolean();
            var scheduleFailure = new AtomicReference<Throwable>();
            var taskFinished = new CountDownLatch(1);
            infra.execute(
                    () -> {
                        started.countDown();
                        try {
                            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                            while (!infra.isShutdown() && System.nanoTime() < deadline) {
                                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
                            }
                            if (infra.isShutdown()) {
                                infraShutdownObserved.set(true);
                                host.scheduleRelocationCleanup(
                                        Instant.now().plusSeconds(30),
                                        Instant.now(),
                                        () -> cleanupRanImmediately.set(true));
                            }
                        } catch (Throwable failure) {
                            scheduleFailure.set(failure);
                        } finally {
                            taskFinished.countDown();
                        }
                    });
            assertTrue(started.await(5, TimeUnit.SECONDS));
            host.closeAsync().toCompletableFuture().orTimeout(10, TimeUnit.SECONDS).join();
            assertTrue(taskFinished.await(5, TimeUnit.SECONDS));
            assertNull(scheduleFailure.get(), () -> "unexpected failure: " + scheduleFailure.get());
            assertTrue(
                    infraShutdownObserved.get(),
                    "infrastructureExecutor did not shut down within 5s");
            assertFalse(
                    cleanupRanImmediately.get(),
                    "relocation cleanup ran immediately; timerExecutor was shut down before"
                            + " infrastructureExecutor finished");
        }
    }

    @Test
    void scheduleHelpersPreserveRetentionDelayDuringBeginCloseAndFinishCleanupAfterShutdown() {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(new ZLinkInMemoryLocationRepository());
        options.addRouteMesh("close-schedule-helpers")
                .listen("inproc://close-schedule-helpers-" + System.nanoTime())
                .objects()
                .server();
        try (var framework = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            var host = ZLinkFrameworkRuntimeTestAccess.spots(framework);

            // beginClose() marks closing=true while timerExecutor is still open:
            // idle check may be skipped, but relocation cleanup must keep its retention delay.
            host.beginClose();
            assertNull(host.scheduleInstanceSpotIdleCheck(() -> {}, TimeUnit.SECONDS.toNanos(1)));
            var delayedCleanupRan = new AtomicBoolean();
            host.scheduleRelocationCleanup(
                    Instant.now().plusSeconds(30),
                    Instant.now(),
                    () -> delayedCleanupRan.set(true));
            assertFalse(
                    delayedCleanupRan.get(),
                    "relocation cleanup must not run immediately while timerExecutor is still open");

            // After closeAsync() shuts down timerExecutor:
            // idle check returns null, relocation cleanup runs immediately, and actor join
            // preparation expiry still propagates RejectedExecutionException for caller cleanup.
            host.closeAsync().toCompletableFuture().orTimeout(10, TimeUnit.SECONDS).join();

            assertNull(host.scheduleInstanceSpotIdleCheck(() -> {}, TimeUnit.SECONDS.toNanos(1)));

            var cleanupRan = new AtomicBoolean();
            host.scheduleRelocationCleanup(
                    Instant.now().plusSeconds(5), Instant.now(), () -> cleanupRan.set(true));
            assertTrue(cleanupRan.get(), "relocation cleanup must not be silently dropped");

            assertThrows(
                    RejectedExecutionException.class,
                    () ->
                            host.scheduleActorJoinPreparationExpiry(
                                    Instant.now().plusSeconds(5), () -> {}));
        }
    }
}
