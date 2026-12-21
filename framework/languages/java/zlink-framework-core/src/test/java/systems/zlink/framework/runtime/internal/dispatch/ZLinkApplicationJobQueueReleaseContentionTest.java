package systems.zlink.framework.runtime.internal.dispatch;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordedFrame;
import jdk.jfr.consumer.RecordingFile;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Verifies that concurrent {@link ZLinkApplicationJobQueue.Permit#close()} calls take the lock-free
 * Dekker fast path when no waiters, pause pressure, or close are active, and preserve zero
 * lost-wakeups and permit invariants under contention.
 */
final class ZLinkApplicationJobQueueReleaseContentionTest {
    private static final int THREADS = 4;
    private static final int PERMITS_PER_THREAD = 20_000;
    private static final int TOTAL_PERMITS = THREADS * PERMITS_PER_THREAD;

    @Test
    void concurrentReleaseDoesNotEnterQueueMonitor() throws Exception {
        // Use a high limit (2x total permits) with default 80% pause threshold so pressure stays
        // RUNNING and waiters remain empty throughout the concurrent release burst.
        try (var queue =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(TOTAL_PERMITS * 2L),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(
                                THREADS, null, null, null))) {
            int reserved = queue.reserveRotationBudget(TOTAL_PERMITS);
            assertEquals(TOTAL_PERMITS, reserved);
            ZLinkApplicationJobQueue.Permit[] permits =
                    new ZLinkApplicationJobQueue.Permit[TOTAL_PERMITS];
            for (int i = 0; i < TOTAL_PERMITS; i++) {
                permits[i] = queue.takeRotationPermit();
                permits[i].queued();
            }

            CyclicBarrier barrier = new CyclicBarrier(THREADS);
            AtomicReference<Throwable> failure = new AtomicReference<>();
            Thread[] workers = new Thread[THREADS];

            Path file = Files.createTempFile("zlink-release-contention-", ".jfr");
            long monitorEnters = 0;
            try {
                try (var recording = new Recording()) {
                    recording
                            .enable("jdk.JavaMonitorEnter")
                            .withThreshold(Duration.ZERO)
                            .withStackTrace();
                    recording.start();
                    try {
                        for (int t = 0; t < THREADS; t++) {
                            final int start = t * PERMITS_PER_THREAD;
                            final int end = start + PERMITS_PER_THREAD;
                            workers[t] =
                                    new Thread(
                                            () -> {
                                                try {
                                                    barrier.await();
                                                    for (int i = start; i < end; i++) {
                                                        permits[i].close();
                                                    }
                                                } catch (Throwable ex) {
                                                    failure.compareAndSet(null, ex);
                                                }
                                            },
                                            "release-worker-" + t);
                            workers[t].start();
                        }
                        for (Thread worker : workers) {
                            worker.join();
                        }
                    } finally {
                        recording.stop();
                        recording.dump(file);
                    }
                }
                if (failure.get() != null) {
                    throw new AssertionError("worker failed", failure.get());
                }

                String queueOwner = ZLinkApplicationJobQueue.class.getName();
                try (var reader = new RecordingFile(file)) {
                    while (reader.hasMoreEvents()) {
                        var event = reader.readEvent();
                        if (!"jdk.JavaMonitorEnter".equals(event.getEventType().getName())
                                || event.getStackTrace() == null) {
                            continue;
                        }
                        for (RecordedFrame frame : event.getStackTrace().getFrames()) {
                            if (queueOwner.equals(frame.getMethod().getType().getName())
                                    && "release".equals(frame.getMethod().getName())) {
                                monitorEnters++;
                                break;
                            }
                        }
                    }
                }
            } finally {
                Files.deleteIfExists(file);
            }

            var endSnapshot = queue.snapshot();
            assertEquals(0L, endSnapshot.reservedSupplyPermits());
            assertEquals(0L, endSnapshot.queuedApplicationJobs());
            assertEquals(0L, endSnapshot.permitsInUse());

            System.out.printf(
                    "RELEASE_CONTENTION threads=%d permits=%d monitorEnters=%d%n",
                    THREADS, TOTAL_PERMITS, monitorEnters);
            assertEquals(
                    0L,
                    monitorEnters,
                    "ZLinkApplicationJobQueue.release() must have 0 monitor contention events");
        }
    }

    @Test
    void dekkerStressAcquireReleaseQueuedAbandonAndSnapshotNeverLoseWakeup() throws Exception {
        final int capacity = 16;
        final int rounds = 200;
        final int waitersPerRound = 8;

        for (int r = 0; r < rounds; r++) {
            try (var queue =
                    new ZLinkApplicationJobQueue(
                            ZLinkApplicationJobQueueProfile.BALANCED,
                            OptionalLong.of(capacity),
                            new ZLinkApplicationJobQueue.ProcessorCandidates(
                                    THREADS, null, null, null),
                            90,
                            50)) {
                int reserved = queue.reserveRotationBudget(capacity);
                assertEquals(capacity, reserved);
                ZLinkApplicationJobQueue.Permit[] permits =
                        new ZLinkApplicationJobQueue.Permit[capacity];
                for (int i = 0; i < capacity; i++) {
                    permits[i] = queue.takeRotationPermit();
                }

                CyclicBarrier barrier = new CyclicBarrier(4);
                AtomicReference<Throwable> failure = new AtomicReference<>();
                List<CompletableFuture<ZLinkApplicationJobQueue.Permit>> pending =
                        new ArrayList<>(waitersPerRound);
                for (int i = 0; i < waitersPerRound; i++) {
                    pending.add(new CompletableFuture<>());
                }

                Thread acquirer =
                        new Thread(
                                () -> {
                                    try {
                                        barrier.await();
                                        for (int i = 0; i < waitersPerRound; i++) {
                                            var stage =
                                                    queue.acquire(
                                                            ZLinkApplicationJobQueue.Origin.REMOTE);
                                            final int idx = i;
                                            stage.whenComplete(
                                                    (p, err) -> {
                                                        if (err != null) {
                                                            pending.get(idx)
                                                                    .completeExceptionally(err);
                                                        } else {
                                                            pending.get(idx).complete(p);
                                                        }
                                                    });
                                        }
                                    } catch (Throwable ex) {
                                        failure.compareAndSet(null, ex);
                                    }
                                },
                                "dekker-acquirer");
                Thread releaser =
                        new Thread(
                                () -> {
                                    try {
                                        barrier.await();
                                        for (int i = 0; i < capacity; i++) {
                                            if ((i & 1) == 0) {
                                                permits[i].queued();
                                                permits[i].close();
                                            } else {
                                                permits[i].abandonReservation();
                                            }
                                        }
                                    } catch (Throwable ex) {
                                        failure.compareAndSet(null, ex);
                                    }
                                },
                                "dekker-releaser");
                Thread inspector =
                        new Thread(
                                () -> {
                                    try {
                                        barrier.await();
                                        for (int i = 0; i < 64; i++) {
                                            var snap = queue.snapshot();
                                            assertEquals(
                                                    snap.permitsInUse(),
                                                    snap.reservedSupplyPermits()
                                                            + snap.queuedApplicationJobs(),
                                                    "invariant broken: " + snap);
                                        }
                                    } catch (Throwable ex) {
                                        failure.compareAndSet(null, ex);
                                    }
                                },
                                "dekker-inspector");
                Thread closer =
                        new Thread(
                                () -> {
                                    try {
                                        barrier.await();
                                        // Only release waiter permits; do not close mid-round here
                                        // so all waiters must be granted with zero lost wakeups.
                                        for (var f : pending) {
                                            var p = f.get(5, TimeUnit.SECONDS);
                                            p.close();
                                        }
                                    } catch (Throwable ex) {
                                        failure.compareAndSet(null, ex);
                                    }
                                },
                                "dekker-closer");

                acquirer.start();
                releaser.start();
                inspector.start();
                closer.start();
                acquirer.join();
                releaser.join();
                inspector.join();
                closer.join();

                if (failure.get() != null) {
                    throw new AssertionError("dekker round " + r + " failed", failure.get());
                }
                var end = queue.snapshot();
                assertEquals(0L, end.reservedSupplyPermits());
                assertEquals(0L, end.queuedApplicationJobs());
                assertEquals(0L, end.permitsInUse());
                assertTrue(end.capacityWaiters() == 0L);
            }
        }
    }

    @Test
    void pausedPressureReleaseTransitionIsNeverLostUnderConcurrentAcquire() throws Exception {
        final int rounds = 500;
        for (int r = 0; r < rounds; r++) {
            final int round = r;
            try (var queue =
                    new ZLinkApplicationJobQueue(
                            ZLinkApplicationJobQueueProfile.BALANCED,
                            OptionalLong.of(10),
                            new ZLinkApplicationJobQueue.ProcessorCandidates(
                                    THREADS, null, null, null),
                            80,
                            60)) {
                int reserved = queue.reserveRotationBudget(8);
                assertEquals(8, reserved);
                ZLinkApplicationJobQueue.Permit[] held = new ZLinkApplicationJobQueue.Permit[8];
                for (int i = 0; i < 8; i++) {
                    held[i] = queue.takeRotationPermit();
                    held[i].queued();
                }
                assertEquals(
                        systems.zlink.framework.monitoring.ZLinkApplicationJobQueuePressureState
                                .PAUSED,
                        queue.snapshot().pressureState());

                // Drop from 8 -> 7 (still PAUSED; resume threshold is 6).
                held[7].close();
                assertEquals(7L, queue.snapshot().permitsInUse());
                assertEquals(
                        systems.zlink.framework.monitoring.ZLinkApplicationJobQueuePressureState
                                .PAUSED,
                        queue.snapshot().pressureState());

                // Race releasing held[6] (7 -> 6) against acquiring a permit (6 -> 7 or 7 -> 8).
                // Because release() must subtract under lock while PAUSED, snapshot must never
                // observe 6+PAUSED and PAUSED -> RUNNING must never be lost once usage <= 6.
                CyclicBarrier barrier = new CyclicBarrier(2);
                AtomicReference<Throwable> failure = new AtomicReference<>();
                AtomicReference<ZLinkApplicationJobQueue.Permit> reacquired =
                        new AtomicReference<>();
                Thread releaser =
                        new Thread(
                                () -> {
                                    try {
                                        barrier.await();
                                        held[6].close();
                                    } catch (Throwable ex) {
                                        failure.compareAndSet(null, ex);
                                    }
                                },
                                "pressure-releaser");
                Thread acquirer =
                        new Thread(
                                () -> {
                                    try {
                                        barrier.await();
                                        var p =
                                                queue.acquire(
                                                                ZLinkApplicationJobQueue.Origin
                                                                        .REMOTE)
                                                        .toCompletableFuture()
                                                        .get(5, TimeUnit.SECONDS);
                                        reacquired.set(p);
                                        var snap = queue.snapshot();
                                        assertTrue(
                                                !(snap.permitsInUse() <= 6L
                                                        && snap.pressureState()
                                                                == systems.zlink.framework
                                                                        .monitoring
                                                                        .ZLinkApplicationJobQueuePressureState
                                                                        .PAUSED),
                                                "observed impossible 6+PAUSED in round "
                                                        + round
                                                        + ": "
                                                        + snap);
                                    } catch (Throwable ex) {
                                        failure.compareAndSet(null, ex);
                                    }
                                },
                                "pressure-acquirer");
                releaser.start();
                acquirer.start();
                releaser.join();
                acquirer.join();
                if (failure.get() != null) {
                    throw new AssertionError("pressure round " + r + " failed", failure.get());
                }

                // Return the reacquired permit so usage is exactly 6 (resume threshold).
                reacquired.get().close();
                var atResume = queue.snapshot();
                assertEquals(6L, atResume.permitsInUse());
                assertEquals(
                        systems.zlink.framework.monitoring.ZLinkApplicationJobQueuePressureState
                                .RUNNING,
                        atResume.pressureState(),
                        "PAUSED -> RUNNING transition lost at permitsInUse=6 in round " + r);
                assertTrue(
                        queue.pressureMetrics().runningTransitionCount() >= 1L,
                        "runningTransitionCount must record PAUSED -> RUNNING in round " + r);

                for (int i = 0; i < 6; i++) {
                    held[i].close();
                }
                assertEquals(0L, queue.snapshot().permitsInUse());
            }
        }
    }
}
