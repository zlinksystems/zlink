package systems.zlink.framework.runtime.internal.dispatch;

import static org.junit.jupiter.api.Assertions.assertEquals;

import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordedFrame;
import jdk.jfr.consumer.RecordingFile;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.OptionalLong;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Verifies that concurrent {@link ZLinkApplicationJobQueue.Permit#queued()} calls do not contend on
 * the queue monitor lock.
 */
final class ZLinkApplicationJobQueueQueuedContentionTest {
    private static final int THREADS = 4;
    private static final int PERMITS_PER_THREAD = 20_000;
    private static final int TOTAL_PERMITS = THREADS * PERMITS_PER_THREAD;

    @Test
    void concurrentQueuedDoesNotEnterQueueMonitor() throws Exception {
        try (var queue =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(TOTAL_PERMITS),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(
                                THREADS, null, null, null))) {
            int reserved = queue.reserveRotationBudget(TOTAL_PERMITS);
            assertEquals(TOTAL_PERMITS, reserved);
            ZLinkApplicationJobQueue.Permit[] permits =
                    new ZLinkApplicationJobQueue.Permit[TOTAL_PERMITS];
            for (int i = 0; i < TOTAL_PERMITS; i++) {
                permits[i] = queue.takeRotationPermit();
            }

            CyclicBarrier barrier = new CyclicBarrier(THREADS);
            AtomicReference<Throwable> failure = new AtomicReference<>();
            Thread[] workers = new Thread[THREADS];

            Path file = Files.createTempFile("zlink-queued-contention-", ".jfr");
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
                                                        permits[i].queued();
                                                    }
                                                } catch (Throwable ex) {
                                                    failure.compareAndSet(null, ex);
                                                }
                                            },
                                            "queued-worker-" + t);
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

                String queuedOwner = ZLinkApplicationJobQueue.class.getName();
                try (var reader = new RecordingFile(file)) {
                    while (reader.hasMoreEvents()) {
                        var event = reader.readEvent();
                        if (!"jdk.JavaMonitorEnter".equals(event.getEventType().getName())
                                || event.getStackTrace() == null) {
                            continue;
                        }
                        for (RecordedFrame frame : event.getStackTrace().getFrames()) {
                            if (queuedOwner.equals(frame.getMethod().getType().getName())
                                    && "queued".equals(frame.getMethod().getName())) {
                                monitorEnters++;
                                break;
                            }
                        }
                    }
                }
            } finally {
                Files.deleteIfExists(file);
            }

            var midSnapshot = queue.snapshot();
            assertEquals(0L, midSnapshot.reservedSupplyPermits());
            assertEquals(TOTAL_PERMITS, midSnapshot.queuedApplicationJobs());
            assertEquals(TOTAL_PERMITS, midSnapshot.permitsInUse());

            for (ZLinkApplicationJobQueue.Permit permit : permits) {
                permit.close();
            }

            var endSnapshot = queue.snapshot();
            assertEquals(0L, endSnapshot.reservedSupplyPermits());
            assertEquals(0L, endSnapshot.queuedApplicationJobs());
            assertEquals(0L, endSnapshot.permitsInUse());

            System.out.printf(
                    "QUEUED_CONTENTION threads=%d permits=%d monitorEnters=%d%n",
                    THREADS, TOTAL_PERMITS, monitorEnters);
            assertEquals(
                    0L,
                    monitorEnters,
                    "ZLinkApplicationJobQueue.queued() must have 0 monitor contention events");
        }
    }

    @Test
    void concurrentQueuedReleaseAbandonAndSnapshotPreserveInvariant() throws Exception {
        final int permitsCount = 20_000;
        final int rounds = 3;
        try (var queue =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(permitsCount),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(
                                THREADS, null, null, null))) {
            for (int r = 0; r < rounds; r++) {
                int reserved = queue.reserveRotationBudget(permitsCount);
                assertEquals(permitsCount, reserved);
                ZLinkApplicationJobQueue.Permit[] permits =
                        new ZLinkApplicationJobQueue.Permit[permitsCount];
                for (int i = 0; i < permitsCount; i++) {
                    permits[i] = queue.takeRotationPermit();
                }

                CyclicBarrier barrier = new CyclicBarrier(4);
                AtomicReference<Throwable> failure = new AtomicReference<>();
                Thread queuer =
                        new Thread(
                                () -> {
                                    try {
                                        barrier.await();
                                        for (int i = 0; i < permitsCount; i++) {
                                            permits[i].queued();
                                        }
                                    } catch (Throwable ex) {
                                        failure.compareAndSet(null, ex);
                                    }
                                },
                                "stress-queuer");
                Thread releaser =
                        new Thread(
                                () -> {
                                    try {
                                        barrier.await();
                                        for (int i = 0; i < permitsCount; i++) {
                                            permits[i].close();
                                        }
                                    } catch (Throwable ex) {
                                        failure.compareAndSet(null, ex);
                                    }
                                },
                                "stress-releaser");
                Thread abandoner =
                        new Thread(
                                () -> {
                                    try {
                                        barrier.await();
                                        for (int i = 0; i < permitsCount; i++) {
                                            permits[i].abandonReservation();
                                        }
                                    } catch (Throwable ex) {
                                        failure.compareAndSet(null, ex);
                                    }
                                },
                                "stress-abandoner");
                Thread inspector =
                        new Thread(
                                () -> {
                                    try {
                                        barrier.await();
                                        for (int i = 0; i < permitsCount; i++) {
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
                                "stress-inspector");
                queuer.start();
                releaser.start();
                abandoner.start();
                inspector.start();
                queuer.join();
                releaser.join();
                abandoner.join();
                inspector.join();
                if (failure.get() != null) {
                    throw new AssertionError("stress round " + r + " failed", failure.get());
                }

                var endSnapshot = queue.snapshot();
                assertEquals(0L, endSnapshot.reservedSupplyPermits());
                assertEquals(0L, endSnapshot.queuedApplicationJobs());
                assertEquals(0L, endSnapshot.permitsInUse());
            }
        }
    }
}
