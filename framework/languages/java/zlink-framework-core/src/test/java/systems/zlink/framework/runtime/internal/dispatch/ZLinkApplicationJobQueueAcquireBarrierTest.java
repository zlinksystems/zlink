package systems.zlink.framework.runtime.internal.dispatch;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;

import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

final class ZLinkApplicationJobQueueAcquireBarrierTest {
    @Test
    void acquireAndPublishNeverLosesWakeupWhenQueuedRaisesMemoryDuringRegistration()
            throws Exception {
        // One job with payload 2048 B charges 4096 + 4096 = 8192 B, reaching the 8192 B cap.
        int iterations = 1_500;
        var pool = Executors.newFixedThreadPool(2);
        var lost = new AtomicInteger();
        try {
            for (int i = 0; i < iterations; i++) {
                try (var queue =
                        ZLinkApplicationJobQueueTesting.withMemoryLimit(
                                ZLinkApplicationJobQueueProfile.BALANCED,
                                OptionalLong.of(4),
                                new ZLinkApplicationJobQueue.ProcessorCandidates(
                                        1, null, null, null),
                                100,
                                0,
                                8192L)) {
                    var reserved =
                            queue.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                                    .toCompletableFuture()
                                    .join();
                    reserved.setPayloadBytes(2048L);
                    var gate = new CyclicBarrier(2);
                    var producer =
                            pool.submit(
                                    () -> {
                                        gate.await();
                                        reserved.queued();
                                        reserved.close();
                                        return null;
                                    });
                    var consumer =
                            pool.submit(
                                    () -> {
                                        gate.await();
                                        return queue.acquireAndPublish(
                                                        ZLinkApplicationJobQueue.Origin.LOCAL,
                                                        0L,
                                                        task -> {
                                                            task.run();
                                                            return CompletableFuture
                                                                    .completedFuture(null);
                                                        },
                                                        permit -> {
                                                            permit.close();
                                                            return CompletableFuture
                                                                    .completedFuture("ok");
                                                        })
                                                .toCompletableFuture();
                                    });
                    producer.get(3, TimeUnit.SECONDS);
                    var completion = consumer.get(3, TimeUnit.SECONDS);
                    try {
                        assertEquals("ok", completion.get(1, TimeUnit.SECONDS));
                    } catch (java.util.concurrent.TimeoutException timeout) {
                        lost.incrementAndGet();
                        break;
                    }
                    assertEquals(0L, queue.queuedApplicationJobs());
                    assertEquals(0L, queue.jobMemoryBytes());
                }
            }
        } finally {
            pool.shutdownNow();
        }
        assertTrue(lost.get() == 0, "lost wakeup observed in acquireAndPublish: " + lost.get());
    }
}
