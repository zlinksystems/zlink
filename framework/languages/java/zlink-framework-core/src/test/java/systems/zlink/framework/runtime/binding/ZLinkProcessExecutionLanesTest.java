package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

final class ZLinkProcessExecutionLanesTest {
    @Test
    void blockedDiagnosticProviderDoesNotBlockNextApplicationTask() throws Exception {
        var logger = Logger.getLogger(ZLinkProcessExecutionLanes.class.getName());
        var failure = new IllegalStateException("application task failed");
        var providerEntered = new CompletableFuture<String>();
        var releaseProvider = new CompletableFuture<Void>();
        var delivered = new CompletableFuture<LogRecord>();
        var handler =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        if (record.getThrown() != failure) return;
                        providerEntered.complete(Thread.currentThread().getName());
                        releaseProvider.join();
                        delivered.complete(record);
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        logger.addHandler(handler);
        try {
            var lane = ZLinkProcessExecutionLanes.applicationLane();
            lane.execute(
                    () -> {
                        throw failure;
                    });
            var provider = providerEntered.get(5, TimeUnit.SECONDS);
            var next = new CompletableFuture<Void>();
            lane.execute(() -> next.complete(null));
            next.get(5, TimeUnit.SECONDS);
            assertFalse(
                    delivered.isDone(), "the provider is still blocked when the next task runs");
            releaseProvider.complete(null);
            var record = delivered.get(5, TimeUnit.SECONDS);
            assertEquals(Level.SEVERE, record.getLevel());
            assertEquals("application dispatch failed", record.getMessage());
            assertSame(failure, record.getThrown());
            assertEquals("zlink-process-telemetry", provider);
        } finally {
            releaseProvider.complete(null);
            logger.removeHandler(handler);
        }
    }

    @Test
    void topologiesShareInfrastructureWithoutBlockingEachOthersApplicationLane() throws Exception {
        var blockedTopology = ZLinkProcessExecutionLanes.applicationLane();
        var progressingTopology = ZLinkProcessExecutionLanes.applicationLane();
        assertNotSame(blockedTopology, progressingTopology);
        CompletableFuture<Void> release = new CompletableFuture<>();
        CompletableFuture<Void> blockedStarted = new CompletableFuture<>();
        CompletableFuture<Void> progressed = new CompletableFuture<>();

        blockedTopology.execute(
                () -> {
                    blockedStarted.complete(null);
                    release.join();
                });
        blockedStarted.get(3, TimeUnit.SECONDS);
        progressingTopology.execute(() -> progressed.complete(null));

        var deadlineRan = new CompletableFuture<Void>();
        ZLinkExecutionSubmission.scheduleAfter(
                () -> deadlineRan.complete(null), 0, TimeUnit.NANOSECONDS);

        progressed.get(3, TimeUnit.SECONDS);
        deadlineRan.get(3, TimeUnit.SECONDS);
        release.complete(null);
    }
}
