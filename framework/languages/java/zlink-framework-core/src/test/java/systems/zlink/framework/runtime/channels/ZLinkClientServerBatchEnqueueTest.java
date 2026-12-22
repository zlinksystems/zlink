package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.messaging.ReceivedTesting;
import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.drain.ZLinkMeshDrainCoordinator;
import systems.zlink.internal.ContractAccess;

import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Verifies batch enqueue behavior for ClientServer records in {@link
 * ZLinkApplicationExecutionScheduler.Owner#offerClientServerBatch(List)} and leak-free rejection
 * when admission is sealed.
 */
final class ZLinkClientServerBatchEnqueueTest {
    private static final int BATCH_SIZE = 32;
    private static final CompletableFuture<Void> DONE = CompletableFuture.completedFuture(null);

    private static final class RecordingExecutor extends AbstractExecutorService {
        final ArrayList<Runnable> submitted = new ArrayList<>();
        private boolean shutdown;

        @Override
        public void execute(Runnable command) {
            submitted.add(command);
        }

        @Override
        public void shutdown() {
            shutdown = true;
        }

        @Override
        public List<Runnable> shutdownNow() {
            shutdown = true;
            var remaining = List.copyOf(submitted);
            submitted.clear();
            return remaining;
        }

        @Override
        public boolean isShutdown() {
            return shutdown;
        }

        @Override
        public boolean isTerminated() {
            return shutdown && submitted.isEmpty();
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit) {
            return isTerminated();
        }
    }

    @Test
    void offerClientServerBatchEnqueuesAllRecordsBeforeWakingAndPreservesFifo() throws Exception {
        var executor = new RecordingExecutor();
        var submitted = executor.submitted;
        var scheduler = new ZLinkApplicationExecutionScheduler(executor, 1);
        var owner = scheduler.register();
        try (var queue =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(BATCH_SIZE * 2L),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, 1))) {
            var order = new ArrayList<Integer>(BATCH_SIZE);
            var batch = new ArrayList<ZLinkApplicationExecutionScheduler.ChannelRecord>(BATCH_SIZE);
            var expected = new ArrayList<Integer>(BATCH_SIZE);
            for (int i = 0; i < BATCH_SIZE; i++) {
                final int id = i;
                expected.add(id);
                var permit = queue.acquireBlocking(ZLinkApplicationJobQueue.Origin.REMOTE);
                batch.add(
                        new ZLinkApplicationExecutionScheduler.ChannelRecord(
                                null,
                                permit,
                                null,
                                null,
                                executor,
                                r -> {
                                    order.add(id);
                                    return DONE;
                                },
                                null));
            }

            assertEquals(BATCH_SIZE, owner.offerClientServerBatch(batch));
            assertEquals(1, submitted.size());
            assertEquals(0, scheduler.idle.size());

            // All permits must now be marked queued (0 reserved, 32 queued).
            var snap = queue.snapshot();
            assertEquals(0L, snap.reservedSupplyPermits());
            assertEquals(BATCH_SIZE, snap.queuedApplicationJobs());
            assertEquals(BATCH_SIZE, snap.permitsInUse());

            for (int i = 0; i < submitted.size(); i++) {
                submitted.get(i).run();
            }

            assertEquals(expected, order);
            assertEquals(1, scheduler.idle.size());
            assertTrue(scheduler.ready.isEmpty());
            assertEquals(0L, queue.snapshot().permitsInUse());
        }
    }

    @Test
    void sealedBatchRejectionReleasesAllPermitsAndDrainClaims() throws Exception {
        var executor = new RecordingExecutor();
        var submitted = executor.submitted;
        var scheduler = new ZLinkApplicationExecutionScheduler(executor, 2);
        var owner = scheduler.register();
        var drains = new ZLinkMeshDrainCoordinator(List.of("channels"));
        var rejectedCount = new AtomicInteger();

        try (var queue =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(BATCH_SIZE),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(2, null, null, 2))) {
            var batch = new ArrayList<ZLinkApplicationExecutionScheduler.ChannelRecord>(BATCH_SIZE);
            for (int i = 0; i < BATCH_SIZE; i++) {
                assertTrue(drains.tryAcquire("channels"));
                var permit = queue.acquireBlocking(ZLinkApplicationJobQueue.Origin.REMOTE);
                batch.add(
                        new ZLinkApplicationExecutionScheduler.ChannelRecord(
                                null, permit, drains, "channels", executor, r -> DONE, null));
            }

            owner.sealClosingAdmission();
            var barrier = drains.sealAndAwaitZero("channels").toCompletableFuture();
            assertFalse(barrier.isDone());

            assertEquals(0, owner.offerClientServerBatch(batch));
            assertEquals(0, submitted.size());

            for (var record : batch) {
                rejectedCount.incrementAndGet();
                record.finish(null);
            }
            batch.clear();

            assertEquals(BATCH_SIZE, rejectedCount.get());
            assertEquals(0L, queue.snapshot().permitsInUse());
            assertEquals(0L, queue.snapshot().reservedSupplyPermits());
            assertEquals(0L, queue.snapshot().queuedApplicationJobs());
            barrier.get(2, TimeUnit.SECONDS);
            assertTrue(barrier.isDone());
        }
    }

    @Test
    void flushClientServerBatchRejectsAllRecordsAndClearsEvenWhenReplyThrows() throws Exception {
        var executor = new RecordingExecutor();
        var registry = new ZLinkChannelDispatchRegistry(executor, executor, 1);
        registry.registerClientServer("orders", java.util.Map.of(), java.util.Map.of());
        var owner = registry.clientServerQueue("orders");
        var drains = new ZLinkMeshDrainCoordinator(List.of("channels"));
        var rejectedCount = new AtomicInteger();

        try (var queue =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(BATCH_SIZE),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, 1))) {
            var batch = new ArrayList<ZLinkApplicationExecutionScheduler.ChannelRecord>(BATCH_SIZE);
            for (int i = 0; i < BATCH_SIZE; i++) {
                assertTrue(drains.tryAcquire("channels"));
                var permit = queue.acquireBlocking(ZLinkApplicationJobQueue.Origin.REMOTE);
                batch.add(
                        new ZLinkApplicationExecutionScheduler.ChannelRecord(
                                null, permit, drains, "channels", executor, r -> DONE, null));
            }

            owner.sealClosingAdmission();
            var barrier = drains.sealAndAwaitZero("channels").toCompletableFuture();
            assertFalse(barrier.isDone());

            RuntimeException thrown =
                    org.junit.jupiter.api.Assertions.assertThrows(
                            IllegalStateException.class,
                            () ->
                                    registry.flushClientServerBatch(
                                            owner,
                                            batch,
                                            record -> {
                                                int idx = rejectedCount.getAndIncrement();
                                                try {
                                                    if (idx == 0) {
                                                        throw new IllegalStateException(
                                                                "first-reply-boom");
                                                    }
                                                } finally {
                                                    record.finish(null);
                                                }
                                            }));
            assertEquals("first-reply-boom", thrown.getMessage());
            assertEquals(BATCH_SIZE, rejectedCount.get());
            assertTrue(batch.isEmpty(), "batch must be cleared even when rejection throws");
            assertEquals(0L, queue.snapshot().permitsInUse());
            barrier.get(2, TimeUnit.SECONDS);
            assertTrue(barrier.isDone());
        }
    }

    @ParameterizedTest(name = "channel registered: {0}")
    @ValueSource(booleans = {true, false})
    void rejectedBatchReleasesEveryRecordWhenAllFailWithTheSameException(boolean registered)
            throws Exception {
        var executor = new RecordingExecutor();
        var registry = new ZLinkChannelDispatchRegistry(executor, executor, 1);
        if (registered) {
            registry.registerClientServer("orders", java.util.Map.of(), java.util.Map.of());
            registry.clientServerQueue("orders").sealClosingAdmission();
        }
        var shared = new IllegalStateException("reply-boom");
        var dispatcher =
                new ZLinkChannelMessageDispatcher(
                        registry,
                        null,
                        null,
                        null,
                        channel -> {
                            throw shared;
                        },
                        null);
        var drains = new ZLinkMeshDrainCoordinator(List.of("channels"));

        try (var queue =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(3),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, 1))) {
            var received = new ArrayList<Received>();
            var batch = new ArrayList<ZLinkApplicationExecutionScheduler.ChannelRecord>();
            for (int i = 0; i < 3; i++) {
                assertTrue(drains.tryAcquire("channels"));
                var permit = queue.acquireBlocking(ZLinkApplicationJobQueue.Origin.REMOTE);
                var current = new Received();
                ContractAccess.receivedPopulateRoutedSinglePart(
                        current,
                        RoutingId.from("client").toBytes(),
                        Message.from("x"),
                        0L,
                        false,
                        null,
                        null);
                received.add(current);
                batch.add(
                        new ZLinkApplicationExecutionScheduler.ChannelRecord(
                                current, permit, drains, "channels", executor, r -> DONE, null));
            }
            var barrier = drains.sealAndAwaitZero("channels").toCompletableFuture();

            var thrown =
                    assertThrows(
                            RuntimeException.class,
                            () -> dispatcher.flushClientServerBatch("orders", batch));

            assertEquals(0L, queue.snapshot().permitsInUse(), "permits");
            assertTrue(barrier.isDone(), "drain claims");
            for (var current : received) assertTrue(ReceivedTesting.isClosed(current));
            assertTrue(batch.isEmpty());
            assertSame(shared, thrown);
            assertEquals(0, shared.getSuppressed().length);
        }
    }
}
