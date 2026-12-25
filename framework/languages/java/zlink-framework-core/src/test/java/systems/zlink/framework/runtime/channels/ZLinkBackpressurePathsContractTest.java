package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.sockets.ReceiveFlowState;
import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;
import systems.zlink.framework.monitoring.ZLinkApplicationJobQueuePressureState;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRequestResult;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueueTesting;

import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Contract tests for receive loops, scheduler lock discipline, and cross-host independence under
 * the new application job queue spec (spec 04 §1, §3, §6, §10).
 */
final class ZLinkBackpressurePathsContractTest {
    @Test
    void serverKeepsReceivingBeyondJobLimitAndTransitionsToPaused() throws Exception {
        try (var queue =
                ZLinkApplicationJobQueueTesting.withMemoryLimit(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null),
                        80,
                        60,
                        1024L * 1024L)) {
            List<ReceiveFlowState> applied =
                    java.util.Collections.synchronizedList(new java.util.ArrayList<>());
            try (var reg = queue.registerReceiveFlowTarget(applied::add);
                    var loops = new ZLinkChannelReceiveLoops(queue)) {
                ZLinkChannelReceiveLoopsApplicationJobQueueTest.FakeRouter router =
                        new ZLinkChannelReceiveLoopsApplicationJobQueueTest.FakeRouter();
                router.inbound.add(msg("m1"));
                router.inbound.add(msg("m2"));
                router.inbound.add(msg("m3"));
                CountDownLatch receivedAll = new CountDownLatch(3);
                List<ZLinkApplicationJobQueue.Permit> held =
                        java.util.Collections.synchronizedList(new java.util.ArrayList<>());

                loops.startRequest(
                        router,
                        (received, permit) -> {
                            permit.queued();
                            held.add(permit);
                            receivedAll.countDown();
                            return false;
                        },
                        error -> {
                            throw new AssertionError(error);
                        });

                assertTrue(receivedAll.await(5, TimeUnit.SECONDS));
                assertEquals(3, queue.queuedApplicationJobs());
                assertEquals(
                        ZLinkApplicationJobQueuePressureState.PAUSED,
                        queue.snapshot().pressureState());
                assertTrue(applied.contains(ReceiveFlowState.PAUSED));
                held.forEach(ZLinkApplicationJobQueue.Permit::close);
                assertEquals(0, queue.queuedApplicationJobs());
                assertEquals(0L, queue.jobMemoryBytes());
            }
        }
    }

    @Test
    void batchOfferDoesNotHoldSchedulerLockDuringReceiveFlowApply() {
        try (var queue =
                ZLinkApplicationJobQueueTesting.withMemoryLimit(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null),
                        80,
                        60,
                        1024L * 1024L)) {
            var scheduler = new ZLinkApplicationExecutionScheduler(task -> {}, 1);
            var owner = scheduler.register();
            AtomicBoolean heldLockDuringApply = new AtomicBoolean();
            AtomicBoolean pausedSeen = new AtomicBoolean();
            try (var reg =
                    queue.registerReceiveFlowTarget(
                            state -> {
                                if (state == ReceiveFlowState.PAUSED) {
                                    pausedSeen.set(true);
                                    heldLockDuringApply.set(Thread.holdsLock(scheduler));
                                }
                            })) {
                var permit = queue.reserveAvailable(ZLinkApplicationJobQueue.Origin.REMOTE);
                var record =
                        new ZLinkApplicationExecutionScheduler.ChannelRecord(
                                new Received(),
                                permit,
                                null,
                                "ch",
                                task -> {},
                                ignored -> CompletableFuture.completedFuture(null),
                                null);
                assertEquals(1, owner.offerClientServerBatch(List.of(record)));
                assertTrue(pausedSeen.get());
                assertFalse(
                        heldLockDuringApply.get(),
                        "binding receive-flow apply must not run under the scheduler lock");
                record.finish(null);
                assertEquals(0L, queue.queuedApplicationJobs());
                assertEquals(0L, queue.jobMemoryBytes());
            }
        }
    }

    @Test
    void slowHandlerBeyondLimitDoesNotBlockOtherOwnerOnSameHost() throws Exception {
        try (var queue =
                ZLinkApplicationJobQueueTesting.withMemoryLimit(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null),
                        80,
                        60,
                        1024L * 1024L)) {
            try (var loops = new ZLinkChannelReceiveLoops(queue)) {
                ZLinkChannelReceiveLoopsApplicationJobQueueTest.FakeRouter ownerA =
                        new ZLinkChannelReceiveLoopsApplicationJobQueueTest.FakeRouter();
                ownerA.inbound.add(msg("a1"));
                ownerA.inbound.add(msg("a2"));
                ZLinkChannelReceiveLoopsApplicationJobQueueTest.FakeRouter ownerB =
                        new ZLinkChannelReceiveLoopsApplicationJobQueueTest.FakeRouter();
                ownerB.inbound.add(msg("b1"));

                CountDownLatch aBlocked = new CountDownLatch(2);
                CountDownLatch bReceived = new CountDownLatch(1);
                List<ZLinkApplicationJobQueue.Permit> held =
                        java.util.Collections.synchronizedList(new java.util.ArrayList<>());

                loops.startRequest(
                        ownerA,
                        (received, permit) -> {
                            permit.queued();
                            held.add(permit);
                            aBlocked.countDown();
                            return false;
                        },
                        error -> {
                            throw new AssertionError(error);
                        });
                assertTrue(aBlocked.await(5, TimeUnit.SECONDS));
                assertEquals(2L, queue.queuedApplicationJobs());
                assertEquals(
                        ZLinkApplicationJobQueuePressureState.PAUSED,
                        queue.snapshot().pressureState());

                loops.startRequest(
                        ownerB,
                        (received, permit) -> {
                            permit.queued();
                            held.add(permit);
                            bReceived.countDown();
                            return false;
                        },
                        error -> {
                            throw new AssertionError(error);
                        });
                assertTrue(bReceived.await(5, TimeUnit.SECONDS));
                assertEquals(3L, queue.queuedApplicationJobs());
                held.forEach(ZLinkApplicationJobQueue.Permit::close);
                assertEquals(0L, queue.queuedApplicationJobs());
                assertEquals(0L, queue.jobMemoryBytes());
            }
        }
    }

    private static ZLinkBackendReceived msg(String value) {
        return new ZLinkBackendReceived(
                ZLinkBackendRequestResult.OK,
                Optional.of(RoutingId.from("peer")),
                Optional.empty(),
                Optional.of(1L),
                List.of(Message.from(value)));
    }
}
