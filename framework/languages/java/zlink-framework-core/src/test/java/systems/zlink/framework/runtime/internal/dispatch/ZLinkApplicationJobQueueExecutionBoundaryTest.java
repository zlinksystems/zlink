package systems.zlink.framework.runtime.internal.dispatch;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;
import systems.zlink.framework.execution.ZLinkExecutionLanePolicy;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerMethodInvoker;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;

import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

final class ZLinkApplicationJobQueueExecutionBoundaryTest {
    @Test
    void receiveOwnerClaimsAvailablePermitsUpToEffectiveLimitForUnpausable() throws Exception {
        ZLinkApplicationJobQueue queue = queue(4);

        java.util.List<ZLinkApplicationJobQueue.Permit> permits = new java.util.ArrayList<>();
        for (int i = 0; i < 64; i++) {
            var p = queue.reserveAvailable(ZLinkApplicationJobQueue.Origin.UNPAUSABLE);
            if (p == null) break;
            permits.add(p);
        }

        assertEquals(4, permits.size());
        assertEquals(4, queue.snapshot().reservedSupplyPermits());
        permits.forEach(ZLinkApplicationJobQueue.Permit::abandonReservation);
        assertEquals(0, queue.snapshot().permitsInUse());
    }

    @Test
    void reservationCrossesSerialBacklogAndReturnsBeforeFirstApplicationInstruction() {
        ZLinkApplicationJobQueue queue = queue(1);
        ZLinkSerialExecutionQueue serial =
                new ZLinkSerialExecutionQueue(Runnable::run, ZLinkExecutionLanePolicy.generic());
        CompletableFuture<Void> handlerContinuation = new CompletableFuture<>();
        ZLinkApplicationJobQueue.Permit first =
                queue.acquire(ZLinkApplicationJobQueue.Origin.UNPAUSABLE)
                        .toCompletableFuture()
                        .join();

        try (var ignored = ZLinkApplicationJobContext.enter(first)) {
            serial.enqueue(
                    () -> {
                        assertTrue(ZLinkApplicationJobContext.current().isPresent());
                        assertEquals(1, queue.snapshot().queuedApplicationJobs());
                        ZLinkApplicationJobContext.beforeFirstApplicationInstruction();
                        assertEquals(0, queue.snapshot().permitsInUse());
                        return handlerContinuation;
                    },
                    null);
        } finally {
            first.abandonReservation();
        }

        // The job runs on another thread. The limit of one makes this wait for its return.
        ZLinkApplicationJobQueue.Permit second =
                queue.acquire(ZLinkApplicationJobQueue.Origin.UNPAUSABLE)
                        .toCompletableFuture()
                        .join();
        assertEquals(1, queue.snapshot().permitsInUse());
        assertFalse(handlerContinuation.isDone());
        second.close();
        handlerContinuation.complete(null);
    }

    @Test
    void transferredIngressIsAccountedWithoutSerialCapacityRejection() throws Exception {
        ZLinkApplicationJobQueue applicationJobs = queue(1);
        ZLinkSerialExecutionQueue serial =
                new ZLinkSerialExecutionQueue(
                        Runnable::run,
                        ZLinkExecutionLanePolicy.generic(),
                        1,
                        java.time.Duration.ofSeconds(1));
        CompletableFuture<Void> firstStarted = new CompletableFuture<>();
        CompletableFuture<Void> firstActive = new CompletableFuture<>();
        CompletableFuture<Void> transferredStarted = new CompletableFuture<>();
        CompletableFuture<Void> transferredActive = new CompletableFuture<>();

        serial.enqueue(
                () -> {
                    firstStarted.complete(null);
                    return firstActive;
                },
                null);
        firstStarted.get();

        ZLinkApplicationJobQueue.Permit permit =
                applicationJobs
                        .acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                        .toCompletableFuture()
                        .join();
        CompletionStage<Void> transferred;
        try (var ignored = ZLinkApplicationJobContext.enter(permit)) {
            transferred =
                    ZLinkSpotCloseCallAccess.enqueueApplication(
                            serial,
                            () -> {
                                ZLinkApplicationJobContext.beforeFirstApplicationInstruction();
                                transferredStarted.complete(null);
                                return transferredActive;
                            },
                            null);
        } finally {
            permit.abandonReservation();
        }
        assertFalse(transferred.toCompletableFuture().isCompletedExceptionally());

        firstActive.complete(null);
        transferredStarted.get();
        // The serial queue has no bound of its own, so a further enqueue is accepted.
        assertTrue(serial.tryEnqueue(() -> CompletableFuture.completedFuture(null)));

        transferredActive.complete(null);
        transferred.toCompletableFuture().get();
        serial.awaitQuiescence().toCompletableFuture().get();
        assertTrue(serial.tryEnqueue(() -> CompletableFuture.completedFuture(null)));
    }

    @Test
    void transferredQueuedJobOutlivesItsParentCallAndReleasesExactlyOnce() {
        ZLinkApplicationJobQueue queue = queue(1);
        ZLinkApplicationJobContext.QueuedOwnership ownership;
        ZLinkApplicationJobQueue.Permit permit =
                queue.acquire(ZLinkApplicationJobQueue.Origin.UNPAUSABLE)
                        .toCompletableFuture()
                        .join();

        try (var ignored = ZLinkApplicationJobContext.enter(permit)) {
            ownership = ZLinkApplicationJobContext.transferToQueuedJob();
        } finally {
            permit.abandonReservation();
        }
        assertTrue(ownership != null);

        assertEquals(1, queue.snapshot().queuedApplicationJobs());
        assertEquals(1, queue.snapshot().permitsInUse());
        assertEquals(0, queue.snapshot().reservedSupplyPermits());
        CompletableFuture<ZLinkApplicationJobQueue.Permit> waiter =
                queue.acquire(ZLinkApplicationJobQueue.Origin.UNPAUSABLE).toCompletableFuture();
        assertFalse(waiter.isDone());

        //  The later executor turn re-enters the transferred ownership and
        //  returns capacity immediately before the first application
        //  instruction, handing it to the parked waiter.
        try (var ignored = ZLinkApplicationJobContext.enterQueued(ownership)) {
            ZLinkApplicationJobContext.beforeFirstApplicationInstruction();
        }
        assertEquals(0, queue.snapshot().queuedApplicationJobs());
        assertTrue(waiter.isDone());

        //  Closing the ownership after handler entry cannot double-release:
        //  the waiter's permit remains the only one in use.
        ownership.close();
        assertEquals(1, queue.snapshot().permitsInUse());
        waiter.join().close();
        assertEquals(0, queue.snapshot().permitsInUse());
    }

    @Test
    void startedHandlerCannotTransferItsReturnedPermitToAnotherJob() {
        // The handler keeps its permit in the context after entry, but the permit went back at
        // entry, so a job the handler creates takes its own permit.
        ZLinkApplicationJobQueue queue = queue(1);
        ZLinkApplicationJobQueue.Permit permit =
                queue.acquire(ZLinkApplicationJobQueue.Origin.REMOTE).toCompletableFuture().join();
        ZLinkApplicationJobContext.QueuedOwnership ownership;
        try (var ignored = ZLinkApplicationJobContext.enter(permit)) {
            ownership = ZLinkApplicationJobContext.transferToQueuedJob();
        }

        try (var ignored = ZLinkApplicationJobContext.enterQueued(ownership)) {
            assertTrue(ZLinkApplicationJobContext.hasTransferableQueuedOwnership());
            ZLinkApplicationJobContext.beforeFirstApplicationInstruction();
            assertFalse(ZLinkApplicationJobContext.hasTransferableQueuedOwnership());
            assertNull(ZLinkApplicationJobContext.transferToQueuedJob());
        }
        ownership.close();
        assertEquals(0, queue.snapshot().permitsInUse());
    }

    @Test
    void rejectedOrNonDispatchedReservationIsReturnedWithoutAHiddenBacklog() {
        ZLinkApplicationJobQueue queue = queue(1);
        ZLinkApplicationJobQueue.Permit permit =
                queue.acquire(ZLinkApplicationJobQueue.Origin.REMOTE).toCompletableFuture().join();

        try (var ignored = ZLinkApplicationJobContext.enter(permit)) {
            assertTrue(ZLinkApplicationJobContext.current().isPresent());
        } finally {
            permit.abandonReservation();
        }

        assertEquals(0, queue.snapshot().permitsInUse());
        assertTrue(
                queue.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                        .toCompletableFuture()
                        .isDone());
    }

    @Test
    void commonJavaAndKotlinInvocationBoundaryReturnsCapacityAutomatically() throws Exception {
        ZLinkApplicationJobQueue queue = queue(1);
        ZLinkApplicationJobQueue.Permit permit =
                queue.acquire(ZLinkApplicationJobQueue.Origin.REMOTE).toCompletableFuture().join();
        permit.queued();
        FirstInstructionHandler handler = new FirstInstructionHandler(queue);
        var invocation =
                ZLinkHandlerMethodInvoker.prepare(
                        FirstInstructionHandler.class.getMethod("handle"), java.util.List.of());

        try (var ignored = ZLinkApplicationJobContext.enterQueued(permit)) {
            CompletableFuture<?> continuation = invocation.invoke(handler).toCompletableFuture();
            assertFalse(continuation.isDone());
        }

        assertEquals(0, queue.snapshot().permitsInUse());
        assertTrue(
                queue.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                        .toCompletableFuture()
                        .isDone());
    }

    private static ZLinkApplicationJobQueue queue(long limit) {
        return new ZLinkApplicationJobQueue(
                ZLinkApplicationJobQueueProfile.BALANCED,
                OptionalLong.of(limit),
                new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null));
    }

    public static final class FirstInstructionHandler {
        private final ZLinkApplicationJobQueue queue;

        public FirstInstructionHandler(ZLinkApplicationJobQueue queue) {
            this.queue = queue;
        }

        public CompletableFuture<Void> handle() {
            assertEquals(0, queue.snapshot().permitsInUse());
            return new CompletableFuture<>();
        }
    }
}
