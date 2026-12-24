package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;
import systems.zlink.framework.execution.ZLinkExecutionLanePolicy;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.runtime.host.ZLinkTestAdmissionFactory;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRecvMode;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRequestResult;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotRouteBridge;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

final class ZLinkChannelReceiveLoopsApplicationJobQueueTest {
    @Test
    void midBatchHandoffFlushesOnceBeforeRegisteringAndNeverAfterGrant() throws Exception {
        try (var queue =
                systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueueTesting
                        .withMemoryLimit(
                                ZLinkApplicationJobQueueProfile.BALANCED,
                                OptionalLong.of(4),
                                new ZLinkApplicationJobQueue.ProcessorCandidates(
                                        1, null, null, null),
                                100,
                                0,
                                8192L)) {
            var loops = new ZLinkChannelReceiveLoops(queue);
            var recvCount = new AtomicInteger();
            var staged = new AtomicInteger();
            var flushedItems = new AtomicInteger();
            var preRegisterFlushed = new AtomicBoolean();
            var postRegisterFlushes = new AtomicInteger();
            var heldRef =
                    new java.util.concurrent.atomic.AtomicReference<
                            ZLinkApplicationJobQueue.Permit>();
            var done = new CountDownLatch(1);
            var secondTurnFinished = new CountDownLatch(1);
            var releaser = Executors.newSingleThreadExecutor();
            var failure = new java.util.concurrent.atomic.AtomicReference<Throwable>();
            var router =
                    new FakeRouter() {
                        @Override
                        public boolean waitForReadable(Duration timeout) {
                            if (recvCount.get() >= 2) {
                                secondTurnFinished.countDown();
                                return false;
                            }
                            // The batch time budget can end Turn 1's batch before it asks for the
                            // next permit. Its next batch asks first and flushes twice until then.
                            if (recvCount.get() == 1) postRegisterFlushes.set(-2);
                            return true;
                        }

                        @Override
                        public boolean recv(Received target, ZLinkBackendRecvMode mode) {
                            if (recvCount.incrementAndGet() == 1) {
                                return ZLinkTestReceived.populate(target, received("first"));
                            }
                            return false;
                        }
                    };
            try {
                loops.startRequest(
                        router,
                        new ZLinkChannelReceiveLoops.RequestHandler() {
                            @Override
                            public boolean handle(
                                    Received received, ZLinkApplicationJobQueue.Permit permit) {
                                permit.setPayloadBytes(2048L);
                                permit.queued();
                                heldRef.set(permit);
                                staged.incrementAndGet();
                                // The grant starts Turn 2 only after Turn 1 registered its wait
                                // and ended: its thread then idles in the pool, its only timed
                                // wait.
                                var firstTurn = Thread.currentThread();
                                releaser.execute(
                                        () -> {
                                            long deadline =
                                                    System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                                            while ((queue.snapshot().capacityWaiters() == 0
                                                            || firstTurn.getState()
                                                                    != Thread.State.TIMED_WAITING)
                                                    && System.nanoTime() < deadline) {
                                                Thread.onSpinWait();
                                            }
                                            var p = heldRef.getAndSet(null);
                                            if (p != null) {
                                                p.close();
                                            }
                                        });
                                return true;
                            }

                            @Override
                            public void flushBatch() {
                                if (preRegisterFlushed.get()) {
                                    postRegisterFlushes.incrementAndGet();
                                }
                                int count = staged.getAndSet(0);
                                if (count > 0) {
                                    flushedItems.addAndGet(count);
                                    preRegisterFlushed.set(true);
                                    done.countDown();
                                }
                            }
                        },
                        error -> {
                            failure.set(error);
                            done.countDown();
                        });
                assertTrue(done.await(5, TimeUnit.SECONDS));
                assertTrue(secondTurnFinished.await(5, TimeUnit.SECONDS));
                loops.close();
                loops.awaitTermination();
                assertEquals(null, failure.get());
                assertTrue(preRegisterFlushed.get(), "staged record must flush before registering");
                assertEquals(1, flushedItems.get(), "staged record must be flushed exactly once");
                // Turn 2 runs batchBoundary (entry), batchBoundary (exit), and finally
                // flushPending (3 calls total). A 4th call means Turn 1 flushed after handoff.
                assertEquals(
                        3,
                        postRegisterFlushes.get(),
                        "previous turn must not call flushPending() after handing off to queue");
                assertEquals(0L, queue.queuedApplicationJobs());
                assertEquals(0L, queue.jobMemoryBytes());
            } finally {
                var p = heldRef.getAndSet(null);
                if (p != null) {
                    p.close();
                }
                loops.close();
                loops.awaitTermination();
                releaser.shutdownNow();
            }
        }
    }

    @Test
    void routeRotationDrainsBridgeRecordsBeforeTheNextReadableWait() {
        try (var queue =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null))) {
            var loops = new ZLinkChannelReceiveLoops(queue);
            AtomicInteger readableCalls = new AtomicInteger();
            AtomicInteger drainCalls = new AtomicInteger();
            AtomicInteger pendingRecords = new AtomicInteger();
            AtomicInteger drainedRecords = new AtomicInteger();
            AtomicInteger dispatchDrains = new AtomicInteger();
            var failure = new java.util.concurrent.atomic.AtomicReference<Throwable>();
            var bridge =
                    new ZLinkBackendSpotRouteBridge() {
                        @Override
                        public void attachRouterChannel(
                                String channelName, ZLinkBackendRouterSocket router) {}

                        @Override
                        public CompletionStage<Void> send(
                                String channelName,
                                RoutingId targetNodeRid,
                                String targetSpotId,
                                List<Message> parts) {
                            throw new UnsupportedOperationException();
                        }

                        @Override
                        public CompletionStage<List<Message>> request(
                                String channelName,
                                RoutingId targetNodeRid,
                                String targetSpotId,
                                long targetNodeGeneration,
                                List<Message> parts,
                                Duration timeout,
                                CompletableFuture<Void> requestAdmission) {
                            throw new UnsupportedOperationException();
                        }

                        @Override
                        public boolean handleRouterReceived(
                                String channelName,
                                RoutingId sourceNodeRid,
                                long requestSeq,
                                List<Message> parts) {
                            throw new UnsupportedOperationException();
                        }

                        @Override
                        public int drain() {
                            drainCalls.incrementAndGet();
                            int count = pendingRecords.getAndSet(0);
                            drainedRecords.addAndGet(count);
                            return count;
                        }

                        @Override
                        public String name() {
                            return "rotation-bridge";
                        }

                        @Override
                        public void close() {}
                    };
            var drainer = new ZLinkSpotRouteBridgeDrainer(Map.of("route", bridge));
            drainer.setDispatchDrainer(dispatchDrains::incrementAndGet);
            var router =
                    new FakeRouter() {
                        @Override
                        public boolean waitForReadable(Duration timeout) {
                            if (readableCalls.incrementAndGet() == 1) return true;
                            // End at the next wait entry without allowing a second readable.
                            loops.close();
                            return false;
                        }

                        @Override
                        public boolean recv(Received target, ZLinkBackendRecvMode mode) {
                            if (pendingRecords.get() > 0) {
                                return false;
                            }
                            pendingRecords.incrementAndGet();
                            return ZLinkTestReceived.populate(target, received("ordinary"));
                        }
                    };
            try {
                loops.startRoute(
                        router,
                        new Object(),
                        () -> drainer.drainNow("route"),
                        ZLinkBackendReceived::close,
                        error -> {
                            failure.set(error);
                            loops.close();
                        });
                loops.awaitTermination();
                System.out.printf(
                        "route rotation: readable=%d drainNow=%d bridgeRecords=%d pending=%d dispatchDrains=%d%n",
                        readableCalls.get(),
                        drainCalls.get(),
                        drainedRecords.get(),
                        pendingRecords.get(),
                        dispatchDrains.get());
                assertEquals(null, failure.get());
                assertEquals(2, readableCalls.get());
                assertEquals(2, drainCalls.get());
                assertEquals(1, drainedRecords.get());
                assertEquals(0, pendingRecords.get());
                assertEquals(2, dispatchDrains.get());
                assertEquals(0, queue.snapshot().reservedSupplyPermits());
                assertEquals(0, queue.snapshot().permitsInUse());
            } finally {
                loops.close();
                loops.awaitTermination();
            }
        }
    }

    @Test
    void rotationReservesCountBeforeClaimAndReturnsUnusedCountOnEveryExit() throws Exception {
        for (String exit : List.of("no_data", "error", "close")) {
            try (var queue =
                    new ZLinkApplicationJobQueue(
                            ZLinkApplicationJobQueueProfile.BALANCED,
                            OptionalLong.of(3),
                            new ZLinkApplicationJobQueue.ProcessorCandidates(
                                    1, null, null, null))) {
                ZLinkChannelReceiveLoops loops = new ZLinkChannelReceiveLoops(queue);
                CompletableFuture<ZLinkApplicationJobQueue.Snapshot> atClaim =
                        new CompletableFuture<>();
                AtomicInteger boundaries = new AtomicInteger();
                AtomicInteger failures = new AtomicInteger();
                FakeRouter router =
                        new FakeRouter() {
                            @Override
                            public boolean waitForReadable(Duration timeout) {
                                return true;
                            }

                            @Override
                            public boolean recv(Received target, ZLinkBackendRecvMode mode) {
                                atClaim.complete(queue.snapshot());
                                if (exit.equals("error")) {
                                    throw new IllegalStateException("injected receive failure");
                                }
                                loops.close();
                                return exit.equals("close")
                                        && ZLinkTestReceived.populate(target, received("close"));
                            }
                        };
                try {
                    loops.startRoute(
                            router,
                            new Object(),
                            boundaries::incrementAndGet,
                            ZLinkBackendReceived::close,
                            failure -> {
                                failures.incrementAndGet();
                                loops.close();
                            });
                    var snapshot = atClaim.get(5, TimeUnit.SECONDS);
                    loops.awaitTermination();
                    assertEquals(0, queue.snapshot().reservedSupplyPermits(), exit);
                    assertEquals(exit.equals("error") ? 1 : 2, boundaries.get(), exit);
                    assertEquals(exit.equals("error") ? 1 : 0, failures.get(), exit);
                    assertEquals(0, queue.snapshot().permitsInUse(), exit);
                    assertEquals(0, queue.snapshot().reservedSupplyPermits(), exit);
                } finally {
                    loops.close();
                    loops.awaitTermination();
                }
            }
        }
    }

    @Test
    void completionAndManagementRunWithoutCapacityWhileOrdinaryInputWaits() throws Exception {
        try (var queue =
                        systems.zlink.framework.runtime.internal.dispatch
                                .ZLinkApplicationJobQueueTesting.withMemoryLimit(
                                ZLinkApplicationJobQueueProfile.BALANCED,
                                OptionalLong.of(1),
                                new ZLinkApplicationJobQueue.ProcessorCandidates(
                                        1, null, null, null),
                                80,
                                60,
                                4096L);
                var held =
                        queue.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                                .toCompletableFuture()
                                .join()) {
            held.queued();
            var loops = new ZLinkChannelReceiveLoops(queue);
            var managed = new CompletableFuture<Boolean>();
            var router = new FakeRouter();
            router.inbound.add(received("ordinary"));
            try {
                loops.startRoute(
                        router,
                        new Object(),
                        () -> managed.complete(ZLinkApplicationJobContext.current().isEmpty()),
                        ZLinkBackendReceived::close,
                        managed::completeExceptionally);
                assertTrue(managed.get(5, TimeUnit.SECONDS));
                var terminal = new CompletableFuture<String>();
                var delivered =
                        systems.zlink.framework.runtime.internal.service
                                .ZLinkServiceCompletionDispatcher.deliver(terminal);
                var completion =
                        delivered.thenApply(
                                value ->
                                        value
                                                + ":"
                                                + ZLinkApplicationJobContext.current().isEmpty());
                terminal.complete("reply");
                assertEquals(
                        "reply:true", completion.toCompletableFuture().get(5, TimeUnit.SECONDS));
                assertEquals(0, router.receiveCount.get());
            } finally {
                loops.close();
                loops.awaitTermination();
                router.inbound.forEach(ZLinkBackendReceived::close);
            }
            assertEquals(0, queue.snapshot().capacityWaiters());
            assertEquals(1, queue.snapshot().permitsInUse());
        }
    }

    @Test
    void topicByteCountMatchesUtf8EncodingIncludingMalformedSurrogates() {
        for (String topic :
                List.of("", "ascii", "한글", "\uD83D\uDE00", "\uD800", "\uDC00", "a\uD800b\uDC00")) {
            assertEquals(
                    topic.getBytes(StandardCharsets.UTF_8).length,
                    ZLinkChannelReceiveLoops.utf8Length(topic));
        }
    }

    @Test
    void shutdownJoinsTheRouterReceiveOwnerBeforeSocketClose() throws Exception {
        ZLinkApplicationJobQueue queue =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null));
        BlockingRouter router = new BlockingRouter();
        ZLinkChannelReceiveLoops loops = new ZLinkChannelReceiveLoops(queue);
        ExecutorService lifecycle = Executors.newSingleThreadExecutor();
        CountDownLatch closeStarted = new CountDownLatch(1);
        try {
            loops.startRequest(
                    router,
                    (ignored, permit) -> false,
                    error -> {
                        throw new AssertionError(error);
                    });
            assertTrue(router.receiveEntered.await(1, TimeUnit.SECONDS));

            var close =
                    lifecycle.submit(
                            () -> {
                                closeStarted.countDown();
                                loops.close();
                                loops.awaitTermination();
                                router.close();
                            });

            assertTrue(closeStarted.await(1, TimeUnit.SECONDS));
            assertFalse(
                    router.closeEntered.await(200, TimeUnit.MILLISECONDS),
                    "socket close entered before the receive owner exited");
            router.releaseReceive.countDown();
            close.get(2, TimeUnit.SECONDS);
            assertTrue(router.receiveExited.get());
        } finally {
            router.releaseReceive.countDown();
            loops.close();
            loops.awaitTermination();
            queue.close();
            lifecycle.shutdownNow();
        }
    }

    @Test
    void ordinaryReceiveReservesBeforeRecvAndDoesNotBuildAHiddenSerialBacklog() throws Exception {
        ZLinkApplicationJobQueue queue =
                systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueueTesting
                        .withMemoryLimit(
                                ZLinkApplicationJobQueueProfile.BALANCED,
                                OptionalLong.of(1),
                                new ZLinkApplicationJobQueue.ProcessorCandidates(
                                        1, null, null, null),
                                80,
                                60,
                                4096L);
        FakeRouter router = new FakeRouter();
        router.inbound.add(received("one"));
        router.inbound.add(received("two"));
        var handlerExecutor = Executors.newSingleThreadExecutor();
        ZLinkSerialExecutionQueue serial =
                new ZLinkSerialExecutionQueue(handlerExecutor, ZLinkExecutionLanePolicy.generic());
        CountDownLatch allowFirstInstruction = new CountDownLatch(1);
        CountDownLatch bothDispatched = new CountDownLatch(2);
        AtomicInteger job = new AtomicInteger();
        ZLinkChannelReceiveLoops loops = new ZLinkChannelReceiveLoops(queue);

        try {
            loops.startRequest(
                    router,
                    (ignored, permit) -> {
                        int index = job.incrementAndGet();
                        try (var scope = ZLinkApplicationJobContext.enter(permit)) {
                            serial.enqueue(
                                    () -> {
                                        if (index == 1) {
                                            await(allowFirstInstruction);
                                        }
                                        ZLinkApplicationJobContext
                                                .beforeFirstApplicationInstruction();
                                        bothDispatched.countDown();
                                        return CompletableFuture.completedFuture(null);
                                    },
                                    null);
                        }
                        return false;
                    },
                    error -> {
                        throw new AssertionError(error);
                    });

            awaitCondition(() -> queue.snapshot().capacityWaiters() == 1);
            assertEquals(1, router.receiveCount.get());
            assertEquals(1, queue.snapshot().queuedApplicationJobs());
            assertEquals(1, queue.snapshot().capacityWaiters());

            allowFirstInstruction.countDown();
            assertTrue(bothDispatched.await(5, TimeUnit.SECONDS));
            assertEquals(2, router.receiveCount.get());
            assertEquals(1, router.maxConcurrentReceives.get(), "one receive owner at a time");
            awaitCondition(() -> queue.snapshot().permitsInUse() == 0);
        } finally {
            loops.close();
            queue.close();
            handlerExecutor.shutdownNow();
            loops.awaitTermination();
        }
    }

    @Test
    void permitWaitReleasesTheReceiveThreadAndTheGrantResumesReceive() throws Exception {
        ZLinkApplicationJobQueue queue =
                systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueueTesting
                        .withMemoryLimit(
                                ZLinkApplicationJobQueueProfile.BALANCED,
                                OptionalLong.of(1),
                                new ZLinkApplicationJobQueue.ProcessorCandidates(
                                        1, null, null, null),
                                80,
                                60,
                                4096L);
        FakeRouter router = new FakeRouter();
        router.inbound.add(received("after-grant"));
        CountDownLatch dispatched = new CountDownLatch(1);
        ZLinkChannelReceiveLoops loops = new ZLinkChannelReceiveLoops(queue);
        ZLinkApplicationJobQueue.Permit held =
                queue.acquire(ZLinkApplicationJobQueue.Origin.REMOTE).toCompletableFuture().join();
        held.queued();
        try {
            loops.startRequest(
                    router,
                    (ignored, permit) -> {
                        dispatched.countDown();
                        return false;
                    },
                    error -> {
                        throw new AssertionError(error);
                    });

            awaitCondition(() -> queue.snapshot().capacityWaiters() == 1);
            awaitCondition(
                    () -> !anyThreadRuns(ZLinkChannelReceiveLoops.class.getName()),
                    "a thread still runs the receive loop while its permit is pending");
            assertEquals(0, router.receiveCount.get());

            held.close();
            assertTrue(dispatched.await(5, TimeUnit.SECONDS));
            assertEquals(1, router.receiveCount.get());
        } finally {
            held.close();
            loops.close();
            queue.close();
            loops.awaitTermination();
        }
    }

    @Test
    void closingReceiveOwnerCancelsItsFifoWaitWithoutResumingOrLeakingCapacity() throws Exception {
        ZLinkApplicationJobQueue queue =
                systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueueTesting
                        .withMemoryLimit(
                                ZLinkApplicationJobQueueProfile.BALANCED,
                                OptionalLong.of(1),
                                new ZLinkApplicationJobQueue.ProcessorCandidates(
                                        1, null, null, null),
                                80,
                                60,
                                4096L);
        FakeRouter router = new FakeRouter();
        router.inbound.add(received("after-close"));
        ZLinkChannelReceiveLoops loops = new ZLinkChannelReceiveLoops(queue);
        ZLinkApplicationJobQueue.Permit held =
                queue.acquire(ZLinkApplicationJobQueue.Origin.REMOTE).toCompletableFuture().join();
        held.queued();
        try {
            loops.startRequest(
                    router,
                    (ignored, permit) -> {
                        throw new AssertionError("receive resumed after close");
                    },
                    error -> {
                        throw new AssertionError(error);
                    });
            awaitCondition(() -> queue.snapshot().capacityWaiters() == 1);
            loops.close();
            loops.awaitTermination();
            awaitCondition(() -> queue.snapshot().capacityWaiters() == 0);
            held.close();
            try (var next =
                    queue.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .get(1, TimeUnit.SECONDS)) {
                assertEquals(0, router.receiveCount.get());
                assertEquals(0, queue.snapshot().permitsInUse());
            }
            assertEquals(0, queue.snapshot().permitsInUse());
        } finally {
            held.close();
            loops.close();
            loops.awaitTermination();
            queue.close();
        }
    }

    @Test
    void receiveOwnerProcessesControlWhileAcceptedHandlerDrains() throws Exception {
        ZLinkApplicationJobQueue jobs =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null));
        FakeRouter router = new FakeRouter();
        ZLinkSerialExecutionQueue serial =
                new ZLinkSerialExecutionQueue(Runnable::run, ZLinkExecutionLanePolicy.generic());
        CompletableFuture<Void> handlerEntered = new CompletableFuture<>();
        CompletableFuture<Void> releaseHandler = new CompletableFuture<>();
        CompletableFuture<Void> controlReceived = new CompletableFuture<>();
        router.inbound.add(received("request"));
        ZLinkChannelReceiveLoops loops = new ZLinkChannelReceiveLoops(jobs);
        try {
            loops.startRequest(
                    router,
                    (record, permit) -> {
                        if (record.parts().getFirst().toUtf8String().equals("request")) {
                            try (var scope = ZLinkApplicationJobContext.enter(permit)) {
                                serial.enqueue(
                                        () -> {
                                            ZLinkApplicationJobContext
                                                    .beforeFirstApplicationInstruction();
                                            handlerEntered.complete(null);
                                            return releaseHandler;
                                        },
                                        null);
                            }
                        } else {
                            controlReceived.complete(null);
                        }
                        return false;
                    },
                    controlReceived::completeExceptionally);
            handlerEntered.get(2, TimeUnit.SECONDS);
            serial.sealClosingAdmission();
            router.inbound.add(received("control"));
            controlReceived.get(2, TimeUnit.SECONDS);
            assertFalse(serial.awaitQuiescence().toCompletableFuture().isDone());
        } finally {
            releaseHandler.complete(null);
            loops.close();
            loops.awaitTermination();
            serial.close();
            jobs.close();
        }
        serial.awaitQuiescence().toCompletableFuture().get(2, TimeUnit.SECONDS);
    }

    /** Whether any live thread currently executes code of the class or its nested classes. */
    private static boolean anyThreadRuns(String className) {
        return Thread.getAllStackTraces().values().stream()
                .flatMap(java.util.Arrays::stream)
                .map(StackTraceElement::getClassName)
                .anyMatch(name -> name.equals(className) || name.startsWith(className + "$"));
    }

    private static ZLinkBackendReceived received(String value) {
        return new ZLinkBackendReceived(
                ZLinkBackendRequestResult.OK,
                Optional.of(RoutingId.from("job-queue-peer")),
                Optional.empty(),
                Optional.of(1L),
                List.of(Message.from(value)));
    }

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(5, TimeUnit.SECONDS)) {
                throw new AssertionError("timed out");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError(interrupted);
        }
    }

    private static void awaitCondition(java.util.function.BooleanSupplier condition)
            throws InterruptedException {
        awaitCondition(condition, "condition was not reached");
    }

    private static void awaitCondition(java.util.function.BooleanSupplier condition, String message)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertTrue(condition.getAsBoolean(), message);
    }

    static class FakeRouter implements ZLinkBackendRouterSocket {
        final java.util.Queue<ZLinkBackendReceived> inbound =
                new java.util.concurrent.ConcurrentLinkedQueue<>();
        private final AtomicInteger receiveCount = new AtomicInteger();
        private final AtomicInteger activeReceives = new AtomicInteger();
        private final AtomicInteger maxConcurrentReceives = new AtomicInteger();

        @Override
        public void setReceiveFlowState(systems.zlink.contracts.sockets.ReceiveFlowState state) {}

        @Override
        public void setChannelName(String value) {}

        @Override
        public void setRoutingId(RoutingId value) {}

        @Override
        public void setConnectRoutingId(RoutingId value) {}

        @Override
        public void setProbe(boolean value) {}

        @Override
        public long maxMessageSize() {
            return 0;
        }

        @Override
        public void setMaxMessageSize(long value) {}

        @Override
        public int peerWeight() {
            return 100;
        }

        @Override
        public void setPeerWeight(int value) {}

        @Override
        public void bind(String endpoint) {}

        @Override
        public void connect(String endpoint) {}

        @Override
        public void disconnect(String endpoint) {}

        @Override
        public boolean waitForReadable(Duration timeout) {
            return !inbound.isEmpty();
        }

        @Override
        public boolean recv(Received target, ZLinkBackendRecvMode mode) {
            maxConcurrentReceives.accumulateAndGet(activeReceives.incrementAndGet(), Math::max);
            try {
                ZLinkBackendReceived result = inbound.poll();
                if (result != null) {
                    receiveCount.incrementAndGet();
                    return ZLinkTestReceived.populate(target, result);
                }
                return false;
            } finally {
                activeReceives.decrementAndGet();
            }
        }

        @Override
        public CompletionStage<Void> send(RoutingId routingId, List<Message> parts) {
            return CompletableFuture.completedFuture(null);
        }

        public CompletionStage<ZLinkBackendReceived> request(
                RoutingId routingId,
                List<Message> parts,
                Duration timeout,
                CompletableFuture<Void> requestAdmission) {
            return ZLinkTestAdmissionFactory.acceptedRequest(
                    CompletableFuture.failedFuture(new UnsupportedOperationException()),
                    requestAdmission);
        }

        @Override
        public void reply(RoutingId routingId, long requestSeq, List<Message> parts) {}

        @Override
        public String name() {
            return "job-queue-router";
        }

        @Override
        public void close() {}
    }

    private static final class BlockingRouter implements ZLinkBackendRouterSocket {
        private final CountDownLatch receiveEntered = new CountDownLatch(1);
        private final CountDownLatch releaseReceive = new CountDownLatch(1);
        private final CountDownLatch closeEntered = new CountDownLatch(1);
        private final AtomicBoolean receiveExited = new AtomicBoolean();

        @Override
        public void setReceiveFlowState(systems.zlink.contracts.sockets.ReceiveFlowState state) {}

        @Override
        public void setChannelName(String value) {}

        @Override
        public void setRoutingId(RoutingId value) {}

        @Override
        public void setConnectRoutingId(RoutingId value) {}

        @Override
        public void setProbe(boolean value) {}

        @Override
        public long maxMessageSize() {
            return 0;
        }

        @Override
        public void setMaxMessageSize(long value) {}

        @Override
        public int peerWeight() {
            return 100;
        }

        @Override
        public void setPeerWeight(int value) {}

        @Override
        public void bind(String endpoint) {}

        @Override
        public void connect(String endpoint) {}

        @Override
        public void disconnect(String endpoint) {}

        @Override
        public boolean waitForReadable(Duration timeout) {
            return true;
        }

        @Override
        public boolean recv(Received target, ZLinkBackendRecvMode mode) {
            receiveEntered.countDown();
            boolean interrupted = false;
            while (true) {
                try {
                    releaseReceive.await();
                    break;
                } catch (InterruptedException ignored) {
                    interrupted = true;
                }
            }
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
            receiveExited.set(true);
            return false;
        }

        @Override
        public CompletionStage<Void> send(RoutingId routingId, List<Message> parts) {
            return CompletableFuture.completedFuture(null);
        }

        public CompletionStage<ZLinkBackendReceived> request(
                RoutingId routingId,
                List<Message> parts,
                Duration timeout,
                CompletableFuture<Void> requestAdmission) {
            return ZLinkTestAdmissionFactory.acceptedRequest(
                    CompletableFuture.failedFuture(new UnsupportedOperationException()),
                    requestAdmission);
        }

        @Override
        public void reply(RoutingId routingId, long requestSeq, List<Message> parts) {}

        @Override
        public String name() {
            return "blocking-router";
        }

        @Override
        public void close() {
            closeEntered.countDown();
        }
    }
}
