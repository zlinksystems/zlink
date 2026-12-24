package systems.zlink.framework.runtime.internal.dispatch;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.sockets.ReceiveFlowState;
import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;
import systems.zlink.framework.monitoring.ZLinkApplicationJobQueuePressureState;

import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Contract tests for spec 04 (application job queue and backpressure): pressure count, job memory
 * and its startup limit, pausable vs unpausable admission, non-waiting permits, single global wait
 * order, inline state application, and concurrency races without sleep.
 */
final class ZLinkApplicationJobQueueNewSpecContractTest {
    private static final long MIB = 1024L * 1024L;
    private static final long GIB = 1024L * MIB;
    private static final long CAP_512_MIB = 512L * MIB;

    @Test
    void pressureCountExcludesReservationsAndSmallHostStaysRunning() {
        try (var queue = queue(10, 80, 60, 100L * MIB)) {
            List<ReceiveFlowState> applied = new ArrayList<>();
            try (var reg = queue.registerReceiveFlowTarget(applied::add)) {
                List<ZLinkApplicationJobQueue.Permit> reserved = new ArrayList<>();
                for (int i = 0; i < 10; i++) {
                    reserved.add(
                            queue.reserveAvailable(ZLinkApplicationJobQueue.Origin.UNPAUSABLE));
                }
                assertEquals(10, queue.unpausableReserved());
                assertEquals(0, queue.queuedApplicationJobs());
                assertEquals(
                        ZLinkApplicationJobQueuePressureState.RUNNING,
                        queue.snapshot().pressureState());
                assertEquals(List.of(ReceiveFlowState.RUNNING), applied);

                // First 7 queued stay RUNNING (ceil(10 * 80 / 100) = 8).
                for (int i = 0; i < 7; i++) {
                    reserved.get(i).queued();
                }
                assertEquals(
                        ZLinkApplicationJobQueuePressureState.RUNNING,
                        queue.snapshot().pressureState());

                // 8th queued job transitions to PAUSED.
                reserved.get(7).queued();
                assertEquals(
                        ZLinkApplicationJobQueuePressureState.PAUSED,
                        queue.snapshot().pressureState());
                assertEquals(List.of(ReceiveFlowState.RUNNING, ReceiveFlowState.PAUSED), applied);

                // Abandoning unused reserved permits does NOT resume (pressure count is 8).
                reserved.get(8).abandonReservation();
                reserved.get(9).abandonReservation();
                assertEquals(8, queue.queuedApplicationJobs());
                assertEquals(
                        ZLinkApplicationJobQueuePressureState.PAUSED,
                        queue.snapshot().pressureState());

                // Dropping to 7 stays PAUSED; dropping to 6 resumes (floor(10 * 60 / 100) = 6).
                reserved.get(0).close();
                assertEquals(
                        ZLinkApplicationJobQueuePressureState.PAUSED,
                        queue.snapshot().pressureState());
                reserved.get(1).close();
                assertEquals(
                        ZLinkApplicationJobQueuePressureState.RUNNING,
                        queue.snapshot().pressureState());
                assertEquals(
                        List.of(
                                ReceiveFlowState.RUNNING,
                                ReceiveFlowState.PAUSED,
                                ReceiveFlowState.RUNNING),
                        applied);
                for (int i = 2; i < 8; i++) {
                    reserved.get(i).close();
                }
            }
        }
        // M = 1 with nothing queued stays RUNNING even after reserving the sole supply permit.
        try (var small = queue(1, 80, 60, 100L * MIB)) {
            List<ReceiveFlowState> applied = new ArrayList<>();
            try (var reg = small.registerReceiveFlowTarget(applied::add)) {
                var p = small.reserveAvailable(ZLinkApplicationJobQueue.Origin.UNPAUSABLE);
                assertNotNull(p);
                assertEquals(
                        ZLinkApplicationJobQueuePressureState.RUNNING,
                        small.snapshot().pressureState());
                assertEquals(List.of(ReceiveFlowState.RUNNING), applied);
                p.abandonReservation();
            }
        }
    }

    @Test
    void jobMemoryLimitFormulaCoversAllBoundaryCasesAndIsFixedOnce() {
        // 5% below 512 MiB
        assertEquals(
                (64L * MIB) / 20L,
                ZLinkApplicationJobQueue.resolveJobMemoryLimitBytes(
                        OptionalLong.of(64L * MIB), 4L * GIB));
        // 5% above 512 MiB capped at 512 MiB
        assertEquals(
                CAP_512_MIB,
                ZLinkApplicationJobQueue.resolveJobMemoryLimitBytes(
                        OptionalLong.of(20L * GIB), 20L * GIB));
        // Neither known -> 512 MiB
        assertEquals(
                CAP_512_MIB,
                ZLinkApplicationJobQueue.resolveJobMemoryLimitBytes(
                        OptionalLong.empty(), Long.MAX_VALUE));
        assertEquals(
                CAP_512_MIB,
                ZLinkApplicationJobQueue.resolveJobMemoryLimitBytes(OptionalLong.of(0L), 0L));
        // JVM heap smaller than Core memory limit wins
        assertEquals(
                (256L * MIB) / 20L,
                ZLinkApplicationJobQueue.resolveJobMemoryLimitBytes(
                        OptionalLong.of(16L * GIB), 256L * MIB));
        // Core limit smaller than JVM heap wins
        assertEquals(
                (128L * MIB) / 20L,
                ZLinkApplicationJobQueue.resolveJobMemoryLimitBytes(
                        OptionalLong.of(128L * MIB), 512L * MIB));
        // Floored and 0 -> 1
        assertEquals(
                1L,
                ZLinkApplicationJobQueue.resolveJobMemoryLimitBytes(
                        OptionalLong.of(19L), Long.MAX_VALUE));
        assertEquals(
                1L,
                ZLinkApplicationJobQueue.resolveJobMemoryLimitBytes(
                        OptionalLong.of(39L), Long.MAX_VALUE));
        assertEquals(
                2L,
                ZLinkApplicationJobQueue.resolveJobMemoryLimitBytes(
                        OptionalLong.of(40L), Long.MAX_VALUE));

        // Startup configureJobMemoryLimitOnce ignores later calls.
        try (var queue = queue(4, 80, 60, 12345L)) {
            queue.configureJobMemoryLimitOnce(OptionalLong.of(20L * MIB));
            long first = queue.jobMemoryLimitBytes();
            queue.configureJobMemoryLimitOnce(OptionalLong.of(100L * MIB));
            assertEquals(first, queue.jobMemoryLimitBytes());
        }
    }

    @Test
    void jobMemoryTracksEmptyMultiPartOneToManyLocalAndPreCallbackTerminal() {
        try (var queue = queue(10, 80, 60, 100L * MIB)) {
            // Empty payload: 4096 + 0 * 2 = 4096
            var empty = queue.reserveAvailable(ZLinkApplicationJobQueue.Origin.REMOTE);
            empty.queued(0L);
            assertEquals(4096L, queue.jobMemoryBytes());

            // Multi-part record (e.g. header 17 + body 100 + meta 5 = 122 bytes)
            var multi = queue.reserveAvailable(ZLinkApplicationJobQueue.Origin.REMOTE);
            multi.setPayloadBytes(17L + 100L + 5L);
            multi.queued();
            assertEquals(4096L + (4096L + 244L), queue.jobMemoryBytes());

            // 1:N children each add their own charge even when sharing payload bytes
            var child1 = queue.reserveAvailable(ZLinkApplicationJobQueue.Origin.UNPAUSABLE);
            child1.queued(50L);
            var child2 = queue.acquireImmediate(ZLinkApplicationJobQueue.Origin.UNPAUSABLE);
            child2.queued(50L);
            assertEquals(4096L + (4096L + 244L) + 2L * (4096L + 100L), queue.jobMemoryBytes());

            // Local job adds its own header + payload charge
            var local = queue.reserveAvailable(ZLinkApplicationJobQueue.Origin.LOCAL);
            local.queued(200L);
            long expected = 4096L + (4096L + 244L) + 2L * (4096L + 100L) + (4096L + 400L);
            assertEquals(expected, queue.jobMemoryBytes());

            // Pre-callback terminal release subtracts exactly once even if called repeatedly.
            multi.close();
            multi.close();
            assertEquals(expected - (4096L + 244L), queue.jobMemoryBytes());

            empty.handlerStarted();
            child1.handlerStarted();
            child2.handlerStarted();
            local.handlerStarted();
            assertEquals(0L, queue.jobMemoryBytes());
            assertEquals(0L, queue.queuedApplicationJobs());
            assertEquals(0L, queue.unpausableInUse());
        }
    }

    @Test
    void pausableSourcesIgnoreCountLimitAndWaitOnlyOnJobMemory() {
        long limit = 4096L + 200L; // 1 job of 100 bytes reaches limit
        try (var queue = queue(1, 80, 60, limit)) {
            var p1 = queue.reserveAvailable(ZLinkApplicationJobQueue.Origin.REMOTE);
            p1.queued(10L); // 4116 < 4296 -> still below memory limit!
            assertEquals(1, queue.queuedApplicationJobs());
            assertEquals(
                    ZLinkApplicationJobQueuePressureState.PAUSED, queue.snapshot().pressureState());

            // Even though M=1 and PAUSED, pausable sources keep acquiring while memory < limit.
            var p2 = queue.reserveAvailable(ZLinkApplicationJobQueue.Origin.REMOTE);
            assertNotNull(p2);
            p2.queued(100L); // 4116 + 4296 = 8412 >= 4296 -> at/above memory limit!

            // Now both REMOTE and LOCAL must wait.
            var remoteWaiter =
                    queue.acquire(ZLinkApplicationJobQueue.Origin.REMOTE).toCompletableFuture();
            var localWaiter =
                    queue.acquire(ZLinkApplicationJobQueue.Origin.LOCAL).toCompletableFuture();
            var unpausableWaiter =
                    queue.acquire(ZLinkApplicationJobQueue.Origin.UNPAUSABLE).toCompletableFuture();
            assertFalse(remoteWaiter.isDone());
            assertFalse(localWaiter.isDone());
            assertFalse(unpausableWaiter.isDone());

            // Dropping p1 leaves memory = 4296 (still == limit -> still blocked!).
            p1.close();
            assertEquals(limit, queue.jobMemoryBytes());
            assertFalse(remoteWaiter.isDone());
            assertFalse(localWaiter.isDone());
            assertFalse(unpausableWaiter.isDone());

            // Dropping p2 lowers memory below limit -> ALL eligible waiters wake immediately!
            p2.close();
            assertTrue(remoteWaiter.isDone());
            assertTrue(localWaiter.isDone());
            assertTrue(unpausableWaiter.isDone());
            remoteWaiter.join().close();
            localWaiter.join().close();
            unpausableWaiter.join().close();
            assertEquals(0L, queue.jobMemoryBytes());
            assertEquals(0L, queue.queuedApplicationJobs());
        }
    }

    @Test
    void unpausableCombinedCountStopsOnlyUnpausableSourcesAndReturnsUnusedImmediately()
            throws Exception {
        try (var queue = queue(2, 80, 60, 100L * MIB)) {
            // RouteMesh backlog of 5 jobs does NOT block unpausable sources when unpausableInUse <
            // M.
            List<ZLinkApplicationJobQueue.Permit> remote = new ArrayList<>();
            for (int i = 0; i < 5; i++) {
                var p = queue.reserveAvailable(ZLinkApplicationJobQueue.Origin.REMOTE);
                assertNotNull(p);
                p.queued(10L);
                remote.add(p);
            }
            assertEquals(0L, queue.unpausableInUse());

            // Concurrent unpausable acquires never exceed effective maximum M=2.
            int threads = 8;
            CyclicBarrier start = new CyclicBarrier(threads);
            ExecutorService pool = Executors.newFixedThreadPool(threads);
            AtomicInteger grantedCount = new AtomicInteger();
            List<ZLinkApplicationJobQueue.Permit> acquired =
                    java.util.Collections.synchronizedList(new ArrayList<>());
            try {
                List<CompletableFuture<Void>> tasks = new ArrayList<>();
                for (int t = 0; t < threads; t++) {
                    tasks.add(
                            CompletableFuture.runAsync(
                                    () -> {
                                        try {
                                            start.await();
                                        } catch (Exception e) {
                                            throw new RuntimeException(e);
                                        }
                                        var p =
                                                queue.reserveAvailable(
                                                        ZLinkApplicationJobQueue.Origin.UNPAUSABLE);
                                        if (p != null) {
                                            grantedCount.incrementAndGet();
                                            acquired.add(p);
                                        }
                                    },
                                    pool));
                }
                CompletableFuture.allOf(tasks.toArray(CompletableFuture[]::new))
                        .get(5, TimeUnit.SECONDS);
            } finally {
                pool.shutdownNow();
            }
            assertEquals(2, grantedCount.get());
            assertEquals(2L, queue.unpausableInUse());

            // Unpausable now waits, while RouteMesh still acquires.
            var waiting =
                    queue.acquire(ZLinkApplicationJobQueue.Origin.UNPAUSABLE).toCompletableFuture();
            assertFalse(waiting.isDone());
            var extraRemote = queue.reserveAvailable(ZLinkApplicationJobQueue.Origin.REMOTE);
            assertNotNull(extraRemote);
            extraRemote.abandonReservation();

            // Returning unused reserved slot immediately wakes waiting unpausable source.
            acquired.get(0).abandonReservation();
            assertTrue(waiting.isDone());
            waiting.join().abandonReservation();
            acquired.get(1).abandonReservation();
            remote.forEach(ZLinkApplicationJobQueue.Permit::close);
            assertEquals(0L, queue.unpausableInUse());
            assertEquals(0L, queue.queuedApplicationJobs());
            assertEquals(0L, queue.jobMemoryBytes());
        }
    }

    @Test
    void nonWaitingPermitsIgnoreBothLimitsAndAccountByRootSource() {
        try (var queue = queue(1, 80, 60, 4096L)) {
            var initial = queue.reserveAvailable(ZLinkApplicationJobQueue.Origin.UNPAUSABLE);
            initial.queued(0L); // hits BOTH memory limit (4096) AND unpausable limit (1)
            assertNull(queue.reserveAvailable(ZLinkApplicationJobQueue.Origin.REMOTE));
            assertNull(queue.reserveAvailable(ZLinkApplicationJobQueue.Origin.UNPAUSABLE));

            // 1:N child / STREAM relay / durable record from remote & unpausable succeed
            // immediately
            var remoteChild = queue.acquireImmediate(ZLinkApplicationJobQueue.Origin.REMOTE);
            remoteChild.queued(10L);
            var unpausableRelay =
                    queue.acquireImmediate(ZLinkApplicationJobQueue.Origin.UNPAUSABLE);
            unpausableRelay.queued(20L);

            assertEquals(3L, queue.queuedApplicationJobs());
            assertEquals(2L, queue.unpausableInUse());
            assertEquals(4096L + (4096L + 20L) + (4096L + 40L), queue.jobMemoryBytes());

            initial.close();
            remoteChild.close();
            unpausableRelay.close();
            assertEquals(0L, queue.queuedApplicationJobs());
            assertEquals(0L, queue.unpausableInUse());
            assertEquals(0L, queue.jobMemoryBytes());
        }
    }

    @Test
    void singleGlobalWaitOrderPreventsHeadOfLineBlockingAndBarging() {
        // Part A: older unpausable blocked by count does NOT block newer pausable,
        // and keeps its place ahead of newer unpausable.
        try (var queue = queue(1, 80, 60, 100L * MIB)) {
            var heldU = queue.reserveAvailable(ZLinkApplicationJobQueue.Origin.UNPAUSABLE);
            heldU.queued(0L);
            var olderU =
                    queue.acquire(ZLinkApplicationJobQueue.Origin.UNPAUSABLE).toCompletableFuture();
            var newerU =
                    queue.acquire(ZLinkApplicationJobQueue.Origin.UNPAUSABLE).toCompletableFuture();
            var newerP =
                    queue.acquire(ZLinkApplicationJobQueue.Origin.REMOTE).toCompletableFuture();
            assertFalse(olderU.isDone());
            assertFalse(newerU.isDone());
            assertTrue(newerP.isDone(), "pausable must not wait behind count-blocked unpausable");
            newerP.join().abandonReservation();

            heldU.close();
            assertTrue(olderU.isDone(), "older unpausable kept its place");
            assertFalse(newerU.isDone());
            olderU.join().close();
            assertTrue(newerU.isDone());
            newerU.join().close();
        }

        // Part B: when memory drops below limit and unpausable is below M, strictly older wins.
        try (var queue = queue(1, 80, 60, 4096L)) {
            var held = queue.reserveAvailable(ZLinkApplicationJobQueue.Origin.REMOTE);
            held.queued(0L);
            List<String> order = new ArrayList<>();
            var w1U =
                    queue.acquire(ZLinkApplicationJobQueue.Origin.UNPAUSABLE).toCompletableFuture();
            var w2P = queue.acquire(ZLinkApplicationJobQueue.Origin.REMOTE).toCompletableFuture();
            var w3U =
                    queue.acquire(ZLinkApplicationJobQueue.Origin.UNPAUSABLE).toCompletableFuture();
            w1U.thenAccept(p -> order.add("U1"));
            w2P.thenAccept(p -> order.add("P2"));
            w3U.thenAccept(p -> order.add("U3"));

            held.close();
            assertTrue(w1U.isDone());
            assertTrue(w2P.isDone());
            assertFalse(w3U.isDone(), "U1 took the single unpausable slot");
            assertEquals(List.of("U1", "P2"), order);

            w1U.join().close();
            assertTrue(w3U.isDone());
            assertEquals(List.of("U1", "P2", "U3"), order);
            w2P.join().close();
            w3U.join().close();
        }
    }

    @Test
    void stateApplicationRunsInlineOnTransitioningThread() {
        try (var queue = queue(2, 100, 0, 100L * MIB)) {
            AtomicReference<Thread> appliedThread = new AtomicReference<>();
            List<ReceiveFlowState> applied = new ArrayList<>();
            try (var reg =
                    queue.registerReceiveFlowTarget(
                            state -> {
                                appliedThread.set(Thread.currentThread());
                                applied.add(state);
                            })) {
                var p1 = queue.reserveAvailable(ZLinkApplicationJobQueue.Origin.REMOTE);
                var p2 = queue.reserveAvailable(ZLinkApplicationJobQueue.Origin.REMOTE);
                p1.queued();
                p2.queued();
                assertEquals(Thread.currentThread(), appliedThread.get());
                assertEquals(List.of(ReceiveFlowState.RUNNING, ReceiveFlowState.PAUSED), applied);
                p1.close();
                p2.close();
                assertEquals(Thread.currentThread(), appliedThread.get());
                assertEquals(
                        List.of(
                                ReceiveFlowState.RUNNING,
                                ReceiveFlowState.PAUSED,
                                ReceiveFlowState.RUNNING),
                        applied);
            }
        }
    }

    @Test
    void concurrentMemoryReleaseAndWaiterRegistrationNeverLoseWakeup() throws Exception {
        for (int round = 0; round < 300; round++) {
            try (var queue = queue(1, 80, 60, 4096L)) {
                var held = queue.reserveAvailable(ZLinkApplicationJobQueue.Origin.REMOTE);
                held.queued(0L);
                CyclicBarrier barrier = new CyclicBarrier(2);
                CompletableFuture<ZLinkApplicationJobQueue.Permit> waiter =
                        new CompletableFuture<>();
                Thread releaser =
                        new Thread(
                                () -> {
                                    await(barrier);
                                    held.close();
                                });
                Thread acquirer =
                        new Thread(
                                () -> {
                                    await(barrier);
                                    queue.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                                            .whenComplete(
                                                    (p, err) -> {
                                                        if (err != null)
                                                            waiter.completeExceptionally(err);
                                                        else waiter.complete(p);
                                                    });
                                });
                releaser.start();
                acquirer.start();
                releaser.join();
                acquirer.join();
                waiter.get(5, TimeUnit.SECONDS).close();
                assertEquals(0L, queue.jobMemoryBytes());
                assertEquals(0L, queue.queuedApplicationJobs());
            }
        }
    }

    @Test
    void overlappingPauseAndResumeTransitionsAlwaysEndWithCurrentState() throws Exception {
        try (var queue = queue(10, 80, 60, 100L * MIB)) {
            AtomicReference<ReceiveFlowState> lastApplied = new AtomicReference<>();
            CountDownLatch firstPauseEntered = new CountDownLatch(1);
            CountDownLatch releaseFirstPause = new CountDownLatch(1);
            AtomicInteger pauseCount = new AtomicInteger();
            try (var reg =
                    queue.registerReceiveFlowTarget(
                            state -> {
                                lastApplied.set(state);
                                if (state == ReceiveFlowState.PAUSED
                                        && pauseCount.incrementAndGet() == 1) {
                                    firstPauseEntered.countDown();
                                    try {
                                        assertTrue(releaseFirstPause.await(5, TimeUnit.SECONDS));
                                    } catch (InterruptedException e) {
                                        Thread.currentThread().interrupt();
                                        throw new AssertionError(e);
                                    }
                                }
                            })) {
                List<ZLinkApplicationJobQueue.Permit> permits = new ArrayList<>();
                for (int i = 0; i < 8; i++) {
                    permits.add(queue.reserveAvailable(ZLinkApplicationJobQueue.Origin.REMOTE));
                }
                CompletableFuture<Void> pauseThread =
                        CompletableFuture.runAsync(
                                () -> permits.forEach(ZLinkApplicationJobQueue.Permit::queued));
                assertTrue(firstPauseEntered.await(5, TimeUnit.SECONDS));
                // While thread 1 is applying PAUSED, release permits down to 0 on another thread
                // so the RESUME transition overlaps with the in-flight PAUSED apply.
                CompletableFuture<Void> resumeThread =
                        CompletableFuture.runAsync(
                                () -> permits.forEach(ZLinkApplicationJobQueue.Permit::close));
                // Wait until pressure state has already transitioned back to RUNNING while thread 1
                // is still blocked in the PAUSED binding call.
                while (queue.snapshot().pressureState()
                        != ZLinkApplicationJobQueuePressureState.RUNNING) {
                    Thread.onSpinWait();
                }
                releaseFirstPause.countDown();
                pauseThread.get(5, TimeUnit.SECONDS);
                resumeThread.get(5, TimeUnit.SECONDS);
                assertEquals(
                        ZLinkApplicationJobQueuePressureState.RUNNING,
                        queue.snapshot().pressureState());
                assertEquals(ReceiveFlowState.RUNNING, lastApplied.get());
            }
        }
    }

    @Test
    void newSocketRegistrationRacingWithTransitionAppliesLatestState() throws Exception {
        try (var queue = queue(1, 100, 0, 100L * MIB)) {
            AtomicReference<ReceiveFlowState> lastApplied = new AtomicReference<>();
            CountDownLatch initEntered = new CountDownLatch(1);
            CountDownLatch releaseInit = new CountDownLatch(1);
            AtomicInteger calls = new AtomicInteger();
            CompletableFuture<ZLinkApplicationJobReceiveFlowController.Registration> registered =
                    CompletableFuture.supplyAsync(
                            () ->
                                    queue.registerReceiveFlowTarget(
                                            state -> {
                                                lastApplied.set(state);
                                                if (calls.incrementAndGet() == 1) {
                                                    initEntered.countDown();
                                                    try {
                                                        assertTrue(
                                                                releaseInit.await(
                                                                        5, TimeUnit.SECONDS));
                                                    } catch (InterruptedException e) {
                                                        Thread.currentThread().interrupt();
                                                        throw new AssertionError(e);
                                                    }
                                                }
                                            }));
            assertTrue(initEntered.await(5, TimeUnit.SECONDS));
            var p = queue.reserveAvailable(ZLinkApplicationJobQueue.Origin.REMOTE);
            CompletableFuture<Void> transition = CompletableFuture.runAsync(p::queued);
            releaseInit.countDown();
            var reg = registered.get(5, TimeUnit.SECONDS);
            transition.get(5, TimeUnit.SECONDS);
            assertEquals(ReceiveFlowState.PAUSED, lastApplied.get());
            reg.close();
            p.close();
        }
    }

    @Test
    void concurrentQueuedCrossingLimitNeverThrowsOversubscribed() throws Exception {
        long limit = 4096L + 200L;
        try (var queue = queue(100, 80, 60, limit)) {
            ExecutorService pool = Executors.newFixedThreadPool(4);
            AtomicReference<Throwable> failure = new AtomicReference<>();
            long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(1500);
            var stop = new java.util.concurrent.atomic.AtomicBoolean();
            try {
                List<java.util.concurrent.Future<?>> tasks = new ArrayList<>();
                // Two threads repeatedly push job memory across the cap via lock-free queued()
                // and immediately release it.
                for (int t = 0; t < 2; t++) {
                    tasks.add(
                            pool.submit(
                                    () -> {
                                        while (!stop.get() && failure.get() == null) {
                                            var p =
                                                    queue.acquireImmediate(
                                                            ZLinkApplicationJobQueue.Origin.REMOTE);
                                            try {
                                                p.queued(200L);
                                            } catch (Throwable ex) {
                                                failure.compareAndSet(null, ex);
                                                p.abandonReservation();
                                                return;
                                            }
                                            p.close();
                                        }
                                    }));
                }
                // Two threads hammer reserveAvailable() and acquire() across the same memory edge.
                for (int t = 0; t < 2; t++) {
                    final boolean useAcquire = t == 1;
                    tasks.add(
                            pool.submit(
                                    () -> {
                                        while (!stop.get() && failure.get() == null) {
                                            try {
                                                if (useAcquire) {
                                                    var stage =
                                                            queue.acquire(
                                                                    ZLinkApplicationJobQueue.Origin
                                                                            .REMOTE);
                                                    var fut = stage.toCompletableFuture();
                                                    if (fut.isDone()) {
                                                        fut.join().abandonReservation();
                                                    } else {
                                                        fut.cancel(false);
                                                    }
                                                } else {
                                                    var p =
                                                            queue.reserveAvailable(
                                                                    ZLinkApplicationJobQueue.Origin
                                                                            .REMOTE);
                                                    if (p != null) {
                                                        p.abandonReservation();
                                                    }
                                                }
                                            } catch (Throwable ex) {
                                                failure.compareAndSet(null, ex);
                                                return;
                                            }
                                        }
                                    }));
                }
                while (System.nanoTime() < deadlineNanos && failure.get() == null) {
                    Thread.onSpinWait();
                }
                stop.set(true);
                for (var task : tasks) {
                    task.get(5, TimeUnit.SECONDS);
                }
                assertNull(failure.get(), () -> "unexpected failure: " + failure.get());
                assertEquals(0L, queue.queuedApplicationJobs());
                assertEquals(0L, queue.jobMemoryBytes());
            } finally {
                stop.set(true);
                pool.shutdownNow();
                assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    void invalidPayloadBytesDoesNotLeavePermitStuckInQueuing() {
        try (var queue = queue(4, 80, 60, 100L * MIB)) {
            var permit = queue.reserveAvailable(ZLinkApplicationJobQueue.Origin.UNPAUSABLE);
            assertNotNull(permit);
            org.junit.jupiter.api.Assertions.assertThrows(
                    IllegalArgumentException.class, () -> permit.queued(-1L));
            // Must return immediately (no spin on STATE_QUEUING) and leave counts at zero.
            permit.close();
            assertEquals(0L, queue.queuedApplicationJobs());
            assertEquals(0L, queue.unpausableInUse());
            assertEquals(0L, queue.jobMemoryBytes());
        }
    }

    private static void await(CyclicBarrier barrier) {
        try {
            barrier.await(5, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    private static ZLinkApplicationJobQueue queue(
            long limit, int pausePercent, int resumePercent, long jobMemoryLimitBytes) {
        return new ZLinkApplicationJobQueue(
                ZLinkApplicationJobQueueProfile.BALANCED,
                OptionalLong.of(limit),
                new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null),
                pausePercent,
                resumePercent,
                System::nanoTime,
                jobMemoryLimitBytes);
    }
}
