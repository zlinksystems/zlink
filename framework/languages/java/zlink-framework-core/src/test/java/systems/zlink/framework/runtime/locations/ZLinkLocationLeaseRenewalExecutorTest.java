package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimed;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseReleaseResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseRenewResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseRenewed;
import systems.zlink.framework.testing.ZLinkLocationStoreTestAdapter;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

final class ZLinkLocationLeaseRenewalExecutorTest {
    @Test
    void renewalStartsAndSettlesOnDedicatedPlatformExecutorWhenVirtualCarriersAreBusy()
            throws Exception {
        var renewalThread = new AtomicReference<Thread>();
        var renewals = new AtomicInteger();
        ExecutorService storeResponder =
                Executors.newSingleThreadExecutor(
                        r -> {
                            Thread t = new Thread(r, "test-location-store-responder");
                            t.setDaemon(true);
                            return t;
                        });
        var store =
                new LeaseStore() {
                    @Override
                    public CompletionStage<ZLinkOwnerLeaseRenewResult> renewOwnerLease(
                            ZLinkLocationOwnerToken token, Duration ttl) {
                        renewalThread.set(Thread.currentThread());
                        renewals.incrementAndGet();
                        var future = new CompletableFuture<ZLinkOwnerLeaseRenewResult>();
                        storeResponder.execute(
                                () ->
                                        future.complete(
                                                new ZLinkOwnerLeaseRenewed(
                                                        Instant.EPOCH.plus(ttl), Instant.EPOCH)));
                        return future;
                    }
                };
        var clock = new AtomicLong(1L);
        var scheduler = new ZLinkLocationFirstHeartbeatTest.RecordingScheduler();
        var releaseSpinners = new AtomicBoolean(false);
        int carrierCount = Math.max(4, Runtime.getRuntime().availableProcessors());
        var spinnersRunning = new CountDownLatch(carrierCount);
        List<Thread> spinners = new ArrayList<>(carrierCount);
        long safetyDeadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(35);
        try (var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(store),
                        "owner",
                        Duration.ofSeconds(15),
                        Duration.ofSeconds(5),
                        Duration.ofSeconds(3),
                        clock::get,
                        scheduler)) {
            runtime.start(RoutingId.from("node")).toCompletableFuture().join();
            var heartbeat =
                    scheduler.tasks.stream()
                            .filter(
                                    t ->
                                            !t.isDone()
                                                    && !t.isCancelled()
                                                    && t.getDelay(TimeUnit.SECONDS) == 5)
                            .findFirst()
                            .orElseThrow();

            for (int i = 0; i < carrierCount; i++) {
                spinners.add(
                        Thread.startVirtualThread(
                                () -> {
                                    spinnersRunning.countDown();
                                    while (!releaseSpinners.get()
                                            && System.nanoTime() < safetyDeadlineNanos) {
                                        Thread.onSpinWait();
                                    }
                                }));
            }
            assertTrue(
                    spinnersRunning.await(30, TimeUnit.SECONDS),
                    "virtual-thread spinners must start");

            clock.addAndGet(Duration.ofSeconds(5).toNanos());
            var nextScheduled = scheduler.nextTask(t -> t.getDelay(TimeUnit.SECONDS) == 5);
            heartbeat.run();
            var next = nextScheduled.get(30, TimeUnit.SECONDS);
            assertNotNull(next, "next heartbeat must be scheduled promptly");
            assertEquals(1, renewals.get(), "renewal must execute promptly");
            assertTrue(runtime.isOwnerAdmissionOpen(), "admission must stay open");
            assertNotNull(renewalThread.get());
            assertFalse(
                    renewalThread.get().isVirtual(),
                    "renewal state lane must run on a dedicated platform thread");
        } finally {
            releaseSpinners.set(true);
            for (Thread spinner : spinners) spinner.join(TimeUnit.SECONDS.toMillis(30));
            storeResponder.shutdownNow();
            storeResponder.close();
        }
    }

    @Test
    void actualStallExceedingIntervalPlusTimeoutClosesAdmissionByRule4() throws Exception {
        var pending = new CompletableFuture<ZLinkOwnerLeaseRenewResult>();
        var store =
                new LeaseStore() {
                    @Override
                    public CompletionStage<ZLinkOwnerLeaseRenewResult> renewOwnerLease(
                            ZLinkLocationOwnerToken token, Duration ttl) {
                        return pending;
                    }
                };
        var clock = new AtomicLong(1L);
        var scheduler = new ZLinkLocationFirstHeartbeatTest.RecordingScheduler();
        try (var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(store),
                        "owner",
                        Duration.ofSeconds(15),
                        Duration.ofSeconds(5),
                        Duration.ofSeconds(3),
                        clock::get,
                        scheduler)) {
            runtime.start(RoutingId.from("node")).toCompletableFuture().join();
            assertTrue(runtime.isOwnerAdmissionOpen());
            var heartbeat =
                    scheduler.tasks.stream()
                            .filter(
                                    t ->
                                            !t.isDone()
                                                    && !t.isCancelled()
                                                    && t.getDelay(TimeUnit.SECONDS) == 5)
                            .findFirst()
                            .orElseThrow();
            var timeoutScheduled = scheduler.nextTask(t -> t.getDelay(TimeUnit.SECONDS) == 3);
            // Simulate an actual stall exceeding interval (5s) + renew timeout (3s).
            clock.addAndGet(Duration.ofSeconds(8).plusMillis(1).toNanos());
            heartbeat.run();
            timeoutScheduled.get(30, TimeUnit.SECONDS);
            assertFalse(
                    runtime.isOwnerAdmissionOpen(),
                    "Rule 4 must close admission after an actual stall past interval + timeout");
            var nextScheduled = scheduler.nextTask(t -> t.getDelay(TimeUnit.SECONDS) == 5);
            pending.complete(
                    new ZLinkOwnerLeaseRenewed(Instant.EPOCH.plusSeconds(15), Instant.EPOCH));
            nextScheduled.get(30, TimeUnit.SECONDS);
            assertTrue(
                    runtime.isOwnerAdmissionOpen(),
                    "admission must reopen after renewal completes");
        } finally {
            pending.completeExceptionally(new java.util.concurrent.CancellationException());
        }
    }

    @Test
    void closeStopsDedicatedStateLaneThreadAfterStopSettlementAndIsIdempotent() throws Exception {
        var released = new AtomicBoolean(false);
        var laneThread = new AtomicReference<Thread>();
        var store =
                new LeaseStore() {
                    @Override
                    public CompletionStage<ZLinkOwnerLeaseRenewResult> renewOwnerLease(
                            ZLinkLocationOwnerToken token, Duration ttl) {
                        laneThread.set(Thread.currentThread());
                        return CompletableFuture.completedFuture(
                                new ZLinkOwnerLeaseRenewed(Instant.EPOCH.plus(ttl), Instant.EPOCH));
                    }

                    @Override
                    public CompletionStage<ZLinkOwnerLeaseReleaseResult> releaseOwnerLease(
                            ZLinkLocationOwnerToken token) {
                        released.set(true);
                        return CompletableFuture.completedFuture(
                                ZLinkOwnerLeaseReleaseResult.RELEASED);
                    }
                };
        var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(store),
                        Duration.ofSeconds(15),
                        Duration.ofSeconds(5));
        try {
            runtime.start(RoutingId.from("node")).toCompletableFuture().join();
            Thread dedicated =
                    runtime.stateLane
                            .runAsync(Thread::currentThread)
                            .toCompletableFuture()
                            .get(30, TimeUnit.SECONDS);
            assertTrue(
                    runtime.renewOwnerLeaseOnce().toCompletableFuture().get(30, TimeUnit.SECONDS));
            assertNotNull(dedicated);
            assertFalse(dedicated.isVirtual(), "state lane must use a dedicated platform thread");
            assertEquals("zlink-location-state-lane", dedicated.getName());
            assertTrue(dedicated.isAlive());
            assertNotNull(laneThread.get());
            assertFalse(
                    laneThread.get().isVirtual(),
                    "renewal continuation must not use a virtual thread");
            assertEquals("zlink-location-renewal-completion", laneThread.get().getName());
            var holdLane = new CountDownLatch(1);
            var laneHeld = new CountDownLatch(1);
            runtime.stateLane.runAsync(
                    () -> {
                        laneHeld.countDown();
                        try {
                            holdLane.await(30, TimeUnit.SECONDS);
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                        }
                        return null;
                    });
            assertTrue(laneHeld.await(30, TimeUnit.SECONDS));
            var nonRenewalCompletion =
                    runtime.stateLane
                            .runAsync(() -> "ok")
                            .thenApply(ignored -> Thread.currentThread())
                            .toCompletableFuture();
            holdLane.countDown();
            Thread nonRenewalCompletionThread = nonRenewalCompletion.get(30, TimeUnit.SECONDS);
            assertTrue(
                    nonRenewalCompletionThread.isVirtual(),
                    "non-renewal completions must stay on the default virtual-thread executor");

            runtime.stop().toCompletableFuture().get(30, TimeUnit.SECONDS);
            assertTrue(released.get(), "stop must release the owner lease before close");
            assertTrue(
                    dedicated.isAlive(),
                    "dedicated state lane thread must remain alive until close");

            runtime.close();
            dedicated.join(TimeUnit.SECONDS.toMillis(30));
            assertFalse(
                    dedicated.isAlive(), "close must terminate the dedicated state lane thread");
            assertDoesNotThrow(runtime::close, "close must be idempotent");
        } finally {
            runtime.close();
        }
    }

    @Test
    void closeDoesNotWaitForBlockedOwnerLeaseRenewalProviderCall() throws Exception {
        var enteredProvider = new CountDownLatch(1);
        var releaseProvider = new CountDownLatch(1);
        var store =
                new LeaseStore() {
                    @Override
                    public CompletionStage<ZLinkOwnerLeaseRenewResult> renewOwnerLease(
                            ZLinkLocationOwnerToken token, Duration ttl) {
                        enteredProvider.countDown();
                        try {
                            releaseProvider.await(35, TimeUnit.SECONDS);
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                        }
                        return CompletableFuture.completedFuture(
                                new ZLinkOwnerLeaseRenewed(Instant.EPOCH.plus(ttl), Instant.EPOCH));
                    }
                };
        var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(store),
                        Duration.ofSeconds(15),
                        Duration.ofSeconds(5));
        try {
            runtime.start(RoutingId.from("node")).toCompletableFuture().join();
            runtime.renewOwnerLeaseOnce();
            assertTrue(
                    enteredProvider.await(30, TimeUnit.SECONDS),
                    "renewal must enter the provider call");
            var closeDone = CompletableFuture.runAsync(runtime::close);
            assertDoesNotThrow(
                    () -> closeDone.get(30, TimeUnit.SECONDS),
                    "close() must not wait for a blocked provider renewOwnerLease call");
        } finally {
            releaseProvider.countDown();
            runtime.close();
        }
    }

    @Test
    void blockedListAllMeshNodesInLeaseWorkDoesNotStallNextRenewal() throws Exception {
        var scanEntered = new CountDownLatch(1);
        var releaseScan = new CountDownLatch(1);
        var secondRenewalEntered = new CountDownLatch(1);
        var renewalCount = new AtomicInteger();
        var store =
                new LeaseStore() {
                    @Override
                    public CompletionStage<ZLinkOwnerLeaseRenewResult> renewOwnerLease(
                            ZLinkLocationOwnerToken token, Duration ttl) {
                        if (renewalCount.incrementAndGet() >= 2) {
                            secondRenewalEntered.countDown();
                        }
                        return CompletableFuture.completedFuture(
                                new ZLinkOwnerLeaseRenewed(Instant.EPOCH.plus(ttl), Instant.EPOCH));
                    }

                    @Override
                    public CompletionStage<
                                    java.util.List<
                                            systems.zlink.framework.runtime.internal.locations
                                                    .ZLinkMeshNodeDescriptor>>
                            listAllMeshNodes() {
                        scanEntered.countDown();
                        try {
                            releaseScan.await(30, TimeUnit.SECONDS);
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                        }
                        return CompletableFuture.completedFuture(java.util.List.of());
                    }
                };
        var clock = new AtomicLong(1L);
        var scheduler = new ZLinkLocationFirstHeartbeatTest.RecordingScheduler();
        try (var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(store),
                        "owner",
                        Duration.ofSeconds(15),
                        Duration.ofSeconds(5),
                        Duration.ofSeconds(3),
                        clock::get,
                        scheduler)) {
            runtime.start(RoutingId.from("node")).toCompletableFuture().join();
            var firstHeartbeat =
                    scheduler.tasks.stream()
                            .filter(
                                    t ->
                                            !t.isDone()
                                                    && !t.isCancelled()
                                                    && t.getDelay(TimeUnit.SECONDS) == 5)
                            .findFirst()
                            .orElseThrow();
            clock.addAndGet(Duration.ofSeconds(5).toNanos());
            var nextScheduled = scheduler.nextTask(t -> t.getDelay(TimeUnit.SECONDS) == 5);
            firstHeartbeat.run();
            assertTrue(
                    scanEntered.await(30, TimeUnit.SECONDS),
                    "first renewal must invoke listAllMeshNodes");
            var secondHeartbeat = nextScheduled.get(30, TimeUnit.SECONDS);
            clock.addAndGet(Duration.ofSeconds(5).toNanos());
            secondHeartbeat.run();
            assertTrue(
                    secondRenewalEntered.await(30, TimeUnit.SECONDS),
                    "next renewal must reach Store even while listAllMeshNodes blocks its thread");
        } finally {
            releaseScan.countDown();
        }
    }

    @Test
    void discardIsolatedDuringRenewalCompletesOnRenewalExecutor() throws Exception {
        var discardContinuationThread = new AtomicReference<Thread>();
        var holdLane = new CountDownLatch(1);
        var laneHeld = new CountDownLatch(1);
        var runtimeRef = new AtomicReference<ZLinkLocationRuntime>();
        var store =
                new LeaseStore() {
                    @Override
                    public CompletionStage<ZLinkOwnerLeaseRenewResult> renewOwnerLease(
                            ZLinkLocationOwnerToken token,
                            Duration ttl,
                            java.util.function.Function<
                                            java.util.Set<String>,
                                            CompletionStage<java.util.Set<String>>>
                                    discard) {
                        // Hold the state lane briefly so discard.apply(...) completes after
                        // thenApply(...) attaches, deterministically observing its completion
                        // executor.
                        runtimeRef
                                .get()
                                .stateLane
                                .runAsync(
                                        () -> {
                                            laneHeld.countDown();
                                            try {
                                                holdLane.await(30, TimeUnit.SECONDS);
                                            } catch (InterruptedException interrupted) {
                                                Thread.currentThread().interrupt();
                                            }
                                            return null;
                                        });
                        try {
                            assertTrue(laneHeld.await(30, TimeUnit.SECONDS));
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                            throw new RuntimeException(interrupted);
                        }
                        var stage =
                                discard.apply(java.util.Set.of())
                                        .thenApply(
                                                ignored -> {
                                                    discardContinuationThread.set(
                                                            Thread.currentThread());
                                                    return (ZLinkOwnerLeaseRenewResult)
                                                            new ZLinkOwnerLeaseRenewed(
                                                                    Instant.EPOCH.plus(ttl),
                                                                    Instant.EPOCH);
                                                });
                        holdLane.countDown();
                        return stage;
                    }
                };
        var clock = new AtomicLong(1L);
        var scheduler = new ZLinkLocationFirstHeartbeatTest.RecordingScheduler();
        try (var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(store),
                        "owner",
                        Duration.ofSeconds(15),
                        Duration.ofSeconds(5),
                        Duration.ofSeconds(3),
                        clock::get,
                        scheduler)) {
            runtimeRef.set(runtime);
            runtime.start(RoutingId.from("node")).toCompletableFuture().join();
            clock.addAndGet(Duration.ofSeconds(5).toNanos());
            assertTrue(
                    runtime.renewOwnerLeaseOnce().toCompletableFuture().get(30, TimeUnit.SECONDS));
            Thread thread = discardContinuationThread.get();
            assertNotNull(thread, "discardIsolated callback must complete");
            assertFalse(
                    thread.isVirtual(),
                    "discardIsolated must not complete on the virtual thread pool; ran on "
                            + thread.getName());
            assertTrue(
                    thread.getName().startsWith("zlink-location-renewal-completion"),
                    "expected renewal completion thread, got " + thread.getName());
        } finally {
            holdLane.countDown();
        }
    }

    @Test
    void renewalContinuationAlwaysRunsOnRenewalCompletionExecutorEvenWhenLaneIsIdle()
            throws Exception {
        var renewalThreads = new java.util.concurrent.CopyOnWriteArrayList<Thread>();
        var store =
                new LeaseStore() {
                    @Override
                    public CompletionStage<ZLinkOwnerLeaseRenewResult> renewOwnerLease(
                            ZLinkLocationOwnerToken token, Duration ttl) {
                        renewalThreads.add(Thread.currentThread());
                        return CompletableFuture.completedFuture(
                                new ZLinkOwnerLeaseRenewed(Instant.EPOCH.plus(ttl), Instant.EPOCH));
                    }
                };
        try (var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(store),
                        Duration.ofSeconds(15),
                        Duration.ofSeconds(5))) {
            runtime.start(RoutingId.from("node")).toCompletableFuture().join();
            for (int i = 0; i < 20; i++) {
                var done = new CompletableFuture<Boolean>();
                Thread.startVirtualThread(
                        () ->
                                runtime.renewOwnerLeaseOnce()
                                        .whenComplete(
                                                (ok, err) -> {
                                                    if (err != null)
                                                        done.completeExceptionally(err);
                                                    else done.complete(ok);
                                                }));
                assertTrue(done.get(30, TimeUnit.SECONDS));
            }
            assertEquals(20, renewalThreads.size());
            for (Thread t : renewalThreads) {
                assertFalse(
                        t.isVirtual(),
                        "renewal continuation must not run on a virtual thread; ran on "
                                + t.getName());
                assertEquals(
                        "zlink-location-renewal-completion",
                        t.getName(),
                        "renewal continuation must always run on zlink-location-renewal-completion");
            }
        }
    }

    @Test
    void executionCloseAfterRuntimeCloseCompletesCleanupWithoutThrowing() throws Exception {
        var store =
                new LeaseStore() {
                    @Override
                    public CompletionStage<ZLinkOwnerLeaseRenewResult> renewOwnerLease(
                            ZLinkLocationOwnerToken token, Duration ttl) {
                        return CompletableFuture.completedFuture(
                                new ZLinkOwnerLeaseRenewed(Instant.EPOCH.plus(ttl), Instant.EPOCH));
                    }
                };
        var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(store),
                        Duration.ofSeconds(15),
                        Duration.ofSeconds(5));
        try {
            runtime.start(RoutingId.from("node")).toCompletableFuture().join();
            var execution = runtime.execution("actor-late-close", () -> true, () -> null, () -> {});
            runtime.close();
            assertDoesNotThrow(
                    () -> execution.close(),
                    "closing an Execution after runtime.close() must complete cleanup instead of throwing state lane is closed");
            assertFalse(execution.authorityConfirmed());
        } finally {
            runtime.close();
        }
    }

    private abstract static class LeaseStore extends ZLinkLocationStoreTestAdapter {
        @Override
        public CompletionStage<Long> removeAllByOwner(ZLinkLocationOwnerToken owner) {
            return CompletableFuture.completedFuture(0L);
        }

        @Override
        public CompletionStage<ZLinkOwnerLeaseClaimResult> claimOwnerLease(
                String ownerId, Duration ttl) {
            return CompletableFuture.completedFuture(
                    new ZLinkOwnerLeaseClaimed(
                            new ZLinkLocationOwnerToken(ownerId, 1),
                            Instant.EPOCH.plus(ttl),
                            Instant.EPOCH));
        }
    }
}
