package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;

import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.spots.*;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

final class ZLinkRelocationInitializationTest {
    @Test
    void discardDuringInitializationKeepsLaterLifecycleBehindThePreparationResult() {
        var queue =
                new ZLinkSerialExecutionQueue(
                        Runnable::run,
                        systems.zlink.framework.execution.ZLinkExecutionLanePolicy.spot());
        var serials =
                new ZLinkSpotSerialExecutor(
                        queue,
                        Runnable::run,
                        Runnable::run,
                        systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode.SPOT_WIDE,
                        false);
        serials.prepareRelocationTarget(() -> CompletableFuture.completedFuture(null))
                .toCompletableFuture()
                .join();
        var resume = new CompletableFuture<Void>();
        var initialization =
                serials.continueActivationPreparation(
                                () -> ZLinkSerialExecutionQueue.yieldCurrent(resume))
                        .toCompletableFuture();
        serials.discardActivationPreparation().toCompletableFuture().join();
        serials.releaseRelocationPreparation().toCompletableFuture().join();
        var later =
                queue.enqueueLifecycleBarrier(() -> CompletableFuture.completedFuture(null))
                        .toCompletableFuture();
        assertFalse(initialization.isDone());
        assertFalse(later.isDone());
        resume.complete(null);
        initialization.join();
        later.join();
        queue.close();
    }

    @Test
    void preparationRetainsRecordAndAdmissionThroughInitializationAndPublication() {
        var queue =
                new ZLinkSerialExecutionQueue(
                        Runnable::run,
                        systems.zlink.framework.execution.ZLinkExecutionLanePolicy.spot());
        var serials =
                new ZLinkSpotSerialExecutor(
                        queue,
                        Runnable::run,
                        Runnable::run,
                        systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode.SPOT_WIDE,
                        false);
        serials.prepareRelocationTarget(
                        () -> {
                            assertTrue(queue.isCurrent());
                            return CompletableFuture.completedFuture(null);
                        })
                .toCompletableFuture()
                .join();
        var packetRan = new java.util.concurrent.atomic.AtomicBoolean();
        var packet =
                queue.enqueue(
                                () -> {
                                    packetRan.set(true);
                                    return CompletableFuture.completedFuture(null);
                                },
                                null)
                        .toCompletableFuture();
        var resume = new CompletableFuture<Void>();
        var initialization =
                serials.continueActivationPreparation(
                                () -> {
                                    assertTrue(queue.isCurrent());
                                    return ZLinkSerialExecutionQueue.yieldCurrent(resume)
                                            .thenRun(
                                                    () -> {
                                                        assertTrue(queue.isCurrent());
                                                        assertFalse(packetRan.get());
                                                    });
                                })
                        .toCompletableFuture();
        assertFalse(initialization.isDone());
        assertFalse(packet.isDone());
        resume.complete(null);
        initialization.join();
        assertFalse(packet.isDone());
        serials.finishActivationPreparation().toCompletableFuture().join();
        assertFalse(packet.isDone());
        serials.releaseRelocationPreparation().toCompletableFuture().join();
        packet.join();
        assertTrue(packetRan.get());
        queue.close();
    }

    @Test
    void parentLifecycleCanPrepareInitializeAndDiscardTargetWithoutWaitingOnItself()
            throws Exception {
        var parent =
                new ZLinkSerialExecutionQueue(
                        Runnable::run,
                        systems.zlink.framework.execution.ZLinkExecutionLanePolicy.spot());
        var target =
                new ZLinkSerialExecutionQueue(
                        Runnable::run,
                        systems.zlink.framework.execution.ZLinkExecutionLanePolicy.spot());
        var serials =
                new ZLinkSpotSerialExecutor(
                        target,
                        Runnable::run,
                        Runnable::run,
                        systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode.SPOT_WIDE,
                        false);
        var initialized = new java.util.concurrent.atomic.AtomicBoolean();
        var result =
                parent.enqueueLifecycleBarrier(
                                () ->
                                        serials.prepareRelocationTarget(
                                                        () ->
                                                                CompletableFuture.completedFuture(
                                                                        null))
                                                .thenCompose(
                                                        ignored ->
                                                                serials
                                                                        .continueActivationPreparation(
                                                                                () -> {
                                                                                    assertTrue(
                                                                                            target
                                                                                                    .isCurrent());
                                                                                    initialized.set(
                                                                                            true);
                                                                                    return CompletableFuture
                                                                                            .completedFuture(
                                                                                                    null);
                                                                                }))
                                                .thenCompose(
                                                        ignored ->
                                                                serials
                                                                        .discardActivationPreparation())
                                                .thenCompose(
                                                        ignored ->
                                                                serials
                                                                        .releaseRelocationPreparation()))
                        .toCompletableFuture();
        result.get(3, TimeUnit.SECONDS);
        assertTrue(initialized.get());
        target.enqueueLifecycleBarrier(() -> CompletableFuture.completedFuture(null))
                .toCompletableFuture()
                .join();
        parent.close();
        target.close();
    }

    @Test
    void discardBeforeInitializationTerminatesPreparationAndRejectsPendingPacket() {
        var queue =
                new ZLinkSerialExecutionQueue(
                        Runnable::run,
                        systems.zlink.framework.execution.ZLinkExecutionLanePolicy.spot());
        var serials =
                new ZLinkSpotSerialExecutor(
                        queue,
                        Runnable::run,
                        Runnable::run,
                        systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode.SPOT_WIDE,
                        false);
        serials.prepareRelocationTarget(() -> CompletableFuture.completedFuture(null))
                .toCompletableFuture()
                .join();
        var packet =
                queue.enqueue(
                                () -> {
                                    fail("discarded target must not execute a pending packet");
                                    return CompletableFuture.completedFuture(null);
                                },
                                null)
                        .toCompletableFuture();
        serials.discardActivationPreparation().toCompletableFuture().join();
        serials.releaseRelocationPreparation().toCompletableFuture().join();
        assertThrows(CompletionException.class, packet::join);
        queue.enqueueLifecycleBarrier(() -> CompletableFuture.completedFuture(null))
                .toCompletableFuture()
                .join();
        queue.close();
    }

    @Test
    void onlyTargetShutdownMarkerPropagatesRelocationInitializationCancellation() {
        var reports = new AtomicInteger();
        var synchronousFailure = new IllegalStateException("synchronous initialize failure");
        SpotActivationBase.handleRelocationInitializationFailure(
                synchronousFailure,
                reported -> {
                    assertSame(synchronousFailure, reported);
                    reports.incrementAndGet();
                });
        assertEquals(1, reports.get());

        var asynchronousFailure = new IllegalStateException("stage initialize failure");
        SpotActivationBase.handleRelocationInitializationFailure(
                new CompletionException(asynchronousFailure),
                reported -> {
                    assertSame(asynchronousFailure, reported);
                    reports.incrementAndGet();
                });
        assertEquals(2, reports.get());

        var cancellation = new CancellationException("initialization cancelled");
        SpotActivationBase.handleRelocationInitializationFailure(
                cancellation,
                reported -> {
                    assertSame(cancellation, reported);
                    reports.incrementAndGet();
                });
        assertEquals(3, reports.get());

        var propagated =
                assertThrows(
                        CompletionException.class,
                        () ->
                                SpotActivationBase.handleRelocationInitializationFailure(
                                        new CompletionException(
                                                new TargetShutdownCancellationException()),
                                        ignored -> reports.incrementAndGet()));
        assertInstanceOf(TargetShutdownCancellationException.class, propagated.getCause());
        assertEquals(3, reports.get(), "shutdown preserves the application failure count");
    }

    @Test
    void ordinaryInitializeOwnsRecordAndPublicYieldSucceeds() throws Exception {
        run(false, 1);
    }

    @Test
    void relocatedInitializeOwnsRecordAndPublicYieldSucceeds() throws Exception {
        run(true, 1);
    }

    @RepeatedTest(10)
    void relocatedInitializeRepeated() throws Exception {
        run(true, 1);
    }

    @Test
    void relocatedInitializeUnderEightWorkers() throws Exception {
        run(true, 16);
    }

    @Test
    void sealFirstHoldsLifecycleAndRejectsBarrier() {
        var queue =
                new ZLinkSerialExecutionQueue(
                        Runnable::run,
                        systems.zlink.framework.execution.ZLinkExecutionLanePolicy.spot());
        var seal = queue.trySealRelocation().toCompletableFuture().join().orElseThrow();
        var entered = new java.util.concurrent.atomic.AtomicBoolean();
        var held =
                queue.enqueueBarrierNext(
                                () -> {
                                    entered.set(true);
                                    return CompletableFuture.completedFuture(null);
                                },
                                null)
                        .toCompletableFuture();
        var barrier = queue.enqueueLifecycleBarrier(() -> CompletableFuture.completedFuture(null));
        var failure =
                assertThrows(CompletionException.class, () -> barrier.toCompletableFuture().join());
        assertEquals("queue relocation is in progress", failure.getCause().getMessage());
        assertFalse(held.isDone());
        assertFalse(entered.get());
        assertTrue(queue.abortRelocation(seal).toCompletableFuture().join());
        held.join();
        assertTrue(entered.get());
        queue.close();
    }

    @Test
    void recordFirstCanSealAndResumeItsLifecycleContinuation() {
        var queue =
                new ZLinkSerialExecutionQueue(
                        Runnable::run,
                        systems.zlink.framework.execution.ZLinkExecutionLanePolicy.spot());
        var trigger = new CompletableFuture<Void>();
        var seal =
                new java.util.concurrent.atomic.AtomicReference<
                        ZLinkSerialExecutionQueue.RelocationSeal>();
        var resumed = new java.util.concurrent.atomic.AtomicBoolean();
        var result =
                queue.enqueueLifecycleBarrier(
                                () -> {
                                    var handle = queue.captureActiveTurnSealHandle().orElseThrow();
                                    seal.set(
                                            queue.trySealRelocation(handle)
                                                    .toCompletableFuture()
                                                    .join()
                                                    .orElseThrow());
                                    return ZLinkSerialExecutionQueue.yieldCurrent(trigger)
                                            .thenRun(
                                                    () -> {
                                                        resumed.set(queue.isCurrent());
                                                    });
                                })
                        .toCompletableFuture();
        assertFalse(result.isDone());
        trigger.complete(null);
        result.join();
        assertTrue(resumed.get());
        assertTrue(queue.abortRelocation(seal.get()).toCompletableFuture().join());
        queue.close();
    }

    private static DefaultZLinkFrameworkOptions probeOptions() {
        var options = new DefaultZLinkFrameworkOptions();
        options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.DETAILED);
        options.addLocationStore(new ZLinkInMemoryLocationRepository());
        options.addRouteMesh("mesh")
                .listen("inproc://d2526-" + UUID.randomUUID())
                .objects()
                .server()
                .addSpotFactory("diagnostic", ProbeSpot.class, f -> f.disableRelocation());
        return options;
    }

    @Test
    void shutdownDuringSynchronousInitializationOwnsTheRegisteredWait() throws Exception {
        try (var framework = ZLinkFrameworkRuntimeTestAccess.start(probeOptions())) {
            var host = ZLinkFrameworkRuntimeTestAccess.spots(framework);
            var result =
                    host.awaitActivationInitialization(
                            () -> {
                                host.beginClose();
                                throw new IllegalStateException("late callback failure");
                            });
            var failure =
                    assertThrows(CompletionException.class, result.toCompletableFuture()::join);
            assertInstanceOf(TargetShutdownCancellationException.class, failure.getCause());
            var invoked = new AtomicBoolean();
            var closed =
                    host.awaitActivationInitialization(
                            () -> {
                                invoked.set(true);
                                return CompletableFuture.completedFuture(null);
                            });
            assertFalse(invoked.get());
            assertInstanceOf(
                    TargetShutdownCancellationException.class,
                    assertThrows(CompletionException.class, closed.toCompletableFuture()::join)
                            .getCause());
        }
    }

    @Test
    void callbackFailureAndShutdownChooseOneRelocationOutcome() throws Exception {
        try (var framework = ZLinkFrameworkRuntimeTestAccess.start(probeOptions())) {
            var host = ZLinkFrameworkRuntimeTestAccess.spots(framework);
            var lifecycle = host.spotLifecycle();
            var envelope =
                    ZLinkSpotTimerRelocationEnvelope.encode(
                            new ZLinkSpotTimerRegistry.FrozenTimers(List.of()));
            var prepared =
                    lifecycle
                            .prepareRelocationReserved("mesh", ProbeSpot.class, "race", 1, envelope)
                            .toCompletableFuture()
                            .get(10, TimeUnit.SECONDS);
            var spot = (ProbeSpot) lifecycle.preparedSpot(prepared);
            spot.gate = new CompletableFuture<>();
            var errors = ZLinkSpotRuntimeTestAccess.dispatchErrors(host);
            long before = errors.reportedCount();
            try {
                var ready = new AtomicBoolean();
                var outcome =
                        lifecycle
                                .completeRelocationReady(prepared)
                                .thenRun(() -> ready.set(true))
                                .toCompletableFuture();
                spot.entered.get(10, TimeUnit.SECONDS);
                var start = new CompletableFuture<Void>();
                var shutdown = start.thenRunAsync(host::sealAdmissionsForShutdown);
                var callback =
                        start.thenRunAsync(
                                () ->
                                        spot.gate.completeExceptionally(
                                                new IllegalStateException("initialize failed")));
                start.complete(null);
                CompletableFuture.allOf(shutdown, callback).get(10, TimeUnit.SECONDS);
                var failure = outcome.handle((ignored, error) -> error).get(10, TimeUnit.SECONDS);
                if (failure == null) {
                    assertTrue(ready.get());
                    assertEquals(before + 1, errors.reportedCount());
                } else {
                    assertInstanceOf(
                            TargetShutdownCancellationException.class,
                            SpotActivationBase.unwrapCompletion(failure));
                    assertFalse(ready.get());
                    assertEquals(before, errors.reportedCount());
                }
            } finally {
                lifecycle.discardReserved(prepared).toCompletableFuture().join();
            }
        }
    }

    private void run(boolean target, int count) throws Exception {
        var options = probeOptions();
        try (var framework = ZLinkFrameworkRuntimeTestAccess.start(options);
                var pool = Executors.newFixedThreadPool(Math.min(count, 8))) {
            var host =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(
                            framework);
            var lifecycle = host.spotLifecycle();
            var envelope =
                    ZLinkSpotTimerRelocationEnvelope.encode(
                            new ZLinkSpotTimerRegistry.FrozenTimers(List.of()));
            var futures = new ArrayList<CompletableFuture<ProbeSpot>>();
            for (int i = 0; i < count; i++) {
                final var id = "probe-" + i + "-" + UUID.randomUUID();
                futures.add(
                        CompletableFuture.supplyAsync(
                                () -> {
                                    var prepared =
                                            (target
                                                            ? lifecycle.prepareRelocationReserved(
                                                                    "mesh",
                                                                    ProbeSpot.class,
                                                                    id,
                                                                    1,
                                                                    envelope)
                                                            : lifecycle.prepareReserved(
                                                                    "mesh",
                                                                    ProbeSpot.class,
                                                                    id,
                                                                    1,
                                                                    null))
                                                    .toCompletableFuture()
                                                    .join();
                                    try {
                                        var spot = (ProbeSpot) lifecycle.preparedSpot(prepared);
                                        if (target)
                                            lifecycle
                                                    .completeRelocationReady(prepared)
                                                    .toCompletableFuture()
                                                    .join();
                                        return spot;
                                    } finally {
                                        lifecycle
                                                .discardReserved(prepared)
                                                .toCompletableFuture()
                                                .join();
                                    }
                                },
                                pool));
            }
            var observations = futures.stream().map(CompletableFuture::join).toList();
            assertAll(
                    observations.stream()
                            .map(
                                    spot ->
                                            (org.junit.jupiter.api.function.Executable)
                                                    () -> {
                                                        assertTrue(
                                                                spot.application,
                                                                "onInitialize must have ApplicationExecution");
                                                        assertTrue(
                                                                spot.record,
                                                                "relocation onInitialize must own its Spot serial queue record");
                                                        assertNull(
                                                                spot.error,
                                                                "public CPU worker Yield must succeed: "
                                                                        + spot.error);
                                                        assertTrue(
                                                                spot.resumedRecord,
                                                                "Yield continuation must resume inside the record");
                                                    }));
        }
    }

    public static final class ProbeSpot implements ZLinkSpot<ZLinkActor> {
        final ZLinkSpotContext context;
        volatile boolean application, record, resumedRecord;
        volatile Throwable error;
        final CompletableFuture<Void> entered = new CompletableFuture<>();
        volatile CompletableFuture<Void> gate;

        public ProbeSpot(ZLinkSpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onInitialize() {
            if (gate != null) {
                entered.complete(null);
                return gate;
            }
            application = ZLinkSuspendInvocationContext.currentApplicationExecution() != null;
            record = ZLinkSerialExecutionQueue.captureCurrentActiveTurnSealHandle().isPresent();
            try {
                return context.runCpuWorker(cancellation -> 42)
                        .yield()
                        .thenCompose(
                                value -> {
                                    assertEquals(42, value);
                                    assertTrue(
                                            ZLinkSerialExecutionQueue
                                                    .captureCurrentActiveTurnSealHandle()
                                                    .isPresent());
                                    return context.runIoWorker(
                                                    cancellation ->
                                                            CompletableFuture.completedFuture(43))
                                            .yield();
                                })
                        .thenAccept(
                                value -> {
                                    assertEquals(43, value);
                                    resumedRecord =
                                            ZLinkSerialExecutionQueue
                                                    .captureCurrentActiveTurnSealHandle()
                                                    .isPresent();
                                })
                        .whenComplete((ignored, failure) -> error = failure);
            } catch (RuntimeException failure) {
                error = failure;
                return CompletableFuture.failedFuture(failure);
            }
        }
    }
}
