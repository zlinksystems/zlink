package systems.zlink.framework.execution;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.monitoring.ZLinkFlowOrigin;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerMethodInvoker;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionAvailability;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;
import systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

final class ZLinkSerialExecutionQueueTest {
    private static final long LIFECYCLE_GATE_WAIT_SECONDS = 3;

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void queuedTerminalReturnsPermitBeforePublicContinuation(boolean deadline) throws Exception {
        CountingExecutor executor = new CountingExecutor();
        var queue = new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        var running = new CompletableFuture<Void>();
        var first = queue.enqueue(() -> running, null).toCompletableFuture();
        executor.take().run();
        try (var jobs =
                        new ZLinkApplicationJobQueue(
                                ZLinkApplicationJobQueueProfile.BALANCED,
                                OptionalLong.of(2),
                                new ZLinkApplicationJobQueue.ProcessorCandidates(1, 1, 1, 1));
                var held =
                        jobs.acquire(ZLinkApplicationJobQueue.Origin.LOCAL)
                                .toCompletableFuture()
                                .join()) {
            held.queued();
            var permit =
                    jobs.acquire(ZLinkApplicationJobQueue.Origin.LOCAL)
                            .toCompletableFuture()
                            .join();
            CompletableFuture<Void> waiting;
            try (var scope = ZLinkApplicationJobContext.enter(permit)) {
                waiting =
                        queue.enqueue(() -> CompletableFuture.completedFuture(null), null)
                                .toCompletableFuture();
            }
            var observed = waiting.handle((value, error) -> jobs.snapshot().permitsInUse());
            assertTrue(
                    deadline
                            ? waiting.completeExceptionally(
                                    new java.util.concurrent.TimeoutException())
                            : waiting.cancel(false));
            assertEquals(1, observed.join());
        } finally {
            running.complete(null);
            executor.runUntil(first);
            queue.close();
        }
    }

    @Test
    void lifecycleAdmissionObservesCurrentClosingSeal() throws Exception {
        for (boolean sealed : new boolean[] {false, true}) {
            for (boolean shared : new boolean[] {false, true}) {
                for (boolean started : new boolean[] {false, true}) {
                    for (boolean commits : new boolean[] {false, true}) {
                        CountingExecutor executor = new CountingExecutor();
                        ZLinkSerialExecutionQueue queue =
                                new ZLinkSerialExecutionQueue(
                                        executor, ZLinkExecutionLanePolicy.spot());
                        if (shared) new ZLinkSerialExecutionQueue.SharedSpotGate(queue);
                        AtomicBoolean committed = new AtomicBoolean();
                        AtomicInteger calls = new AtomicInteger();
                        CompletableFuture<Void> release = new CompletableFuture<>();
                        var close =
                                queue.enqueueLifecycleTransition(
                                        () ->
                                                ZLinkSerialExecutionQueue.manageCurrentInTurn(
                                                                release)
                                                        .thenCompose(
                                                                ignored -> {
                                                                    committed.set(commits);
                                                                    if (sealed)
                                                                        queue
                                                                                .sealClosingAdmission();
                                                                    return commits
                                                                            ? queue
                                                                                    .commitLifecycleTransition()
                                                                            : CompletableFuture
                                                                                    .completedFuture(
                                                                                            null);
                                                                }),
                                        ignored -> CompletableFuture.completedFuture(null),
                                        committed::get,
                                        ignored -> false);
                        if (started) executor.take().run();
                        var admission =
                                queue.enqueueLifecycleAdmission(
                                                () -> {
                                                    calls.incrementAndGet();
                                                    return CompletableFuture.completedFuture(null);
                                                })
                                        .toCompletableFuture();
                        assertFalse(admission.isDone());
                        if (!started) executor.take().run();
                        release.complete(null);
                        var finished =
                                CompletableFuture.allOf(
                                        close.toCompletableFuture(),
                                        admission.handle((ignored, failure) -> null));
                        // Shared completion may finish off the test thread while runUntil polls.
                        finished.whenComplete((ignored, failure) -> executor.execute(() -> {}));
                        executor.runUntil(finished);
                        if (sealed) {
                            var failure =
                                    assertThrows(
                                            ExecutionException.class,
                                            () -> admission.get(3, TimeUnit.SECONDS));
                            assertEquals(
                                    systems.zlink.framework.errors.ZLinkFrameworkErrorKind
                                            .NOT_FOUND,
                                    assertInstanceOf(
                                                    systems.zlink.framework.errors
                                                            .ZLinkFrameworkException.class,
                                                    failure.getCause())
                                            .kind());
                            assertEquals(0, calls.get());
                        } else {
                            admission.get(3, TimeUnit.SECONDS);
                            assertEquals(1, calls.get());
                        }
                        queue.close();
                    }
                }
            }
        }
    }

    @Test
    void managedCompletionWithInlineExecutorLeavesTheForeignPhysicalFrame() throws Exception {
        var owner = new ZLinkSerialExecutionQueue(Runnable::run, ZLinkExecutionLanePolicy.spot());
        var foreign = new ZLinkSerialExecutionQueue();
        var foreignFrame = ThreadLocal.withInitial(() -> false);
        var remote = new CompletableFuture<Void>();
        var entered = new CompletableFuture<Void>();
        var callback = new CompletableFuture<Void>();
        var release = new CompletableFuture<Void>();
        var ownerTurn =
                owner.enqueue(
                                () -> {
                                    var managed =
                                            ZLinkSerialExecutionQueue.manageCurrentInTurn(remote)
                                                    .thenRun(
                                                            () -> {
                                                                assertFalse(
                                                                        foreignFrame.get(),
                                                                        "managed completion must"
                                                                                + " leave the foreign"
                                                                                + " physical frame");
                                                                assertTrue(owner.isCurrent());
                                                                assertFalse(foreign.isCurrent());
                                                            })
                                                    .whenComplete(
                                                            (value, error) -> {
                                                                if (error == null)
                                                                    callback.complete(null);
                                                                else
                                                                    callback.completeExceptionally(
                                                                            error);
                                                            });
                                    entered.complete(null);
                                    return managed.thenCompose(ignored -> release);
                                },
                                null)
                        .toCompletableFuture();
        try {
            entered.get(LIFECYCLE_GATE_WAIT_SECONDS, TimeUnit.SECONDS);
            foreign.enqueue(
                            () -> {
                                foreignFrame.set(true);
                                try {
                                    assertTrue(foreign.isCurrent());
                                    remote.complete(null);
                                } finally {
                                    foreignFrame.remove();
                                }
                                return CompletableFuture.completedFuture(null);
                            },
                            null)
                    .toCompletableFuture()
                    .get(LIFECYCLE_GATE_WAIT_SECONDS, TimeUnit.SECONDS);
            callback.get(LIFECYCLE_GATE_WAIT_SECONDS, TimeUnit.SECONDS);
            var following =
                    owner.enqueue(() -> CompletableFuture.completedFuture(null), null)
                            .toCompletableFuture();
            assertFalse(ownerTurn.isDone());
            assertFalse(following.isDone(), "callback retains its gate until its stage completes");
            release.complete(null);
            ownerTurn.get(LIFECYCLE_GATE_WAIT_SECONDS, TimeUnit.SECONDS);
            following.get(LIFECYCLE_GATE_WAIT_SECONDS, TimeUnit.SECONDS);
        } finally {
            remote.complete(null);
            release.complete(null);
            owner.close();
            foreign.close();
        }
    }

    @Test
    void cancellingManagedHandlerDispatchKeepsSharedHandlerStageAvailable() throws Exception {
        var executor = new CountingExecutor();
        var queue = new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        var sharedReply = new CompletableFuture<String>();
        var handler = new SharedFutureHandler(sharedReply);
        var invocation =
                ZLinkHandlerMethodInvoker.prepare(
                        SharedFutureHandler.class.getMethod("handle"), List.of());
        var firstManaged = new AtomicReference<CompletableFuture<Object>>();

        var firstDispatch =
                queue.enqueue(
                                () -> {
                                    var managed =
                                            ZLinkSerialExecutionQueue.manageCurrentInTurn(
                                                    invocation.invoke(handler));
                                    firstManaged.set(managed.toCompletableFuture());
                                    return managed.thenApply(ignored -> null);
                                },
                                null)
                        .toCompletableFuture();
        try {
            executor.take().run();
            assertTrue(firstManaged.get().cancel(false));
            assertFalse(sharedReply.isDone());
            assertTrue(firstDispatch.isCompletedExceptionally());

            var secondManaged = new AtomicReference<CompletableFuture<Object>>();
            var secondStarted = new CompletableFuture<Void>();
            var secondDispatch =
                    queue.enqueue(
                                    () -> {
                                        var managed =
                                                ZLinkSerialExecutionQueue.manageCurrentInTurn(
                                                        invocation.invoke(handler));
                                        secondManaged.set(managed.toCompletableFuture());
                                        secondStarted.complete(null);
                                        return managed.thenApply(ignored -> null);
                                    },
                                    null)
                            .toCompletableFuture();
            executor.runUntil(secondStarted);

            assertFalse(sharedReply.isDone());
            sharedReply.complete("reply");
            executor.runUntil(secondDispatch);
            secondDispatch.get(3, TimeUnit.SECONDS);
            assertEquals("reply", secondManaged.get().get(3, TimeUnit.SECONDS));
        } finally {
            sharedReply.complete("cleanup");
            queue.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void managedCompletionRetainsTheCurrentContinuationAfterAnotherYield(boolean shared)
            throws Exception {
        var executor = new CountingExecutor();
        var queue = new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        if (shared) new ZLinkSerialExecutionQueue.SharedSpotGate(queue);
        var prefix = new CompletableFuture<Void>();
        var pending = new CompletableFuture<Void>();
        var release = new CompletableFuture<Void>();
        var resumed = new CompletableFuture<Void>();
        var currentOwner = new AtomicBoolean();
        var calls = new ArrayList<String>();
        var turn =
                queue.enqueueLifecycleBarrier(
                                () ->
                                        ZLinkSerialExecutionQueue.yieldCurrent(prefix)
                                                .thenCompose(
                                                        ignored -> {
                                                            var managed =
                                                                    ZLinkSerialExecutionQueue
                                                                            .manageCurrentInTurn(
                                                                                    pending)
                                                                            .thenCompose(
                                                                                    value -> {
                                                                                        currentOwner
                                                                                                .set(
                                                                                                        queue
                                                                                                                .isCurrent());
                                                                                        calls.add(
                                                                                                "callback");
                                                                                        resumed
                                                                                                .complete(
                                                                                                        null);
                                                                                        return release;
                                                                                    });
                                                            return ZLinkSerialExecutionQueue
                                                                    .yieldCurrent(
                                                                            CompletableFuture
                                                                                    .completedFuture(
                                                                                            null))
                                                                    .thenCompose(
                                                                            value -> {
                                                                                pending.complete(
                                                                                        null);
                                                                                return managed;
                                                                            });
                                                        }))
                        .toCompletableFuture();
        try {
            executor.take().run();
            prefix.complete(null);
            executor.runUntil(resumed);
            assertTrue(currentOwner.get(), "managed completion must resume the live owner turn");
            var following =
                    queue.enqueue(
                                    () -> {
                                        calls.add("following");
                                        return CompletableFuture.completedFuture(null);
                                    },
                                    null)
                            .toCompletableFuture();
            Runnable ready;
            while ((ready = executor.pending.poll()) != null) ready.run();
            assertFalse(turn.isDone());
            assertFalse(following.isDone(), "ordinary asynchronous callback retains its gate");
            assertEquals(List.of("callback"), calls);
            release.complete(null);
            executor.runUntil(following);
            turn.get(LIFECYCLE_GATE_WAIT_SECONDS, TimeUnit.SECONDS);
            following.join();
            assertEquals(List.of("callback", "following"), calls);
        } finally {
            prefix.complete(null);
            pending.complete(null);
            release.complete(null);
            executor.runUntil(turn);
            queue.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void lifecycleTransitionCompletesAfterOrdinaryAwaitThenYield(boolean shared) throws Exception {
        var executor = new CountingExecutor();
        var queue = new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        if (shared) new ZLinkSerialExecutionQueue.SharedSpotGate(queue);
        var ordinary = new CompletableFuture<Void>();
        var infrastructure = new CompletableFuture<Void>();
        try {
            var transition =
                    queue.enqueueLifecycleTransition(
                                    () ->
                                            ZLinkSerialExecutionQueue.manageCurrentInTurn(ordinary)
                                                    .thenCompose(
                                                            ignored ->
                                                                    ZLinkSerialExecutionQueue
                                                                            .yieldCurrent(
                                                                                    infrastructure)),
                                    ignored -> CompletableFuture.completedFuture(null),
                                    () -> true,
                                    ignored -> false)
                            .toCompletableFuture();
            executor.take().run();
            assertFalse(transition.isDone());
            ordinary.complete(null);
            executor.take().run();
            assertFalse(transition.isDone());
            infrastructure.complete(null);
            executor.runUntil(transition);
            transition.get(LIFECYCLE_GATE_WAIT_SECONDS, TimeUnit.SECONDS);
            executor.runUntil(queue.awaitQuiescence().toCompletableFuture());
        } finally {
            ordinary.complete(null);
            infrastructure.complete(null);
            queue.close();
        }
    }

    @Test
    void activationPreparationKeepsInitializationYieldOnItsSharedGate() throws Exception {
        try (var executor = Executors.newSingleThreadExecutor()) {
            var queue = new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
            new ZLinkSerialExecutionQueue.SharedSpotGate(queue);
            var infrastructure = new CompletableFuture<Void>();
            var entered = new CompletableFuture<Void>();
            var resumed = new CompletableFuture<Void>();
            var cleanup = new AtomicReference<Runnable>();
            try {
                var prepared =
                        queue.prepareActivation(
                                () -> {
                                    var initialization =
                                            ZLinkSerialExecutionQueue.yieldCurrent(infrastructure)
                                                    .thenRun(
                                                            () -> {
                                                                Runnable releaseTurn =
                                                                        () ->
                                                                                ZLinkSerialExecutionQueue
                                                                                        .yieldCurrent(
                                                                                                CompletableFuture
                                                                                                        .completedFuture(
                                                                                                                null));
                                                                ZLinkSerialExecutionQueue
                                                                        .propagateCurrent(
                                                                                cleanup::set)
                                                                        .execute(releaseTurn);
                                                                resumed.complete(null);
                                                            });
                                    entered.complete(null);
                                    return initialization;
                                });
                entered.get(LIFECYCLE_GATE_WAIT_SECONDS, TimeUnit.SECONDS);
                infrastructure.complete(null);
                prepared.toCompletableFuture().get(LIFECYCLE_GATE_WAIT_SECONDS, TimeUnit.SECONDS);
                queue.underSharedSpotGateAsync(() -> null)
                        .toCompletableFuture()
                        .get(LIFECYCLE_GATE_WAIT_SECONDS, TimeUnit.SECONDS);
            } finally {
                infrastructure.complete(null);
                resumed.get(LIFECYCLE_GATE_WAIT_SECONDS, TimeUnit.SECONDS);
                cleanup.get().run();
                queue.finishActivationPreparation()
                        .toCompletableFuture()
                        .get(LIFECYCLE_GATE_WAIT_SECONDS, TimeUnit.SECONDS);
                queue.awaitQuiescence()
                        .toCompletableFuture()
                        .get(LIFECYCLE_GATE_WAIT_SECONDS, TimeUnit.SECONDS);
                queue.close();
            }
        }
    }

    @Test
    void lifecycleTransitionKeepsYieldCompletionOnItsSharedGate() throws Exception {
        try (var executor = Executors.newSingleThreadExecutor()) {
            var queue = new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
            new ZLinkSerialExecutionQueue.SharedSpotGate(queue);
            var infrastructure = new CompletableFuture<Void>();
            var entered = new CompletableFuture<Void>();
            var resumed = new CompletableFuture<Void>();
            var cleanup = new AtomicReference<Runnable>();
            try {
                var transition =
                        queue.enqueueLifecycleTransition(
                                () -> {
                                    var operation =
                                            ZLinkSerialExecutionQueue.yieldCurrent(infrastructure)
                                                    .thenRun(
                                                            () -> {
                                                                Runnable releaseTurn =
                                                                        () ->
                                                                                ZLinkSerialExecutionQueue
                                                                                        .yieldCurrent(
                                                                                                CompletableFuture
                                                                                                        .completedFuture(
                                                                                                                null));
                                                                ZLinkSerialExecutionQueue
                                                                        .propagateCurrent(
                                                                                cleanup::set)
                                                                        .execute(releaseTurn);
                                                                resumed.complete(null);
                                                            });
                                    entered.complete(null);
                                    return operation;
                                },
                                ignored -> CompletableFuture.completedFuture(null),
                                () -> false,
                                ignored -> false);
                entered.get(LIFECYCLE_GATE_WAIT_SECONDS, TimeUnit.SECONDS);
                infrastructure.complete(null);
                resumed.get(LIFECYCLE_GATE_WAIT_SECONDS, TimeUnit.SECONDS);
                transition.toCompletableFuture().get(LIFECYCLE_GATE_WAIT_SECONDS, TimeUnit.SECONDS);
            } finally {
                infrastructure.complete(null);
                resumed.get(LIFECYCLE_GATE_WAIT_SECONDS, TimeUnit.SECONDS);
                cleanup.get().run();
                queue.awaitQuiescence()
                        .toCompletableFuture()
                        .get(LIFECYCLE_GATE_WAIT_SECONDS, TimeUnit.SECONDS);
                queue.close();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void activationPreparationRetainsCallbackGateAndYieldsForPublication(boolean shared)
            throws Exception {
        try (var executor = Executors.newSingleThreadExecutor()) {
            var queue = new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
            if (shared) new ZLinkSerialExecutionQueue.SharedSpotGate(queue);
            var initialization = new CompletableFuture<Void>();
            var entered = new CompletableFuture<Void>();
            var observe = new AtomicReference<Runnable>();
            var cleanup = new AtomicReference<Runnable>();
            var finishing = new AtomicReference<CompletionStage<Void>>();
            var held = new AtomicBoolean();
            try {
                var prepared =
                        queue.prepareActivation(
                                () -> {
                                    ZLinkSerialExecutionQueue.propagateCurrent(observe::set)
                                            .execute(() -> held.set(queue.isCurrent()));
                                    ZLinkSerialExecutionQueue.propagateCurrent(cleanup::set)
                                            .execute(
                                                    () ->
                                                            finishing.set(
                                                                    queue
                                                                            .finishActivationPreparation()));
                                    entered.complete(null);
                                    return initialization;
                                });
                entered.get(LIFECYCLE_GATE_WAIT_SECONDS, TimeUnit.SECONDS);
                executor.submit(() -> {}).get(LIFECYCLE_GATE_WAIT_SECONDS, TimeUnit.SECONDS);
                observe.get().run();
                assertTrue(
                        held.get(), "initialization ordinary await must retain its callback turn");
                initialization.complete(null);
                prepared.toCompletableFuture().get(LIFECYCLE_GATE_WAIT_SECONDS, TimeUnit.SECONDS);
                executor.submit(() -> {}).get(LIFECYCLE_GATE_WAIT_SECONDS, TimeUnit.SECONDS);
                observe.get().run();
                assertFalse(
                        held.get(),
                        "publication infrastructure wait must release the callback turn");
            } finally {
                initialization.complete(null);
                if (cleanup.get() != null) {
                    cleanup.get().run();
                    finishing
                            .get()
                            .toCompletableFuture()
                            .get(LIFECYCLE_GATE_WAIT_SECONDS, TimeUnit.SECONDS);
                }
                queue.awaitQuiescence()
                        .toCompletableFuture()
                        .get(LIFECYCLE_GATE_WAIT_SECONDS, TimeUnit.SECONDS);
                queue.close();
            }
        }
    }

    @Test
    void failedActivationPreparationRejectsPendingApplicationAndRunsTheCloseBehindIt()
            throws Exception {
        var executor = new CountingExecutor();
        var queue = new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        var prepared = queue.prepareActivation(() -> CompletableFuture.completedFuture(null));
        executor.runUntil(prepared.toCompletableFuture());
        var invoked = new AtomicBoolean();
        var pending =
                queue.enqueue(
                        () -> {
                            invoked.set(true);
                            return CompletableFuture.completedFuture(null);
                        },
                        null);
        var closed = new AtomicBoolean();
        var close =
                queue.enqueueLifecycleTransition(
                        () -> {
                            closed.set(true);
                            return CompletableFuture.completedFuture(null);
                        },
                        ignored -> CompletableFuture.completedFuture(null),
                        () -> false,
                        ignored -> false);
        var original = new IllegalStateException("Ready publication failed");
        try {
            var failed = queue.discardActivationPreparation(original);
            executor.runUntil(
                    CompletableFuture.allOf(
                            failed.toCompletableFuture(),
                            pending.handle((ignored, failure) -> null).toCompletableFuture(),
                            close.handle((ignored, failure) -> null).toCompletableFuture()));
            assertSame(
                    original,
                    assertThrows(
                                    java.util.concurrent.CompletionException.class,
                                    () -> pending.toCompletableFuture().join())
                            .getCause());
            // The Close decides its own result: nothing was activated, so it has nothing to close.
            close.toCompletableFuture().join();
            assertTrue(closed.get());
            assertFalse(invoked.get());
            var admission = new CompletableFuture<Void>();
            var later =
                    queue.enqueueMessage(
                            new Object(),
                            ignored -> false,
                            () -> {
                                invoked.set(true);
                                return CompletableFuture.completedFuture(null);
                            },
                            () -> {},
                            admission);
            var rejected =
                    assertInstanceOf(
                            systems.zlink.framework.errors.ZLinkFrameworkException.class,
                            assertThrows(
                                            java.util.concurrent.CompletionException.class,
                                            () -> later.toCompletableFuture().join())
                                    .getCause());
            assertEquals(
                    systems.zlink.framework.errors.ZLinkFrameworkErrorKind.NOT_FOUND,
                    rejected.kind());
            assertSame(
                    rejected,
                    assertThrows(java.util.concurrent.CompletionException.class, admission::join)
                            .getCause());
            assertFalse(invoked.get());
        } finally {
            queue.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void activationFirstRecordRunsBeforePendingTimerAndCloseWaitsForItsTerminal(boolean shared)
            throws Exception {
        CountingExecutor executor = new CountingExecutor();
        var queue = new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        if (shared) new ZLinkSerialExecutionQueue.SharedSpotGate(queue);
        var prepared = queue.prepareActivation(() -> CompletableFuture.completedFuture(null));
        executor.runUntil(prepared.toCompletableFuture());
        List<String> events = new CopyOnWriteArrayList<>();
        var timer =
                queue.enqueue(
                        () -> {
                            events.add("timer");
                            return CompletableFuture.completedFuture(null);
                        },
                        null);
        Object firstRecord = new Object();
        var firstHandler = new CompletableFuture<Void>();
        try {
            var firstStarted = new CompletableFuture<Void>();
            var first =
                    queue.enqueueMessage(
                            firstRecord,
                            ignored -> false,
                            () -> {
                                events.add("first");
                                firstStarted.complete(null);
                                return ZLinkSerialExecutionQueue.yieldCurrent(firstHandler);
                            },
                            () -> {},
                            null);
            var close =
                    queue.enqueueLifecycleTransition(
                            () -> {
                                events.add("close");
                                return CompletableFuture.completedFuture(null);
                            },
                            ignored -> CompletableFuture.completedFuture(null),
                            () -> false,
                            ignored -> false);
            var admitted =
                    queue.openActivationPreparationAdmission(message -> message == firstRecord);
            executor.runUntil(admitted.toCompletableFuture());
            executor.runUntil(firstStarted);
            assertEquals(List.of("first"), events);
            assertFalse(timer.toCompletableFuture().isDone());
            assertFalse(close.toCompletableFuture().isDone());
            firstHandler.complete(null);
            executor.runUntil(first.toCompletableFuture());
            assertEquals(
                    List.of("first"),
                    events,
                    "the gate opens after the first terminal is acknowledged");
            assertFalse(close.toCompletableFuture().isDone());
            var completed = queue.finishActivationPreparation();
            executor.runUntil(
                    CompletableFuture.allOf(
                            completed.toCompletableFuture(),
                            close.toCompletableFuture(),
                            timer.toCompletableFuture()));
            assertEquals(List.of("first", "close", "timer"), events);
        } finally {
            firstHandler.complete(null);
            executor.runUntil(queue.finishActivationPreparation().toCompletableFuture());
            executor.runUntil(queue.awaitQuiescence().toCompletableFuture());
            queue.close();
        }
    }

    @Test
    void admittedFirstMessageRunsBeforeRelocationBoundaryDuringActivationPreparation()
            throws Exception {
        CountingExecutor executor = new CountingExecutor();
        var queue = new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        var prepared = queue.prepareActivation(() -> CompletableFuture.completedFuture(null));
        executor.runUntil(prepared.toCompletableFuture());
        List<String> events = new CopyOnWriteArrayList<>();
        Object firstRecord = new Object();
        var first =
                queue.enqueueMessage(
                        firstRecord,
                        ignored -> false,
                        () -> {
                            events.add("first");
                            return CompletableFuture.completedFuture(null);
                        },
                        () -> {},
                        null);
        // Open admission for the first message, then enqueue a relocation boundary before the
        // drain step runs that admitted message.
        var admitted = queue.openActivationPreparationAdmission(message -> message == firstRecord);
        assertTrue(admitted.toCompletableFuture().isDone());
        var boundary = queue.reserveRelocationTurnBoundary().orElseThrow();
        var reached = boundary.reached().toCompletableFuture();
        first.whenComplete((ignored, failure) -> queue.finishActivationPreparation());
        try {
            assertFalse(reached.isDone());
            executor.runUntil(reached);
            assertTrue(first.toCompletableFuture().isDone());
            assertTrue(reached.isDone());
            assertEquals(List.of("first"), events);
        } finally {
            boundary.release();
            executor.runUntil(queue.finishActivationPreparation().toCompletableFuture());
            executor.runUntil(queue.awaitQuiescence().toCompletableFuture());
            queue.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void discardedLifecycleMessagesReachQuiescence(boolean shared) throws Exception {
        var queue = new ZLinkSerialExecutionQueue(Runnable::run, ZLinkExecutionLanePolicy.spot());
        if (shared) new ZLinkSerialExecutionQueue.SharedSpotGate(queue);
        var lifecycle = new CompletableFuture<Void>();
        var entered = new CompletableFuture<Void>();
        var calls = new AtomicInteger();
        var releases = new AtomicInteger();
        try {
            var transition =
                    queue.enqueueLifecycleTransition(
                            () -> {
                                entered.complete(null);
                                return ZLinkSerialExecutionQueue.yieldCurrent(lifecycle);
                            },
                            ignored -> CompletableFuture.completedFuture(null),
                            () -> false,
                            ignored -> false);
            entered.get(3, TimeUnit.SECONDS);
            assertTrue(
                    queue.tryEnqueue(
                            () -> {
                                calls.incrementAndGet();
                                return CompletableFuture.completedFuture(null);
                            },
                            releases::incrementAndGet));
            var drained = queue.awaitQuiescence().toCompletableFuture();
            assertFalse(drained.isDone());
            queue.commitLifecycleTransition().toCompletableFuture().get(3, TimeUnit.SECONDS);
            assertEquals(1, releases.get());
            lifecycle.complete(null);
            transition.toCompletableFuture().get(3, TimeUnit.SECONDS);
            drained.get(3, TimeUnit.SECONDS);
            assertEquals(0, calls.get());
            assertEquals(1, releases.get());
        } finally {
            lifecycle.complete(null);
            queue.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void managedCompletionKeepsApplicationJobContextAtItsExecutionBoundary(boolean returnsGate)
            throws Exception {
        CountingExecutor executor = new CountingExecutor();
        var queue =
                new ZLinkSerialExecutionQueue(
                        executor,
                        returnsGate
                                ? ZLinkExecutionLanePolicy.spotReturningGate()
                                : ZLinkExecutionLanePolicy.session());
        var remote = new CompletableFuture<Void>();
        var observed = new CompletableFuture<Boolean>();
        try (var jobs = applicationJobs()) {
            var permit = jobs.acquireBlocking(ZLinkApplicationJobQueue.Origin.REMOTE);
            CompletionStage<Void> dispatch;
            try (var ignored = ZLinkApplicationJobContext.enter(permit)) {
                dispatch =
                        queue.enqueue(
                                () -> {
                                    ZLinkApplicationJobContext.beforeFirstApplicationInstruction();
                                    return ZLinkSerialExecutionQueue.manageCurrentInTurn(remote)
                                            .thenRun(
                                                    () ->
                                                            observed.complete(
                                                                    ZLinkApplicationJobContext
                                                                            .current()
                                                                            .isPresent()));
                                },
                                null);
            }
            executor.take().run();
            remote.complete(null);
            executor.runUntil(dispatch.toCompletableFuture());
            assertFalse(observed.get(3, TimeUnit.SECONDS));
            assertTrue(ZLinkApplicationJobContext.current().isEmpty());
            assertEquals(0, jobs.snapshot().permitsInUse());
        }
    }

    @Test
    void capturedCallbackDoesNotRestoreTheOriginatingApplicationJob() throws Exception {
        CountingExecutor executor = new CountingExecutor();
        var queue = new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        var captured = new CompletableFuture<Executor>();
        try (var jobs = applicationJobs()) {
            var permit = jobs.acquireBlocking(ZLinkApplicationJobQueue.Origin.REMOTE);
            try (var ignored = ZLinkApplicationJobContext.enter(permit)) {
                queue.enqueue(
                        () -> {
                            ZLinkApplicationJobContext.beforeFirstApplicationInstruction();
                            captured.complete(
                                    ZLinkSerialExecutionQueue.captureCurrentCallbackExecutor());
                            return CompletableFuture.completedFuture(null);
                        },
                        null);
            }
            executor.take().run();
            var observed = new CompletableFuture<Boolean>();
            captured.get(3, TimeUnit.SECONDS)
                    .execute(
                            () ->
                                    observed.complete(
                                            ZLinkApplicationJobContext.current().isPresent()));
            executor.runUntil(observed);
            assertFalse(observed.get(3, TimeUnit.SECONDS));
            assertTrue(ZLinkApplicationJobContext.current().isEmpty());
            assertEquals(0, jobs.snapshot().permitsInUse());
        }
    }

    @Test
    void propagatedExecutorRetainsQueuedApplicationJobOwnership() throws Exception {
        CountingExecutor executor = new CountingExecutor();
        CountingExecutor handler = new CountingExecutor();
        var queue = new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.session());
        var observed = new CompletableFuture<ZLinkApplicationJobQueue.Permit>();
        var completed = new CompletableFuture<Void>();
        try (var jobs = applicationJobs()) {
            var permit = jobs.acquireBlocking(ZLinkApplicationJobQueue.Origin.REMOTE);
            CompletionStage<Void> dispatch;
            try (var ignored = ZLinkApplicationJobContext.enter(permit)) {
                dispatch =
                        queue.enqueue(
                                () -> {
                                    ZLinkSerialExecutionQueue.propagateCurrent(handler)
                                            .execute(
                                                    () -> {
                                                        observed.complete(
                                                                ZLinkApplicationJobContext.current()
                                                                        .orElse(null));
                                                        ZLinkApplicationJobContext
                                                                .beforeFirstApplicationInstruction();
                                                        completed.complete(null);
                                                    });
                                    return completed;
                                },
                                null);
            }
            executor.take().run();
            assertEquals(1, jobs.snapshot().permitsInUse());
            handler.take().run();
            dispatch.toCompletableFuture().get(3, TimeUnit.SECONDS);
            assertSame(permit, observed.get(3, TimeUnit.SECONDS));
            assertTrue(ZLinkApplicationJobContext.current().isEmpty());
            assertEquals(0, jobs.snapshot().permitsInUse());
        }
    }

    private static ZLinkApplicationJobQueue applicationJobs() {
        return new ZLinkApplicationJobQueue(
                ZLinkApplicationJobQueueProfile.BALANCED,
                OptionalLong.of(1),
                new ZLinkApplicationJobQueue.ProcessorCandidates(1, 1, 1, 1));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void committedMessageSubmitsDirectlyToItsWorker(boolean shared) throws Exception {
        var submittingThread = new AtomicReference<Thread>();
        var submitted = new CompletableFuture<Void>();
        var release = new CompletableFuture<Void>();
        try (var executor =
                Executors.newThreadPerTaskExecutor(
                        command -> {
                            submittingThread.set(Thread.currentThread());
                            submitted.complete(null);
                            return Thread.ofVirtual().unstarted(command);
                        })) {
            var queue = new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
            if (shared) new ZLinkSerialExecutionQueue.SharedSpotGate(queue);
            var caller = Thread.currentThread();
            var completed = queue.enqueue(() -> release, null);
            try {
                submitted.get(3, TimeUnit.SECONDS);
                assertSame(caller, submittingThread.get());
                assertFalse(completed.toCompletableFuture().isDone());
            } finally {
                release.complete(null);
            }
            completed.toCompletableFuture().get(3, TimeUnit.SECONDS);
            queue.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void completedCloseRefusesLateMessageBeforeAdmission(boolean instanceIntent) throws Exception {
        CountingExecutor executor = new CountingExecutor();
        var queue = new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        AtomicBoolean committed = new AtomicBoolean();
        var close =
                queue.enqueueLifecycleTransition(
                        () -> {
                            committed.set(true);
                            queue.sealClosingAdmission();
                            return CompletableFuture.completedFuture(null);
                        },
                        ignored -> fail("released incarnation has no successor"),
                        committed::get,
                        ignored -> true);
        executor.runUntil(close.toCompletableFuture());
        close.toCompletableFuture().get(3, TimeUnit.SECONDS);
        var admission = new CompletableFuture<Void>();
        var message =
                queue.enqueueMessage(
                        new Object(),
                        ignored -> instanceIntent,
                        () -> fail("closed incarnation must not invoke a handler"),
                        () -> {},
                        admission);
        var refused =
                assertThrows(ExecutionException.class, () -> admission.get(3, TimeUnit.SECONDS));
        var failure =
                assertInstanceOf(
                        systems.zlink.framework.errors.ZLinkFrameworkException.class,
                        refused.getCause());
        assertEquals(
                instanceIntent
                        ? systems.zlink.framework.errors.ZLinkFrameworkErrorKind.UNAVAILABLE
                        : systems.zlink.framework.errors.ZLinkFrameworkErrorKind.NOT_FOUND,
                failure.kind());
        assertSame(
                failure,
                assertThrows(
                                ExecutionException.class,
                                () -> message.toCompletableFuture().get(3, TimeUnit.SECONDS))
                        .getCause());
        queue.close();
    }

    @Test
    void incarnationTransitionRetainsOriginalMessagesAndNeverRunsOldClosures() throws Exception {
        CountingExecutor executor = new CountingExecutor();
        ZLinkSerialExecutionQueue queue =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        List<Object> dispatched = new CopyOnWriteArrayList<>();
        AtomicInteger oldCalls = new AtomicInteger();
        AtomicBoolean committed = new AtomicBoolean();
        CompletableFuture<Void> release = new CompletableFuture<>();
        Object original = new Object();
        var first =
                queue.enqueueMessage(
                        original,
                        ignored -> true,
                        () -> {
                            oldCalls.incrementAndGet();
                            return CompletableFuture.completedFuture(null);
                        },
                        () -> {},
                        null);
        var close =
                queue.enqueueLifecycleTransition(
                        () -> {
                            committed.set(true);
                            queue.commitLifecycleTransition().toCompletableFuture().join();
                            return ZLinkSerialExecutionQueue.yieldCurrent(release);
                        },
                        message -> {
                            dispatched.add(message);
                            return CompletableFuture.completedFuture(null);
                        },
                        committed::get,
                        ignored -> true);
        executor.take().run();
        assertFalse(first.toCompletableFuture().isDone());
        assertFalse(close.toCompletableFuture().isDone());
        Object later = new Object();
        var second =
                queue.enqueueMessage(
                        later,
                        ignored -> true,
                        () -> {
                            oldCalls.incrementAndGet();
                            return CompletableFuture.completedFuture(null);
                        },
                        () -> {},
                        null);
        release.complete(null);
        executor.runUntil(
                CompletableFuture.allOf(
                        first.toCompletableFuture(),
                        second.toCompletableFuture(),
                        close.toCompletableFuture()));
        first.toCompletableFuture().get(3, TimeUnit.SECONDS);
        second.toCompletableFuture().get(3, TimeUnit.SECONDS);
        close.toCompletableFuture().get(3, TimeUnit.SECONDS);
        assertEquals(List.of(original, later), dispatched);
        assertEquals(0, oldCalls.get());
        queue.close();
    }

    @Test
    void incarnationTransitionResumesItsOwnerAfterLifecycleBurstLimit() throws Exception {
        CountingExecutor executor = new CountingExecutor();
        ZLinkSerialExecutionQueue queue =
                new ZLinkSerialExecutionQueue(
                        executor, ZLinkExecutionLanePolicy.spot(), 1, Duration.ofNanos(1));
        CompletableFuture<Void> firstRelease = new CompletableFuture<>();
        CompletableFuture<Void> secondRelease = new CompletableFuture<>();
        AtomicBoolean committed = new AtomicBoolean();
        AtomicInteger dispatched = new AtomicInteger();
        var message =
                queue.enqueueMessage(
                        new Object(),
                        ignored -> true,
                        () -> fail("the old incarnation must not dispatch"),
                        () -> {},
                        null);
        var close =
                queue.enqueueLifecycleTransition(
                        () -> {
                            committed.set(true);
                            queue.commitLifecycleTransition().toCompletableFuture().join();
                            return ZLinkSerialExecutionQueue.yieldCurrent(firstRelease)
                                    .thenCompose(
                                            ignored ->
                                                    ZLinkSerialExecutionQueue.yieldCurrent(
                                                            secondRelease));
                        },
                        original -> {
                            dispatched.incrementAndGet();
                            return CompletableFuture.completedFuture(null);
                        },
                        committed::get,
                        ignored -> true);
        executor.take().run();
        firstRelease.complete(null);
        executor.take().run();
        secondRelease.complete(null);
        executor.runUntil(
                CompletableFuture.allOf(
                        message.toCompletableFuture(), close.toCompletableFuture()));
        assertEquals(1, dispatched.get());
        queue.close();
    }

    @Test
    void uncommittedIncarnationTransitionKeepsOriginalApplicationWork() throws Exception {
        CountingExecutor executor = new CountingExecutor();
        ZLinkSerialExecutionQueue queue =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        AtomicInteger calls = new AtomicInteger();
        var accepted =
                queue.enqueueRelocatable(
                        new byte[] {1},
                        () -> {
                            calls.incrementAndGet();
                            return CompletableFuture.completedFuture(null);
                        },
                        () -> fail("uncommitted Close must retain the original payload"),
                        null);
        var close =
                queue.enqueueLifecycleTransition(
                        () -> CompletableFuture.completedFuture(null),
                        ignored -> {
                            throw new AssertionError("uncommitted Close must not replay");
                        },
                        () -> false,
                        ignored -> true);
        executor.take().run();
        executor.runUntil(
                CompletableFuture.allOf(
                        accepted.toCompletableFuture(), close.toCompletableFuture()));
        accepted.toCompletableFuture().get(3, TimeUnit.SECONDS);
        assertEquals(1, calls.get());
        queue.close();
    }

    @Test
    void abruptErrorCompletesTheOperationAndReleasesItsExecutionGate() throws Exception {
        CountingExecutor executor = new CountingExecutor();
        ZLinkSerialExecutionQueue queue =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.generic());
        AssertionError failure = new AssertionError("abrupt handler failure");
        CompletableFuture<Void> failed =
                queue.enqueue(
                                () -> {
                                    throw failure;
                                },
                                null)
                        .toCompletableFuture();
        try {
            executor.take().run();
        } catch (AssertionError abrupt) {
            assertSame(failure, abrupt);
        }
        assertTrue(failed.isCompletedExceptionally());
        assertSame(failure, assertThrows(ExecutionException.class, failed::get).getCause());
        CompletableFuture<Void> cleanup =
                queue.enqueue(() -> CompletableFuture.completedFuture(null), null)
                        .toCompletableFuture();
        executor.take().run();
        cleanup.get(3, TimeUnit.SECONDS);
        queue.close();
    }

    @Test
    void closeDetectsActiveAndSuspendedRelocationBoundaryUntilFinished() throws Exception {
        CountingExecutor executor = new CountingExecutor();
        ZLinkSerialExecutionQueue queue =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.generic());
        ZLinkSerialExecutionQueue.RelocationBoundary boundary =
                queue.reserveRelocationTurnBoundary().orElseThrow();
        Runnable drain = executor.take();
        try {
            assertThrows(AssertionError.class, queue::close);
            drain.run();
            boundary.reached().toCompletableFuture().get(3, TimeUnit.SECONDS);
            assertThrows(AssertionError.class, queue::close);
        } finally {
            boundary.release();
        }
        boundary.finished().toCompletableFuture().get(3, TimeUnit.SECONDS);
        queue.close();
    }

    @Test
    void withdrawingBoundaryWhileHandlerYieldedWakesQueuedApplicationTurn() throws Exception {
        CountingExecutor executor = new CountingExecutor();
        ZLinkSerialExecutionQueue queue =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.actorDelivery());
        var yielded = new CompletableFuture<Void>();
        var resume = new CompletableFuture<Void>();
        var secondRan = new CompletableFuture<Void>();
        var first =
                queue.enqueue(
                                () -> {
                                    yielded.complete(null);
                                    return ZLinkSerialExecutionQueue.yieldCurrent(resume);
                                },
                                null)
                        .toCompletableFuture();
        try {
            executor.runUntil(yielded);
            while (!executor.pending.isEmpty()) {
                executor.pending.take().run();
            }
            ZLinkSerialExecutionQueue.RelocationBoundary boundary =
                    queue.reserveRelocationTurnBoundary().orElseThrow();
            var second =
                    queue.enqueue(
                                    () -> {
                                        secondRan.complete(null);
                                        return CompletableFuture.completedFuture(null);
                                    },
                                    null)
                            .toCompletableFuture();
            while (!executor.pending.isEmpty()) {
                executor.pending.take().run();
            }
            assertFalse(secondRan.isDone());
            assertTrue(
                    boundary.withdrawBeforeTurn().toCompletableFuture().get(3, TimeUnit.SECONDS));
            executor.runUntil(second);
            assertTrue(secondRan.isDone());
            resume.complete(null);
            executor.runUntil(first);
        } finally {
            resume.complete(null);
        }
        queue.close();
    }

    @Test
    void boundaryThatHoldsTheSharedSpotGateSealsFromAnotherThread() throws Exception {
        CountingExecutor executor = new CountingExecutor();
        ZLinkSerialExecutionQueue spot =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        ZLinkSerialExecutionQueue actor =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.actorDelivery());
        actor.bindSharedSpotGate(new ZLinkSerialExecutionQueue.SharedSpotGate(spot));
        ZLinkSerialExecutionQueue.RelocationBoundary boundary =
                actor.reserveRelocationTurnBoundary().orElseThrow();
        executor.take().run();
        assertTrue(boundary.reached().toCompletableFuture().isDone());

        // The gate turn has returned, so this thread is not the gate's.
        var sealing =
                ZLinkSpotCloseCallAccess.trySealRelocation(actor, boundary).toCompletableFuture();
        assertTrue(sealing.isDone(), "the seal waits for the gate that its own boundary holds");
        var seal = sealing.join().orElseThrow();

        boundary.release();
        executor.runUntil(boundary.finished().toCompletableFuture());
        var aborted = ZLinkSpotCloseCallAccess.abortRelocation(actor, seal).toCompletableFuture();
        executor.runUntil(aborted);
        assertTrue(aborted.join());
        AtomicInteger handled = new AtomicInteger();
        var after =
                spot.enqueue(
                                () -> {
                                    handled.incrementAndGet();
                                    return CompletableFuture.completedFuture(null);
                                },
                                null)
                        .toCompletableFuture();
        executor.runUntil(after);
        assertEquals(1, handled.get());
    }

    @Test
    void boundaryOfASetSealsInATurnOfTheSharedSpotGate() throws Exception {
        CountingExecutor executor = new CountingExecutor();
        ZLinkSerialExecutionQueue spot =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        ZLinkSerialExecutionQueue actor =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.actorDelivery());
        var gate = new ZLinkSerialExecutionQueue.SharedSpotGate(spot);
        actor.bindSharedSpotGate(gate);
        var reservation = gate.reserveBoundary(List.of(actor)).toCompletableFuture();
        executor.runUntil(reservation);
        ZLinkSerialExecutionQueue.RelocationBoundary boundary = reservation.join().get(actor);
        executor.runUntil(boundary.reached().toCompletableFuture());

        // The gate keeps running its turns, so the seal is one of them.
        var sealing =
                ZLinkSpotCloseCallAccess.trySealRelocation(actor, boundary).toCompletableFuture();
        assertFalse(sealing.isDone());
        executor.runUntil(sealing);
        assertTrue(sealing.join().isPresent());

        boundary.release();
        executor.runUntil(boundary.finished().toCompletableFuture());
    }

    @Test
    void closeDetectsPendingRelocationBoundary() throws Exception {
        CountingExecutor executor = new CountingExecutor();
        ZLinkSerialExecutionQueue queue =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.generic());
        queue.enqueue(() -> CompletableFuture.completedFuture(null), null);
        Runnable drain = executor.take();
        ZLinkSerialExecutionQueue.RelocationBoundary boundary =
                queue.reserveRelocationTurnBoundary().orElseThrow();
        try {
            assertThrows(AssertionError.class, queue::close);
        } finally {
            drain.run();
            executor.runUntil(boundary.reached().toCompletableFuture());
            boundary.reached().toCompletableFuture().get(3, TimeUnit.SECONDS);
            boundary.release();
        }
        boundary.finished().toCompletableFuture().get(3, TimeUnit.SECONDS);
        queue.close();
    }

    @Test
    void closingSealRetainsEarlierTurnAndRejectsNewAdmission() throws Exception {
        ZLinkSerialExecutionQueue queue = new ZLinkSerialExecutionQueue();
        CompletableFuture<Void> release = new CompletableFuture<>();
        AtomicInteger handled = new AtomicInteger();
        CompletionStage<Void> accepted =
                queue.enqueueRelocatableLazyRecord(
                        () -> new byte[] {1},
                        1,
                        () -> {
                            handled.incrementAndGet();
                            return release;
                        },
                        () -> {},
                        null);

        queue.sealClosingAdmission();
        CompletionStage<Void> rejected =
                queue.enqueueRelocatableLazyRecord(
                        () -> new byte[] {2},
                        1,
                        () -> {
                            handled.incrementAndGet();
                            return CompletableFuture.completedFuture(null);
                        },
                        () -> {},
                        null);
        ExecutionException failure =
                assertThrows(
                        ExecutionException.class,
                        () -> rejected.toCompletableFuture().get(3, TimeUnit.SECONDS));
        assertInstanceOf(
                systems.zlink.framework.errors.ZLinkFrameworkException.class, failure.getCause());
        assertEquals(
                systems.zlink.framework.errors.ZLinkFrameworkErrorKind.REJECTED,
                ((systems.zlink.framework.errors.ZLinkFrameworkException) failure.getCause())
                        .kind());
        release.complete(null);
        accepted.toCompletableFuture().get(3, TimeUnit.SECONDS);
        assertEquals(1, handled.get());
    }

    @Test
    void relocationSealHoldsIngressInsteadOfClosingRejection() throws Exception {
        ZLinkSerialExecutionQueue queue = new ZLinkSerialExecutionQueue();
        var seal = queue.trySealRelocation().toCompletableFuture().join().orElseThrow();
        CompletionStage<Void> held =
                queue.enqueueRelocatableLazyRecord(
                        () -> new byte[] {7},
                        1,
                        () -> CompletableFuture.completedFuture(null),
                        () -> {},
                        null);
        assertFalse(held.toCompletableFuture().isDone());
        assertEquals(
                1,
                queue.freezeRelocationIngress(seal)
                        .toCompletableFuture()
                        .join()
                        .orElseThrow()
                        .size());
        assertTrue(queue.abortRelocation(seal).toCompletableFuture().join());
        held.toCompletableFuture().get(3, TimeUnit.SECONDS);
    }

    @Test
    void physicalSpotTurnDoesNotBorrowActorOwnershipFromForeignLogicalCarrier() throws Exception {
        try (var executor = Executors.newSingleThreadExecutor()) {
            var spot = new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
            var actor =
                    new ZLinkSerialExecutionQueue(
                            executor, ZLinkExecutionLanePolicy.actorDelivery());
            var foreignQueue =
                    new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.generic());
            var shared = new ZLinkSerialExecutionQueue.SharedSpotGate(spot);
            actor.bindSharedSpotGate(shared);
            var foreign = new AtomicReference<Object>();
            try {
                foreignQueue
                        .enqueue(
                                () -> {
                                    foreign.set(
                                            ZLinkSuspendInvocationContext
                                                    .currentSerialExecutionTurn());
                                    return CompletableFuture.completedFuture(null);
                                },
                                null)
                        .toCompletableFuture()
                        .get(3, TimeUnit.SECONDS);
                actor.enqueue(
                                () -> {
                                    assertTrue(spot.isCurrent());
                                    assertTrue(actor.isCurrent());
                                    try (var scope =
                                            ZLinkSuspendInvocationContext.enterSerialExecutionTurn(
                                                    foreign.get())) {
                                        assertTrue(
                                                spot.isCurrent(),
                                                "the physical Spot gate remains current");
                                        assertFalse(
                                                actor.isCurrent(),
                                                "a mismatched logical carrier must not expose the"
                                                        + " Actor entry");
                                    }
                                    assertTrue(
                                            actor.isCurrent(),
                                            "restoring the logical carrier restores Actor"
                                                    + " ownership");
                                    return CompletableFuture.completedFuture(null);
                                },
                                null)
                        .toCompletableFuture()
                        .get(3, TimeUnit.SECONDS);
            } finally {
                actor.close();
                spot.close();
                foreignQueue.close();
            }
        }
    }

    @Test
    void completedTurnCarrierDoesNotOwnLaterYield() throws Exception {
        ZLinkSerialExecutionQueue queue = new ZLinkSerialExecutionQueue();
        AtomicReference<Object> carrier = new AtomicReference<>();
        queue.enqueue(
                        () -> {
                            carrier.set(ZLinkSuspendInvocationContext.currentSerialExecutionTurn());
                            return CompletableFuture.completedFuture(null);
                        },
                        null)
                .toCompletableFuture()
                .get(3, TimeUnit.SECONDS);

        try (var ignored = ZLinkSuspendInvocationContext.enterSerialExecutionTurn(carrier.get())) {
            CompletableFuture<Void> remote = new CompletableFuture<>();
            assertSame(remote, ZLinkSerialExecutionQueue.yieldCurrent(remote));
        }
    }

    @Test
    void firstDrainDoesNotRunOnTheSubmitterStack() throws Exception {
        ZLinkSerialExecutionQueue queue =
                new ZLinkSerialExecutionQueue(Runnable::run, ZLinkExecutionLanePolicy.generic());
        AtomicBoolean ranOnSubmitterStack = new AtomicBoolean();
        CompletableFuture<Void> started = new CompletableFuture<>();
        Thread submitter = Thread.currentThread();

        queue.enqueue(
                () -> {
                    ranOnSubmitterStack.set(Thread.currentThread() == submitter);
                    started.complete(null);
                    return CompletableFuture.completedFuture(null);
                },
                null);

        started.get(3, TimeUnit.SECONDS);
        assertFalse(ranOnSubmitterStack.get());
    }

    @Test
    void synchronousBacklogUsesOneConfiguredExecutorTask() throws Exception {
        AtomicInteger submissions = new AtomicInteger();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Executor executor =
                command -> {
                    if (submissions.incrementAndGet() == 1) {
                        entered.countDown();
                        try {
                            assertTrue(release.await(3, TimeUnit.SECONDS));
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                            throw new IllegalStateException(interrupted);
                        }
                    }
                    command.run();
                };
        ZLinkSerialExecutionQueue queue = batchQueue(executor, Duration.ofSeconds(10));
        List<Integer> order = new ArrayList<>();
        List<CompletableFuture<Void>> results = new ArrayList<>();
        try {
            for (int index = 0; index < 64; index++) {
                int sequence = index;
                results.add(
                        queue.enqueue(
                                        () -> {
                                            order.add(sequence);
                                            return CompletableFuture.completedFuture(null);
                                        },
                                        null)
                                .toCompletableFuture());
                if (index == 0) {
                    assertTrue(entered.await(3, TimeUnit.SECONDS));
                }
            }
        } finally {
            release.countDown();
        }
        queue.awaitQuiescence().toCompletableFuture().get(3, TimeUnit.SECONDS);

        assertTrue(results.stream().allMatch(CompletableFuture::isDone));
        assertEquals(java.util.stream.IntStream.range(0, 64).boxed().toList(), order);
        assertEquals(1, submissions.get());
    }

    @Test
    void incompleteStageEndsTheBatchUntilItsGateCompletes() throws Exception {
        CountingExecutor executor = new CountingExecutor();
        ZLinkSerialExecutionQueue queue = batchQueue(executor, Duration.ofSeconds(10));
        CompletableFuture<Void> gate = new CompletableFuture<>();
        AtomicBoolean nextStarted = new AtomicBoolean();
        CompletableFuture<Void> first = queue.enqueue(() -> gate, null).toCompletableFuture();
        CompletableFuture<Void> next =
                queue.enqueue(
                                () -> {
                                    nextStarted.set(true);
                                    return CompletableFuture.completedFuture(null);
                                },
                                null)
                        .toCompletableFuture();

        executor.take().run();
        assertFalse(first.isDone());
        assertFalse(next.isDone());
        assertFalse(nextStarted.get(), "the next work must wait for the gate");
        assertEquals(1, executor.submissions.get());
        gate.complete(null);
        executor.take().run();

        assertTrue(first.isDone());
        assertTrue(next.isDone());
        assertEquals(2, executor.submissions.get());
    }

    @Test
    void expiredBatchLetsAnotherOwnerUseTheConfiguredExecutor() throws Exception {
        CountingExecutor executor = new CountingExecutor();
        ZLinkSerialExecutionQueue first = batchQueue(executor, Duration.ofNanos(1));
        ZLinkSerialExecutionQueue second = batchQueue(executor, Duration.ofSeconds(10));
        List<String> order = new ArrayList<>();
        first.enqueue(
                () -> {
                    order.add("first-1");
                    return CompletableFuture.completedFuture(null);
                },
                null);
        Runnable firstBatch = executor.take();
        first.enqueue(
                () -> {
                    order.add("first-2");
                    return CompletableFuture.completedFuture(null);
                },
                null);
        second.enqueue(
                () -> {
                    order.add("second");
                    return CompletableFuture.completedFuture(null);
                },
                null);
        Runnable secondOwner = executor.take();

        firstBatch.run();
        assertEquals(List.of("first-1"), order);
        secondOwner.run();
        executor.take().run();

        assertEquals(List.of("first-1", "second", "first-2"), order);
        assertEquals(3, executor.submissions.get());
    }

    @Test
    void oneOwnersSynchronousBatchDoesNotBlockAnotherOwner() throws Exception {
        CountingExecutor executor = new CountingExecutor();
        ZLinkSerialExecutionQueue first = batchQueue(executor, Duration.ofSeconds(10));
        ZLinkSerialExecutionQueue second = batchQueue(executor, Duration.ofSeconds(10));
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CompletableFuture<Void> blocked =
                first.enqueue(
                                () -> {
                                    entered.countDown();
                                    try {
                                        assertTrue(release.await(3, TimeUnit.SECONDS));
                                    } catch (InterruptedException interrupted) {
                                        Thread.currentThread().interrupt();
                                        throw new IllegalStateException(interrupted);
                                    }
                                    return CompletableFuture.completedFuture(null);
                                },
                                null)
                        .toCompletableFuture();
        Thread worker = Thread.ofVirtual().start(executor.take());
        try {
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            CompletableFuture<Void> independent =
                    second.enqueue(() -> CompletableFuture.completedFuture(null), null)
                            .toCompletableFuture();
            executor.take().run();
            assertTrue(independent.isDone());
            assertFalse(blocked.isDone());
        } finally {
            release.countDown();
            worker.join(3_000);
        }
        blocked.get(3, TimeUnit.SECONDS);
    }

    @Test
    void rejectedBatchReleasesTheClaimAndItsIngressPermit() throws Exception {
        RejectedExecutionException rejection = new RejectedExecutionException("rejected batch");
        AtomicBoolean reject = new AtomicBoolean(true);
        CountingExecutor accepted = new CountingExecutor();
        ZLinkSerialExecutionQueue queue =
                batchQueue(
                        command -> {
                            if (reject.get()) {
                                throw rejection;
                            }
                            accepted.execute(command);
                        },
                        Duration.ofSeconds(10));
        try (ZLinkApplicationJobQueue jobs =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, 1, 1, 1))) {
            CompletableFuture<Void> result;
            var permit = jobs.acquireBlocking(ZLinkApplicationJobQueue.Origin.REMOTE);
            try (var ignored = ZLinkApplicationJobContext.enter(permit)) {
                result =
                        queue.enqueue(
                                        () -> {
                                            throw new AssertionError("rejected work must not run");
                                        },
                                        null)
                                .toCompletableFuture();
            }
            assertEquals(
                    rejection,
                    assertThrows(ExecutionException.class, () -> result.get(3, TimeUnit.SECONDS))
                            .getCause());
            queue.awaitQuiescence().toCompletableFuture().get(3, TimeUnit.SECONDS);
            assertEquals(0, jobs.snapshot().permitsInUse());
            reject.set(false);
            CompletableFuture<Void> next =
                    queue.enqueue(() -> CompletableFuture.completedFuture(null), null)
                            .toCompletableFuture();
            accepted.take().run();
            assertTrue(next.isDone());
        }
    }

    @Test
    void lazyRelocationRecordIsNotMaterializedDuringNormalDispatch() throws Exception {
        ZLinkSerialExecutionQueue queue = new ZLinkSerialExecutionQueue();
        CompletableFuture<Void> active = new CompletableFuture<>();
        CompletableFuture<Void> started = new CompletableFuture<>();
        AtomicInteger materializations = new AtomicInteger();
        queue.enqueue(
                () -> {
                    started.complete(null);
                    return active;
                },
                null);
        started.get(3, TimeUnit.SECONDS);
        CompletableFuture<Void> queued =
                queue.enqueueRelocatableLazyRecord(
                                () -> {
                                    materializations.incrementAndGet();
                                    return new byte[] {1};
                                },
                                1L,
                                () -> CompletableFuture.completedFuture(null),
                                () -> {},
                                null)
                        .toCompletableFuture();

        active.complete(null);
        queued.get(3, TimeUnit.SECONDS);

        assertEquals(0, materializations.get());
    }

    @Test
    void relocationSealMaterializesLazyRecordExactlyOnce() throws Exception {
        ZLinkSerialExecutionQueue queue = new ZLinkSerialExecutionQueue();
        CompletableFuture<Void> sealNow = new CompletableFuture<>();
        CompletableFuture<Void> activeStarted = new CompletableFuture<>();
        CompletableFuture<ZLinkSerialExecutionQueue.RelocationSeal> sealed =
                new CompletableFuture<>();
        AtomicInteger materializations = new AtomicInteger();
        queue.enqueue(
                () -> {
                    activeStarted.complete(null);
                    sealNow.join();
                    sealed.complete(
                            queue.trySealRelocation().toCompletableFuture().join().orElseThrow());
                    return CompletableFuture.completedFuture(null);
                },
                null);
        activeStarted.get(3, TimeUnit.SECONDS);
        queue.enqueueRelocatableLazyRecord(
                () -> {
                    materializations.incrementAndGet();
                    return new byte[] {4, 2};
                },
                2L,
                () -> CompletableFuture.completedFuture(null),
                () -> {},
                null);

        sealNow.complete(null);
        ZLinkSerialExecutionQueue.RelocationSeal seal = sealed.get(3, TimeUnit.SECONDS);

        assertEquals(1, materializations.get());
        assertArrayEquals(new byte[] {4, 2}, seal.captured().getFirst().payload());
        assertTrue(queue.abortRelocation(seal).toCompletableFuture().join());
        assertEquals(1, materializations.get());
    }

    @Test
    void lifecycleBarrierRunsAfterActiveTurnAndBeforeQueuedApplicationTurns() throws Exception {
        ZLinkSerialExecutionQueue queue = new ZLinkSerialExecutionQueue();
        CompletableFuture<Void> activeGate = new CompletableFuture<>();
        CompletableFuture<Void> activeStarted = new CompletableFuture<>();
        List<String> order = new CopyOnWriteArrayList<>();

        queue.enqueue(
                () -> {
                    order.add("active");
                    activeStarted.complete(null);
                    return activeGate;
                },
                null);
        activeStarted.get(3, TimeUnit.SECONDS);
        CompletionStage<Void> queued =
                queue.enqueue(
                        () -> {
                            order.add("queued");
                            return CompletableFuture.completedFuture(null);
                        },
                        null);
        CompletionStage<Void> barrier =
                queue.enqueueBarrierNext(
                        () -> {
                            order.add("barrier");
                            return CompletableFuture.completedFuture(null);
                        },
                        null);

        activeGate.complete(null);
        CompletableFuture.allOf(queued.toCompletableFuture(), barrier.toCompletableFuture())
                .get(3, TimeUnit.SECONDS);

        assertEquals(List.of("active", "barrier", "queued"), order);
    }

    @Test
    void spotWideYieldReleasesSpotGateButRetainsActorClaim() throws Exception {
        ZLinkSerialExecutionQueue actorLane = new ZLinkSerialExecutionQueue();
        ZLinkSerialExecutionQueue spotGate = new ZLinkSerialExecutionQueue();
        CompletableFuture<Void> remote = new CompletableFuture<>();
        CompletableFuture<Void> actorStarted = new CompletableFuture<>();
        CompletableFuture<Void> spotProbe = new CompletableFuture<>();
        CompletableFuture<Void> actorSecond = new CompletableFuture<>();
        List<String> events = new CopyOnWriteArrayList<>();

        CompletableFuture<Void> first =
                actorLane
                        .enqueue(
                                () ->
                                        spotGate.enqueue(
                                                () -> {
                                                    var execution =
                                                            new systems.zlink.framework.runtime
                                                                    .internal.handlers
                                                                    .ZLinkSuspendInvocationContext
                                                                    .ApplicationExecution(
                                                                    "room-1",
                                                                    "actor-a",
                                                                    true,
                                                                    true,
                                                                    ignored -> false);
                                                    try (var ignored =
                                                            systems.zlink.framework.runtime.internal
                                                                    .handlers
                                                                    .ZLinkSuspendInvocationContext
                                                                    .enterApplicationExecution(
                                                                            execution)) {
                                                        events.add("actor-start");
                                                        actorStarted.complete(null);
                                                        return ZLinkSerialExecutionQueue
                                                                .yieldCurrent(remote)
                                                                .thenRun(
                                                                        () ->
                                                                                events.add(
                                                                                        "actor-resume"));
                                                    }
                                                },
                                                null),
                                null)
                        .toCompletableFuture();
        actorLane.enqueue(
                () -> {
                    events.add("actor-next");
                    actorSecond.complete(null);
                    return CompletableFuture.completedFuture(null);
                },
                null);

        actorStarted.get(3, TimeUnit.SECONDS);
        spotGate.enqueue(
                () -> {
                    events.add("spot-probe");
                    spotProbe.complete(null);
                    return CompletableFuture.completedFuture(null);
                },
                null);

        spotProbe.get(3, TimeUnit.SECONDS);
        assertFalse(actorSecond.isDone());
        assertEquals(List.of("actor-start", "spot-probe"), events);

        remote.complete(null);
        first.get(3, TimeUnit.SECONDS);
        actorSecond.get(3, TimeUnit.SECONDS);
        assertEquals(List.of("actor-start", "spot-probe", "actor-resume", "actor-next"), events);
    }

    @Test
    void perActorSpotAndTimerLanesRunIndependentlyAndKeepOwnFifo() throws Exception {
        ZLinkSerialExecutionQueue actorA = new ZLinkSerialExecutionQueue();
        ZLinkSerialExecutionQueue actorB = new ZLinkSerialExecutionQueue();
        ZLinkSerialExecutionQueue spot = new ZLinkSerialExecutionQueue();
        ZLinkSerialExecutionQueue timerA = new ZLinkSerialExecutionQueue();
        ZLinkSerialExecutionQueue timerB = new ZLinkSerialExecutionQueue();
        CompletableFuture<Void> actorAGate = new CompletableFuture<>();
        CompletableFuture<Void> timerAGate = new CompletableFuture<>();
        CompletableFuture<Void> actorAStarted = new CompletableFuture<>();
        CompletableFuture<Void> actorASecond = new CompletableFuture<>();
        CompletableFuture<Void> timerAStarted = new CompletableFuture<>();

        actorA.enqueue(
                () -> {
                    actorAStarted.complete(null);
                    return actorAGate;
                },
                null);
        actorA.enqueue(
                () -> {
                    actorASecond.complete(null);
                    return CompletableFuture.completedFuture(null);
                },
                null);
        timerA.enqueue(
                () -> {
                    timerAStarted.complete(null);
                    return timerAGate;
                },
                null);

        actorAStarted.get(3, TimeUnit.SECONDS);
        timerAStarted.get(3, TimeUnit.SECONDS);
        CompletableFuture.allOf(
                        actorB.enqueue(() -> CompletableFuture.completedFuture(null), null)
                                .toCompletableFuture(),
                        spot.enqueue(() -> CompletableFuture.completedFuture(null), null)
                                .toCompletableFuture(),
                        timerB.enqueue(() -> CompletableFuture.completedFuture(null), null)
                                .toCompletableFuture())
                .get(3, TimeUnit.SECONDS);
        assertFalse(actorASecond.isDone());

        actorAGate.complete(null);
        actorASecond.get(3, TimeUnit.SECONDS);
        timerAGate.complete(null);
    }

    @Test
    void discardedActivationFailsItsFirstMessageWhileExecutionIsPaused() throws Exception {
        class PausedExecution
                implements ZLinkSpotCloseCallAccess.ExecutionPolicy, ZLinkExecutionAvailability {
            private volatile boolean paused = true;
            private Runnable resume;

            @Override
            public void check(boolean application) {
                if (application && paused) {
                    throw new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.SHUTTING_DOWN, "Execution is paused");
                }
            }

            @Override
            public void checkStarted(boolean application) {}

            @Override
            public ZLinkSpotCloseCallAccess.StartOutcome tryStart(boolean application) {
                return application && paused
                        ? ZLinkSpotCloseCallAccess.StartOutcome.PAUSED
                        : ZLinkSpotCloseCallAccess.StartOutcome.ALLOW;
            }

            @Override
            public boolean paused() {
                return paused;
            }

            @Override
            public void onResume(Runnable action) {
                resume = action;
            }

            @Override
            public void lifecycleSettled() {}

            void reopen() {
                paused = false;
                if (resume != null) resume.run();
            }
        }

        var executor = new CountingExecutor();
        var queue = new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        var execution = new PausedExecution();
        queue.executionPolicy(execution);
        var prepared = new CompletableFuture<Void>();
        var releases = new AtomicInteger();
        var invoked = new AtomicBoolean();
        try (var jobs =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null))) {
            var permit =
                    jobs.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .join();
            queue.prepareActivation(() -> prepared);
            CompletableFuture<Void> first;
            try (var ignored = ZLinkApplicationJobContext.enter(permit)) {
                first =
                        queue.enqueueMessage(
                                        new Object(),
                                        message -> true,
                                        null,
                                        () -> {
                                            invoked.set(true);
                                            return CompletableFuture.completedFuture(null);
                                        },
                                        releases::incrementAndGet,
                                        null)
                                .toCompletableFuture();
            } finally {
                permit.abandonReservation();
            }
            assertEquals(1, jobs.snapshot().permitsInUse());
            prepared.complete(null);

            executor.runUntil(queue.discardActivationPreparation().toCompletableFuture());
            assertTrue(first.isCompletedExceptionally(), "no execution has to reopen to end it");
            assertEquals(1, releases.get());
            assertEquals(0, jobs.snapshot().permitsInUse());

            execution.reopen();
            executor.runUntil(queue.awaitQuiescence().toCompletableFuture());
            assertFalse(invoked.get());
            assertEquals(1, releases.get());
        } finally {
            prepared.complete(null);
            queue.close();
        }
    }

    @Test
    void pausedExecutionHoldsAcceptedWorkAndRejectsNewApplicationOperations() throws Exception {
        class PausedExecution
                implements ZLinkSpotCloseCallAccess.ExecutionPolicy, ZLinkExecutionAvailability {
            private boolean paused = true;
            private Runnable resume;

            @Override
            public void check(boolean application) {
                if (application && paused) {
                    throw new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.SHUTTING_DOWN, "Execution is paused");
                }
            }

            @Override
            public void checkStarted(boolean application) {}

            @Override
            public ZLinkSpotCloseCallAccess.StartOutcome tryStart(boolean application) {
                return application && paused
                        ? ZLinkSpotCloseCallAccess.StartOutcome.PAUSED
                        : ZLinkSpotCloseCallAccess.StartOutcome.ALLOW;
            }

            @Override
            public boolean paused() {
                return paused;
            }

            @Override
            public void onResume(Runnable action) {
                resume = action;
            }

            @Override
            public void lifecycleSettled() {}

            void reopen() {
                paused = false;
                resume.run();
            }
        }

        var executor = new CountingExecutor();
        var queue = new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.generic());
        var execution = new PausedExecution();
        queue.executionPolicy(execution);
        var executions = new AtomicInteger();
        var accepted = new CompletableFuture<Void>();
        var held =
                queue.enqueue(
                                () -> {
                                    executions.incrementAndGet();
                                    return CompletableFuture.completedFuture(null);
                                },
                                accepted)
                        .toCompletableFuture();

        assertTrue(accepted.isDone());
        assertFalse(accepted.isCompletedExceptionally());
        assertFalse(held.isDone());
        assertEquals(0, executions.get());

        var admission = new CompletableFuture<Void>();
        var rejected =
                queue.enqueueApplication(
                        () -> {
                            fail("Rejected application operation ran");
                            return CompletableFuture.completedFuture(null);
                        },
                        admission);
        var rejection =
                assertThrows(
                        java.util.concurrent.CompletionException.class,
                        () -> rejected.toCompletableFuture().join());
        var error = assertInstanceOf(ZLinkFrameworkException.class, rejection.getCause());
        assertEquals(ZLinkFrameworkErrorKind.SHUTTING_DOWN, error.kind());
        assertSame(
                error,
                assertThrows(java.util.concurrent.CompletionException.class, admission::join)
                        .getCause());

        execution.reopen();
        executor.take().run();
        assertTrue(held.isDone());
        held.join();
        assertEquals(1, executions.get());
    }

    @Test
    void ownerQueueAcceptsRecordsWhileAnEarlierTurnIsRunning() throws Exception {
        ZLinkSerialExecutionQueue queue =
                new ZLinkSerialExecutionQueue(
                        null, ZLinkExecutionLanePolicy.generic(), 2, Duration.ofSeconds(1));
        CompletableFuture<Void> active = new CompletableFuture<>();

        queue.enqueueRelocatable(new byte[6], () -> active, () -> {}, null).toCompletableFuture();
        assertTrue(
                queue.tryEnqueueRelocatable(
                        new byte[1], () -> CompletableFuture.completedFuture(null)));

        active.complete(null);
        queue.awaitQuiescence().toCompletableFuture().get(3, TimeUnit.SECONDS);
        assertTrue(
                queue.tryEnqueueRelocatable(
                        new byte[1], () -> CompletableFuture.completedFuture(null)));
    }

    @Test
    void relocationAcceptsApplicationAndOrdinaryTurns() throws Exception {
        ZLinkSerialExecutionQueue queue =
                new ZLinkSerialExecutionQueue(
                        null, ZLinkExecutionLanePolicy.generic(), 2, Duration.ofSeconds(1));
        ZLinkSerialExecutionQueue.RelocationSeal seal =
                queue.trySealRelocation().toCompletableFuture().join().orElseThrow();

        CompletableFuture<Void> first =
                queue.enqueueApplication(() -> CompletableFuture.completedFuture(null), null)
                        .toCompletableFuture();
        CompletableFuture<Void> second =
                queue.enqueue(() -> CompletableFuture.completedFuture(null), null)
                        .toCompletableFuture();

        assertTrue(queue.tryEnqueue(() -> CompletableFuture.completedFuture(null)));
        assertFalse(
                queue.enqueue(() -> CompletableFuture.completedFuture(null), null)
                        .toCompletableFuture()
                        .isCompletedExceptionally());

        queue.commitRelocation(seal).toCompletableFuture().join().orElseThrow();
        first.get(3, TimeUnit.SECONDS);
        second.get(3, TimeUnit.SECONDS);
    }

    @Test
    void ownerQueueAcceptsTurnsWhileAnotherIsActive() throws Exception {
        ZLinkSerialExecutionQueue queue =
                new ZLinkSerialExecutionQueue(
                        null, ZLinkExecutionLanePolicy.generic(), 2, Duration.ofSeconds(1));
        CompletableFuture<Void> active = new CompletableFuture<>();

        queue.enqueueApplication(() -> active, null);
        assertTrue(queue.tryEnqueue(() -> CompletableFuture.completedFuture(null)));

        active.complete(null);
        queue.awaitQuiescence().toCompletableFuture().get(3, TimeUnit.SECONDS);
        assertTrue(queue.tryEnqueue(() -> CompletableFuture.completedFuture(null)));
    }

    @Test
    void failedHandlersDoNotChangeAnyTryAdmission() throws Exception {
        ZLinkSerialExecutionQueue queue =
                new ZLinkSerialExecutionQueue(Runnable::run, ZLinkExecutionLanePolicy.generic());
        var executions = new java.util.concurrent.atomic.AtomicInteger();
        java.util.function.Supplier<CompletionStage<Void>> failure =
                () -> {
                    executions.incrementAndGet();
                    return CompletableFuture.failedFuture(
                            new IllegalStateException("handler failed"));
                };
        assertTrue(queue.tryEnqueue(failure));
        queue.awaitQuiescence().toCompletableFuture().get(3, TimeUnit.SECONDS);
        assertEquals(1, executions.get());
        assertTrue(queue.tryEnqueue(failure));
        queue.awaitQuiescence().toCompletableFuture().get(3, TimeUnit.SECONDS);
        assertEquals(2, executions.get());
        assertTrue(queue.tryEnqueueRelocatable(new byte[] {1}, failure));
        queue.awaitQuiescence().toCompletableFuture().get(3, TimeUnit.SECONDS);
        assertEquals(3, executions.get());
    }

    @Test
    void lifecycleLaneRemainsSeparateWithoutAnAdmissionCap() throws Exception {
        ZLinkSerialExecutionQueue queue =
                new ZLinkSerialExecutionQueue(
                        null, ZLinkExecutionLanePolicy.generic(), 2, Duration.ofSeconds(1));
        CompletableFuture<Void> active = new CompletableFuture<>();
        CompletableFuture<Void> activeStarted = new CompletableFuture<>();
        queue.enqueue(
                () -> {
                    activeStarted.complete(null);
                    return active;
                },
                null);
        activeStarted.get(3, TimeUnit.SECONDS);

        CompletableFuture<Void> firstBarrier =
                queue.enqueueBarrierNext(() -> CompletableFuture.completedFuture(null), null)
                        .toCompletableFuture();
        assertFalse(firstBarrier.isCompletedExceptionally());
        assertFalse(
                queue.enqueueBarrierNext(() -> CompletableFuture.completedFuture(null), null)
                        .toCompletableFuture()
                        .isCompletedExceptionally());
        active.complete(null);
        firstBarrier.get(3, TimeUnit.SECONDS);
    }

    @Test
    void lifecycleBurstYieldsToApplicationLane() throws Exception {
        ZLinkSerialExecutionQueue queue =
                new ZLinkSerialExecutionQueue(
                        null, ZLinkExecutionLanePolicy.generic(), 2, Duration.ofSeconds(1));
        CompletableFuture<Void> active = new CompletableFuture<>();
        CompletableFuture<Void> started = new CompletableFuture<>();
        List<String> order = new CopyOnWriteArrayList<>();
        queue.enqueue(
                () -> {
                    started.complete(null);
                    return active;
                },
                null);
        started.get(3, TimeUnit.SECONDS);
        queue.enqueueLifecycleBarrier(
                () -> {
                    order.add("lifecycle-1");
                    return CompletableFuture.completedFuture(null);
                });
        queue.enqueueLifecycleBarrier(
                () -> {
                    order.add("lifecycle-2");
                    return CompletableFuture.completedFuture(null);
                });
        queue.enqueueLifecycleBarrier(
                () -> {
                    order.add("lifecycle-3");
                    return CompletableFuture.completedFuture(null);
                });
        queue.enqueue(
                () -> {
                    order.add("application");
                    return CompletableFuture.completedFuture(null);
                },
                null);

        active.complete(null);
        queue.awaitQuiescence().toCompletableFuture().get(3, TimeUnit.SECONDS);
        assertEquals(List.of("lifecycle-1", "lifecycle-2", "application", "lifecycle-3"), order);
    }

    private enum InvocationPath {
        INDEPENDENT,
        SHARED_SPOT,
        SHARED_ACTOR
    }

    @ParameterizedTest
    @EnumSource(InvocationPath.class)
    void yieldedGateWaitsForPhysicalInvocationToAssembleLateDependent(InvocationPath path)
            throws Exception {
        var tasks = new CountingExecutor();
        // Only execute is used: this fixture owns and joins every physical worker below.
        var executor =
                new AbstractExecutorService() {
                    @Override
                    public void execute(Runnable command) {
                        tasks.execute(command);
                    }

                    @Override
                    public void shutdown() {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public List<Runnable> shutdownNow() {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public boolean isShutdown() {
                        return false;
                    }

                    @Override
                    public boolean isTerminated() {
                        return false;
                    }

                    @Override
                    public boolean awaitTermination(long timeout, TimeUnit unit) {
                        throw new UnsupportedOperationException();
                    }
                };
        var spot = new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        ZLinkSerialExecutionQueue queue = spot;
        if (path != InvocationPath.INDEPENDENT) {
            var shared = new ZLinkSerialExecutionQueue.SharedSpotGate(spot);
            if (path == InvocationPath.SHARED_ACTOR) {
                queue =
                        new ZLinkSerialExecutionQueue(
                                executor, ZLinkExecutionLanePolicy.actorDelivery());
                queue.bindSharedSpotGate(shared);
            }
        }
        var owner = queue;
        var remote = new CompletableFuture<Void>();
        var assembling = new CompletableFuture<Void>();
        var releaseAssembly = new CompletableFuture<Void>();
        var managed = new AtomicReference<CompletionStage<Void>>();
        var followingStarted = new AtomicBoolean();
        var lateDependentCurrent = new AtomicBoolean();
        var workers = new ArrayList<Thread>();
        CompletableFuture<Void> first = null;
        CompletableFuture<Void> following = null;
        try {
            first =
                    owner.enqueue(
                                    () -> {
                                        var yielded =
                                                ZLinkSerialExecutionQueue.yieldCurrent(remote);
                                        managed.set(yielded);
                                        assembling.complete(null);
                                        releaseAssembly.join();
                                        return yielded.thenRun(
                                                () -> lateDependentCurrent.set(owner.isCurrent()));
                                    },
                                    null)
                            .toCompletableFuture();
            // Also accommodates an executor that first posts the physical invocation separately.
            while (!assembling.isDone()) {
                Runnable task = tasks.take();
                var returned = new CompletableFuture<Void>();
                var worker =
                        Thread.ofPlatform()
                                .unstarted(
                                        () -> {
                                            try {
                                                task.run();
                                                returned.complete(null);
                                            } catch (Throwable failure) {
                                                returned.completeExceptionally(failure);
                                            }
                                        });
                workers.add(worker);
                worker.start();
                CompletableFuture.anyOf(assembling, returned).get(3, TimeUnit.SECONDS);
                if (returned.isCompletedExceptionally()) returned.join();
            }
            int submittedWhileAssembling = tasks.submissions.get();
            following =
                    owner.enqueue(
                                    () -> {
                                        followingStarted.set(true);
                                        return CompletableFuture.completedFuture(null);
                                    },
                                    null)
                            .toCompletableFuture();
            remote.complete(null);
            // A broken early-return boundary leaves its next drain here; execute it
            // deterministically.
            Runnable pending;
            while ((pending = tasks.pending.poll()) != null) pending.run();
            assertAll(
                    () ->
                            assertFalse(
                                    followingStarted.get(),
                                    "the next record started before physical invocation returned"),
                    () ->
                            assertFalse(
                                    managed.get().toCompletableFuture().isDone(),
                                    "the continuation completed before its late dependent was"
                                            + " attached"),
                    () ->
                            assertEquals(
                                    submittedWhileAssembling,
                                    tasks.submissions.get(),
                                    "a new drain was posted while the physical invocation was"
                                            + " assembling"));
            releaseAssembly.complete(null);
            for (Thread worker : workers) worker.join();
            tasks.runUntil(first);
            tasks.runUntil(following);
            tasks.runUntil(owner.awaitQuiescence().toCompletableFuture());
            first.get(3, TimeUnit.SECONDS);
            following.get(3, TimeUnit.SECONDS);
            assertTrue(
                    lateDependentCurrent.get(),
                    "the late dependent must execute in its continuation turn");
            assertTrue(followingStarted.get());
        } finally {
            remote.complete(null);
            releaseAssembly.complete(null);
            for (Thread worker : workers) worker.join();
            tasks.runUntil(owner.awaitQuiescence().toCompletableFuture());
            owner.close();
            if (owner != spot) spot.close();
        }
    }

    @Test
    void releasedTurnIsNotCurrentUntilItsContinuationReenters() throws Exception {
        ZLinkSerialExecutionQueue queue = new ZLinkSerialExecutionQueue();
        CompletableFuture<Void> firstRemote = new CompletableFuture<>();
        CompletableFuture<Void> secondRemote = new CompletableFuture<>();
        CompletableFuture<Void> started = new CompletableFuture<>();
        AtomicBoolean currentAfterRelease = new AtomicBoolean(true);
        AtomicInteger secondSubmissions = new AtomicInteger();
        AtomicReference<Throwable> secondFailure = new AtomicReference<>();
        AtomicBoolean continuationIsCurrent = new AtomicBoolean();

        CompletableFuture<Void> dispatch =
                queue.enqueue(
                                () -> {
                                    try (var scope =
                                            ZLinkSuspendInvocationContext.enterApplicationExecution(
                                                    new ZLinkSuspendInvocationContext
                                                            .ApplicationExecution(
                                                            "room-1",
                                                            null,
                                                            true,
                                                            true,
                                                            ignored -> false))) {
                                        ZLinkSuspendInvocationContext.requireYieldAllowed(
                                                "first request");
                                        CompletionStage<Void> firstYield =
                                                ZLinkSerialExecutionQueue.yieldCurrent(firstRemote);
                                        currentAfterRelease.set(queue.isCurrent());
                                        try {
                                            ZLinkSuspendInvocationContext.requireYieldAllowed(
                                                    "second request");
                                            secondSubmissions.incrementAndGet();
                                            ZLinkSerialExecutionQueue.yieldCurrent(secondRemote);
                                        } catch (
                                                systems.zlink.framework.errors
                                                                .ZLinkFrameworkException
                                                        failure) {
                                            secondFailure.set(failure);
                                        }
                                        started.complete(null);
                                        return firstYield.thenRun(
                                                () -> continuationIsCurrent.set(queue.isCurrent()));
                                    }
                                },
                                null)
                        .toCompletableFuture();

        started.get(3, TimeUnit.SECONDS);
        queue.enqueue(() -> CompletableFuture.completedFuture(null), null)
                .toCompletableFuture()
                .get(3, TimeUnit.SECONDS);
        assertFalse(dispatch.isDone());
        firstRemote.complete(null);
        dispatch.get(3, TimeUnit.SECONDS);
        secondRemote.complete(null);
        queue.awaitQuiescence().toCompletableFuture().get(3, TimeUnit.SECONDS);

        assertFalse(currentAfterRelease.get());
        assertEquals(0, secondSubmissions.get());
        var rejected =
                assertInstanceOf(
                        systems.zlink.framework.errors.ZLinkFrameworkException.class,
                        secondFailure.get());
        assertEquals(
                systems.zlink.framework.errors.ZLinkFrameworkErrorKind.INVALID_OPERATION,
                rejected.kind());
        assertTrue(continuationIsCurrent.get());
    }

    @Test
    void yieldRetainsTurnContextAcrossHandlerExecutor() throws Exception {
        ZLinkSerialExecutionQueue queue = new ZLinkSerialExecutionQueue();
        CompletableFuture<Void> remote = new CompletableFuture<>();
        CompletableFuture<Void> handlerStarted = new CompletableFuture<>();
        CompletableFuture<Void> probeStarted = new CompletableFuture<>();
        try (var handlerExecutor = Executors.newSingleThreadExecutor()) {
            CompletableFuture<Void> first =
                    queue.enqueue(
                                    () -> {
                                        CompletableFuture<Void> result = new CompletableFuture<>();
                                        ZLinkSerialExecutionQueue.propagateCurrent(handlerExecutor)
                                                .execute(
                                                        () -> {
                                                            handlerStarted.complete(null);
                                                            ZLinkSerialExecutionQueue.yieldCurrent(
                                                                            remote)
                                                                    .whenComplete(
                                                                            (ignored, error) ->
                                                                                    result.complete(
                                                                                            null));
                                                        });
                                        return result;
                                    },
                                    null)
                            .toCompletableFuture();
            queue.enqueue(
                    () -> {
                        probeStarted.complete(null);
                        return CompletableFuture.completedFuture(null);
                    },
                    null);

            handlerStarted.get(3, TimeUnit.SECONDS);
            probeStarted.get(3, TimeUnit.SECONDS);
            assertFalse(first.isDone());
            remote.complete(null);
            first.get(3, TimeUnit.SECONDS);
        }
    }

    @Test
    void continuesAfterPreviousFailure() {
        ZLinkSerialExecutionQueue queue = new ZLinkSerialExecutionQueue();
        List<String> events = new ArrayList<>();

        queue.enqueue(
                () -> {
                    events.add("first-start");
                    return CompletableFuture.failedFuture(new IllegalStateException("boom"));
                },
                null);
        queue.enqueue(
                        () -> {
                            events.add("second-start");
                            return CompletableFuture.completedFuture(null);
                        },
                        null)
                .toCompletableFuture()
                .join();

        assertEquals(List.of("first-start", "second-start"), events);
    }

    @Test
    void reentersManagedContinuationWithItsCapturedFlow() throws Exception {
        ZLinkSerialExecutionQueue queue = new ZLinkSerialExecutionQueue();
        CompletableFuture<Void> gate = new CompletableFuture<>();
        CompletableFuture<Void> started = new CompletableFuture<>();
        CompletableFuture<String> observed = new CompletableFuture<>();
        ZLinkFlowContext.State flow = ZLinkFlowContext.create(ZLinkFlowOrigin.INBOUND);

        queue.enqueue(
                () -> {
                    try (ZLinkFlowContext.Scope ignored = ZLinkFlowContext.enter(flow)) {
                        started.complete(null);
                        return ZLinkSerialExecutionQueue.yieldCurrent(gate)
                                .thenRun(
                                        () ->
                                                observed.complete(
                                                        ZLinkFlowContext.current().flowId()));
                    }
                },
                null);

        started.get(3, TimeUnit.SECONDS);
        gate.complete(null);

        assertEquals(flow.flowId(), observed.get(3, TimeUnit.SECONDS));
    }

    @Test
    void startsQueuedOperationWithFlowCapturedAtEnqueue() throws Exception {
        ZLinkSerialExecutionQueue queue = new ZLinkSerialExecutionQueue();
        CompletableFuture<String> observed = new CompletableFuture<>();
        ZLinkFlowContext.State flow = ZLinkFlowContext.create(ZLinkFlowOrigin.INBOUND);

        try (ZLinkFlowContext.Scope ignored = ZLinkFlowContext.enter(flow)) {
            queue.enqueue(
                    () -> {
                        observed.complete(ZLinkFlowContext.current().flowId());
                        return CompletableFuture.completedFuture(null);
                    },
                    null);
        }

        assertEquals(flow.flowId(), observed.get(3, TimeUnit.SECONDS));
    }

    @Test
    void retainedTurnContinuationCanExplicitlyYield() throws Exception {
        ZLinkSerialExecutionQueue queue = new ZLinkSerialExecutionQueue();
        CompletableFuture<Void> remote = new CompletableFuture<>();
        CompletableFuture<Void> afterYield = new CompletableFuture<>();
        CompletableFuture<Void> firstStarted = new CompletableFuture<>();
        CompletableFuture<Void> secondStarted = new CompletableFuture<>();

        CompletableFuture<Void> first =
                queue.enqueue(
                                () -> {
                                    firstStarted.complete(null);
                                    return ZLinkSerialExecutionQueue.manageCurrent(remote)
                                            .thenCompose(
                                                    ignored ->
                                                            ZLinkSerialExecutionQueue.yieldCurrent(
                                                                    afterYield));
                                },
                                null)
                        .toCompletableFuture();
        queue.enqueue(
                () -> {
                    secondStarted.complete(null);
                    return CompletableFuture.completedFuture(null);
                },
                null);

        firstStarted.get(3, TimeUnit.SECONDS);
        CompletableFuture.runAsync(() -> remote.complete(null)).join();
        secondStarted.get(3, TimeUnit.SECONDS);
        assertFalse(first.isDone());
        afterYield.complete(null);
        first.get(3, TimeUnit.SECONDS);
    }

    @Test
    void relocationSealHoldsIngressAndAbortRestoresArrivalOrder() throws Exception {
        ZLinkSerialExecutionQueue queue = new ZLinkSerialExecutionQueue();
        CompletableFuture<Void> sealNow = new CompletableFuture<>();
        CompletableFuture<Void> intentStarted = new CompletableFuture<>();
        CompletableFuture<ZLinkSerialExecutionQueue.RelocationSeal> sealed =
                new CompletableFuture<>();
        List<String> handled = new CopyOnWriteArrayList<>();

        queue.enqueue(
                () -> {
                    intentStarted.complete(null);
                    sealNow.join();
                    sealed.complete(
                            queue.trySealRelocation().toCompletableFuture().join().orElseThrow());
                    return CompletableFuture.completedFuture(null);
                },
                null);
        intentStarted.get(3, TimeUnit.SECONDS);
        queue.enqueueRelocatable(
                new byte[] {1},
                () -> {
                    handled.add("one");
                    return CompletableFuture.completedFuture(null);
                },
                () -> {},
                null);
        queue.enqueueRelocatable(
                new byte[] {2},
                () -> {
                    handled.add("two");
                    return CompletableFuture.completedFuture(null);
                },
                () -> {},
                null);
        sealNow.complete(null);
        ZLinkSerialExecutionQueue.RelocationSeal seal = sealed.get(3, TimeUnit.SECONDS);

        queue.enqueueRelocatable(
                new byte[] {3},
                () -> {
                    handled.add("three");
                    return CompletableFuture.completedFuture(null);
                },
                () -> {},
                null);
        CompletableFuture<Void> infrastructure =
                queue.enqueue(
                                () -> {
                                    handled.add("infrastructure");
                                    return CompletableFuture.completedFuture(null);
                                },
                                null)
                        .toCompletableFuture();
        assertFalse(infrastructure.isDone());
        assertEquals(List.of(), handled);
        assertEquals(2, seal.captured().size());

        assertTrue(queue.abortRelocation(seal).toCompletableFuture().join());
        waitForSize(handled, 4);
        assertEquals(List.of("one", "two", "three", "infrastructure"), handled);
    }

    @Test
    void relocationCommitReturnsOnlyHeldIngressAndRejectsNewOwnerWork() throws Exception {
        ZLinkSerialExecutionQueue queue = new ZLinkSerialExecutionQueue();
        CompletableFuture<Void> sealNow = new CompletableFuture<>();
        CompletableFuture<Void> intentStarted = new CompletableFuture<>();
        CompletableFuture<ZLinkSerialExecutionQueue.RelocationSeal> sealed =
                new CompletableFuture<>();
        AtomicReference<Boolean> ran = new AtomicReference<>(false);
        AtomicInteger releases = new AtomicInteger();

        queue.enqueue(
                () -> {
                    intentStarted.complete(null);
                    sealNow.join();
                    sealed.complete(
                            queue.trySealRelocation().toCompletableFuture().join().orElseThrow());
                    return CompletableFuture.completedFuture(null);
                },
                null);
        intentStarted.get(3, TimeUnit.SECONDS);
        CompletableFuture<Void> captured =
                queue.enqueueRelocatable(
                                new byte[] {1},
                                () -> {
                                    ran.set(true);
                                    return CompletableFuture.completedFuture(null);
                                },
                                () -> {},
                                null)
                        .toCompletableFuture();
        sealNow.complete(null);
        ZLinkSerialExecutionQueue.RelocationSeal seal = sealed.get(3, TimeUnit.SECONDS);
        CompletableFuture<Void> held =
                queue.enqueueRelocatable(
                                new byte[] {2},
                                () -> {
                                    ran.set(true);
                                    return CompletableFuture.completedFuture(null);
                                },
                                releases::incrementAndGet,
                                null)
                        .toCompletableFuture();

        List<ZLinkSerialExecutionQueue.QueuedRecord> relay =
                queue.commitRelocation(seal).toCompletableFuture().join().orElseThrow();
        captured.get(3, TimeUnit.SECONDS);
        held.get(3, TimeUnit.SECONDS);

        assertEquals(1, releases.get());
        assertFalse(ran.get());
        assertEquals(1, relay.size());
        assertArrayEquals(new byte[] {2}, relay.getFirst().payload());
        assertTrue(
                queue.enqueueRelocatable(
                                new byte[] {3},
                                () -> CompletableFuture.completedFuture(null),
                                () -> {},
                                null)
                        .toCompletableFuture()
                        .isCompletedExceptionally());
        ExecutionException sourceFenced =
                assertThrows(
                        ExecutionException.class,
                        () ->
                                queue.enqueue(() -> CompletableFuture.completedFuture(null), null)
                                        .toCompletableFuture()
                                        .get(3, TimeUnit.SECONDS));
        assertInstanceOf(IllegalStateException.class, sourceFenced.getCause());
        assertEquals(1, releases.get());
    }

    @Test
    void relocationIngressContinuesHoldingAfterFreezeUntilTargetAck() throws Exception {
        ZLinkSerialExecutionQueue queue = new ZLinkSerialExecutionQueue();
        ZLinkSerialExecutionQueue.RelocationSeal seal =
                queue.trySealRelocation().toCompletableFuture().join().orElseThrow();
        CompletableFuture<Void> held =
                queue.enqueueRelocatable(
                                new byte[] {7},
                                () -> CompletableFuture.completedFuture(null),
                                () -> {},
                                null)
                        .toCompletableFuture();

        var frozen = queue.freezeRelocationIngress(seal).toCompletableFuture().join().orElseThrow();
        assertEquals(1, frozen.size());
        assertArrayEquals(new byte[] {7}, frozen.getFirst().payload());
        CompletableFuture<Void> suffix =
                queue.enqueueRelocatable(
                                new byte[] {8, 8, 8, 8, 8, 8, 8, 8},
                                () -> CompletableFuture.completedFuture(null),
                                () -> {},
                                null)
                        .toCompletableFuture();

        systems.zlink.framework.runtime.internal.relocation.ZLinkRetainedSerialQueueCommit.Commit
                commit =
                        systems.zlink.framework.runtime.internal.relocation
                                .ZLinkRetainedSerialQueueCommit.retain(
                                        queue,
                                        ZLinkSpotCloseCallAccess.relocationPreparationSeal(queue)
                                                .toCompletableFuture()
                                                .join()
                                                .orElseThrow())
                                .toCompletableFuture()
                                .join()
                                .orElseThrow();
        assertEquals(2, commit.records().size());
        assertFalse(held.isDone());
        assertFalse(suffix.isDone());
        var firstCut = commit.cut().toCompletableFuture().join();
        CompletableFuture<Void> late =
                queue.enqueueRelocatable(
                                new byte[] {9},
                                () -> CompletableFuture.completedFuture(null),
                                () -> {},
                                null)
                        .toCompletableFuture();
        assertFalse(commit.tryEstablishDurableCut(firstCut).toCompletableFuture().join());
        var durableCut = commit.cut().toCompletableFuture().join();
        assertEquals(3, durableCut.records().size());
        assertTrue(commit.tryEstablishDurableCut(durableCut).toCompletableFuture().join());
        CompletableFuture<Void> duringActivation =
                queue.enqueueRelocatable(
                                new byte[] {10},
                                () -> CompletableFuture.completedFuture(null),
                                () -> {},
                                null)
                        .toCompletableFuture();
        assertFalse(commit.tryFinishCapture(durableCut).toCompletableFuture().join());
        var finalCut = commit.cut().toCompletableFuture().join();
        assertEquals(4, finalCut.records().size());
        assertTrue(commit.tryFinishCapture(finalCut).toCompletableFuture().join());
        commit.complete().toCompletableFuture().get(3, TimeUnit.SECONDS);
        commit.complete().toCompletableFuture().get(3, TimeUnit.SECONDS);
        assertFalse(commit.abort().toCompletableFuture().get(3, TimeUnit.SECONDS));
        held.get(3, TimeUnit.SECONDS);
        suffix.get(3, TimeUnit.SECONDS);
        late.get(3, TimeUnit.SECONDS);
        duringActivation.get(3, TimeUnit.SECONDS);
    }

    @Test
    void queueStaysRelocatingAfterItsEntriesLeftUntilTheRelocationIsAborted() throws Exception {
        ZLinkSerialExecutionQueue queue = new ZLinkSerialExecutionQueue();
        assertTrue(queue.steady());
        assertFalse(ZLinkSpotCloseCallAccess.relocating(queue));
        queue.trySealRelocation().toCompletableFuture().join().orElseThrow();
        var commit =
                systems.zlink.framework.runtime.internal.relocation.ZLinkRetainedSerialQueueCommit
                        .retain(
                                queue,
                                ZLinkSpotCloseCallAccess.relocationPreparationSeal(queue)
                                        .toCompletableFuture()
                                        .join()
                                        .orElseThrow())
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        assertTrue(ZLinkSpotCloseCallAccess.relocating(queue));
        var cut = commit.cut().toCompletableFuture().join();
        assertTrue(commit.tryEstablishDurableCut(cut).toCompletableFuture().join());
        assertTrue(commit.tryFinishCapture(cut).toCompletableFuture().join());
        assertTrue(ZLinkSpotCloseCallAccess.relocating(queue), "the target has not committed");
        assertFalse(queue.steady());

        assertTrue(commit.abort().toCompletableFuture().get(3, TimeUnit.SECONDS));
        assertFalse(ZLinkSpotCloseCallAccess.relocating(queue));
        assertTrue(queue.steady());
        queue.enqueue(() -> CompletableFuture.completedFuture(null), null)
                .toCompletableFuture()
                .get(3, TimeUnit.SECONDS);
    }

    @Test
    void relocationHoldReleasesRecordsAndMakesPostReleaseProgress() throws Exception {
        ZLinkSerialExecutionQueue queue = new ZLinkSerialExecutionQueue();
        ZLinkSerialExecutionQueue.RelocationSeal seal =
                queue.trySealRelocation().toCompletableFuture().join().orElseThrow();
        List<String> handled = new CopyOnWriteArrayList<>();

        CompletableFuture<Void> first =
                queue.enqueueRelocatable(
                                new byte[] {1, 1},
                                () -> {
                                    handled.add("first");
                                    return CompletableFuture.completedFuture(null);
                                },
                                () -> {},
                                null)
                        .toCompletableFuture();
        assertEquals(
                1,
                queue.freezeRelocationIngress(seal)
                        .toCompletableFuture()
                        .join()
                        .orElseThrow()
                        .size());
        CompletableFuture<Void> second =
                queue.enqueueRelocatableLazyRecord(
                                () -> new byte[] {2},
                                1L,
                                () -> {
                                    handled.add("second");
                                    return CompletableFuture.completedFuture(null);
                                },
                                () -> {},
                                null)
                        .toCompletableFuture();
        CompletableFuture<Void> third =
                queue.enqueue(
                                () -> {
                                    handled.add("third");
                                    return CompletableFuture.completedFuture(null);
                                },
                                null)
                        .toCompletableFuture();
        CompletableFuture<Void> fourth =
                queue.enqueueRelocatable(
                                new byte[] {4, 4},
                                () -> {
                                    handled.add("fourth");
                                    return CompletableFuture.completedFuture(null);
                                },
                                () -> {},
                                null)
                        .toCompletableFuture();

        assertTrue(queue.abortRelocation(seal).toCompletableFuture().join());
        CompletableFuture.allOf(first, second, third, fourth).get(3, TimeUnit.SECONDS);
        waitForSize(handled, 4);
        assertEquals(List.of("first", "second", "third", "fourth"), handled);
    }

    @Test
    void quiescenceBarrierWaitsForYieldedTerminalContinuation() throws Exception {
        ZLinkSerialExecutionQueue queue = new ZLinkSerialExecutionQueue();
        CompletableFuture<Void> remote = new CompletableFuture<>();
        CompletableFuture<Void> yielded = new CompletableFuture<>();

        CompletableFuture<Void> dispatch =
                queue.enqueue(
                                () -> {
                                    CompletionStage<Void> continuation =
                                            ZLinkSerialExecutionQueue.yieldCurrent(remote);
                                    yielded.complete(null);
                                    return continuation;
                                },
                                null)
                        .toCompletableFuture();

        yielded.get(3, TimeUnit.SECONDS);
        CompletableFuture<Void> barrier = queue.awaitQuiescence().toCompletableFuture();
        assertFalse(barrier.isDone());

        remote.complete(null);
        dispatch.get(3, TimeUnit.SECONDS);
        barrier.get(3, TimeUnit.SECONDS);
    }

    @Test
    void suspendedLifecycleRetainsItsFifoPlaceWhileApplicationProgresses() throws Exception {
        ZLinkSerialExecutionQueue queue =
                new ZLinkSerialExecutionQueue(ZLinkExecutionLanePolicy.spot());
        CompletableFuture<Void> remote = new CompletableFuture<>();
        CompletableFuture<Void> started = new CompletableFuture<>();
        List<String> order = java.util.Collections.synchronizedList(new ArrayList<>());

        CompletableFuture<Void> first =
                queue.enqueueLifecycleBarrier(
                                () -> {
                                    order.add("first-start");
                                    started.complete(null);
                                    return ZLinkSerialExecutionQueue.yieldCurrent(remote)
                                            .thenRun(() -> order.add("first-end"));
                                })
                        .toCompletableFuture();
        started.get(3, TimeUnit.SECONDS);
        CompletableFuture<Void> second =
                queue.enqueueLifecycleBarrier(
                                () -> {
                                    order.add("second");
                                    return CompletableFuture.completedFuture(null);
                                })
                        .toCompletableFuture();
        CompletableFuture<Void> application =
                queue.enqueue(
                                () -> {
                                    order.add("application");
                                    return CompletableFuture.completedFuture(null);
                                },
                                null)
                        .toCompletableFuture();

        application.get(3, TimeUnit.SECONDS);
        CompletableFuture<Void> quiescent = queue.awaitQuiescence().toCompletableFuture();
        assertFalse(first.isDone());
        assertFalse(second.isDone());
        assertFalse(quiescent.isDone());
        remote.complete(null);
        CompletableFuture.allOf(first, second).get(3, TimeUnit.SECONDS);
        quiescent.get(3, TimeUnit.SECONDS);
        assertEquals(List.of("first-start", "application", "first-end", "second"), order);
    }

    @Test
    void actorJoinBarrierKeepsLaterActorPayloadBehindItsTerminal() throws Exception {
        ZLinkSerialExecutionQueue queue =
                new ZLinkSerialExecutionQueue(ZLinkExecutionLanePolicy.actorDelivery());
        CompletableFuture<Void> joinTerminal = new CompletableFuture<>();
        CompletableFuture<Void> started = new CompletableFuture<>();
        List<String> order = java.util.Collections.synchronizedList(new ArrayList<>());

        CompletableFuture<Void> join =
                queue.enqueueBarrierNext(
                                () -> {
                                    order.add("join");
                                    started.complete(null);
                                    return joinTerminal;
                                },
                                null)
                        .toCompletableFuture();
        started.get(3, TimeUnit.SECONDS);
        CompletableFuture<Void> payload =
                queue.enqueue(
                                () -> {
                                    order.add("payload");
                                    return CompletableFuture.completedFuture(null);
                                },
                                null)
                        .toCompletableFuture();
        assertFalse(payload.isDone());
        joinTerminal.complete(null);
        CompletableFuture.allOf(join, payload).get(3, TimeUnit.SECONDS);
        assertEquals(List.of("join", "payload"), order);
    }

    @Test
    void currentLifecycleTurnCapturesItsActorQueueSealHandle() throws Exception {
        ZLinkSerialExecutionQueue queue =
                new ZLinkSerialExecutionQueue(ZLinkExecutionLanePolicy.actorDelivery());
        queue.enqueueBarrierNext(
                        () -> {
                            var handle =
                                    ZLinkSerialExecutionQueue.captureCurrentActiveTurnSealHandle()
                                            .orElseThrow();
                            var seal =
                                    queue.trySealRelocation(handle)
                                            .toCompletableFuture()
                                            .join()
                                            .orElseThrow();
                            assertTrue(queue.abortRelocation(seal).toCompletableFuture().join());
                            return CompletableFuture.completedFuture(null);
                        },
                        null)
                .toCompletableFuture()
                .get(3, TimeUnit.SECONDS);
    }

    @Test
    void suspendedLifecycleContinuationYieldsBurstDebtToApplication() throws Exception {
        LinkedBlockingQueue<Runnable> ready = new LinkedBlockingQueue<>();
        ZLinkSerialExecutionQueue queue =
                new ZLinkSerialExecutionQueue(
                        ready::add, ZLinkExecutionLanePolicy.spot(), 1, Duration.ofSeconds(1));
        CompletableFuture<Void> remote = new CompletableFuture<>();
        List<String> order = new ArrayList<>();

        CompletableFuture<Void> close =
                queue.enqueueLifecycleBarrier(
                                () -> {
                                    order.add("lifecycle");
                                    return ZLinkSerialExecutionQueue.yieldCurrent(remote);
                                })
                        .toCompletableFuture();
        close.whenComplete((ignored, failure) -> order.add("continuation"));
        ready.poll(3, TimeUnit.SECONDS).run();
        CompletableFuture<Void> application =
                queue.enqueue(
                                () -> {
                                    order.add("application");
                                    return CompletableFuture.completedFuture(null);
                                },
                                null)
                        .toCompletableFuture();
        remote.complete(null);

        ready.poll(3, TimeUnit.SECONDS).run();
        application.get(3, TimeUnit.SECONDS);
        close.get(3, TimeUnit.SECONDS);
        assertEquals(List.of("lifecycle", "application", "continuation"), order);
    }

    @Test
    void unrelatedApplicationContinuationKeepsItsApplicationPriority() throws Exception {
        LinkedBlockingQueue<Runnable> ready = new LinkedBlockingQueue<>();
        ZLinkSerialExecutionQueue queue =
                new ZLinkSerialExecutionQueue(
                        ready::add, ZLinkExecutionLanePolicy.spot(), 1, Duration.ofSeconds(1));
        CompletableFuture<Void> applicationRemote = new CompletableFuture<>();
        CompletableFuture<Void> lifecycleRemote = new CompletableFuture<>();
        List<String> order = new ArrayList<>();

        CompletableFuture<Void> application =
                queue.enqueue(
                                () -> {
                                    order.add("application-start");
                                    return ZLinkSerialExecutionQueue.yieldCurrent(
                                            applicationRemote);
                                },
                                null)
                        .toCompletableFuture();
        application.whenComplete((ignored, failure) -> order.add("application-resume"));
        ready.poll(3, TimeUnit.SECONDS).run();
        CompletableFuture<Void> lifecycle =
                queue.enqueueLifecycleBarrier(
                                () -> {
                                    order.add("lifecycle-start");
                                    return ZLinkSerialExecutionQueue.yieldCurrent(lifecycleRemote);
                                })
                        .toCompletableFuture();
        lifecycle.whenComplete((ignored, failure) -> order.add("lifecycle-resume"));
        ready.poll(3, TimeUnit.SECONDS).run();
        // Both continuations are queued before the next application turn arrives. Enqueuing the
        // next turn first lets the drain pick it before the continuations exist.
        applicationRemote.complete(null);
        lifecycleRemote.complete(null);
        CompletableFuture<Void> nextApplication =
                queue.enqueue(
                                () -> {
                                    order.add("application-next");
                                    return CompletableFuture.completedFuture(null);
                                },
                                null)
                        .toCompletableFuture();

        ready.poll(3, TimeUnit.SECONDS).run();
        CompletableFuture.allOf(application, lifecycle, nextApplication).get(3, TimeUnit.SECONDS);
        assertEquals(
                List.of(
                        "application-start",
                        "lifecycle-start",
                        "application-resume",
                        "lifecycle-resume",
                        "application-next"),
                order);
    }

    @Test
    void lifecycleDrainWaitsForAcceptedApplicationContinuationOnly() throws Exception {
        ZLinkSerialExecutionQueue queue =
                new ZLinkSerialExecutionQueue(ZLinkExecutionLanePolicy.spot());
        CompletableFuture<Void> applicationRemote = new CompletableFuture<>();
        CompletableFuture<Void> applicationStarted = new CompletableFuture<>();
        List<String> order = new CopyOnWriteArrayList<>();

        CompletableFuture<Void> application =
                queue.enqueue(
                                () -> {
                                    applicationStarted.complete(null);
                                    return ZLinkSerialExecutionQueue.yieldCurrent(applicationRemote)
                                            .thenRun(() -> order.add("application-terminal"));
                                },
                                null)
                        .toCompletableFuture();
        applicationStarted.get(3, TimeUnit.SECONDS);
        CompletableFuture<Void> close =
                queue.enqueueLifecycleBarrier(
                                () ->
                                        ZLinkSerialExecutionQueue.yieldCurrent(
                                                        queue.awaitQuiescence(
                                                                ZLinkSerialExecutionQueue.Quiescence
                                                                        .APPLICATION))
                                                .thenRun(() -> order.add("close")))
                        .toCompletableFuture();
        CompletableFuture<Void> laterLifecycle =
                queue.enqueueLifecycleBarrier(
                                () -> {
                                    order.add("later-lifecycle");
                                    return CompletableFuture.completedFuture(null);
                                })
                        .toCompletableFuture();

        assertFalse(close.isDone());
        assertFalse(laterLifecycle.isDone());
        applicationRemote.complete(null);
        CompletableFuture.allOf(application, close, laterLifecycle).get(3, TimeUnit.SECONDS);
        assertEquals(List.of("application-terminal", "close", "later-lifecycle"), order);
    }

    @Test
    void quiescenceBarrierWaitsForEveryAcceptedTurn() throws Exception {
        ZLinkSerialExecutionQueue queue = new ZLinkSerialExecutionQueue();
        CompletableFuture<Void> active = new CompletableFuture<>();
        CompletableFuture<Void> started = new CompletableFuture<>();

        queue.enqueue(
                () -> {
                    started.complete(null);
                    return active;
                },
                null);
        CompletableFuture<Void> queued =
                queue.enqueue(() -> CompletableFuture.completedFuture(null), null)
                        .toCompletableFuture();

        started.get(3, TimeUnit.SECONDS);
        CompletableFuture<Void> barrier = queue.awaitQuiescence().toCompletableFuture();
        assertFalse(barrier.isDone());

        active.complete(null);
        queued.get(3, TimeUnit.SECONDS);
        barrier.get(3, TimeUnit.SECONDS);
    }

    @Test
    void queuedRelocationIntentCannotRacePastYieldRegistration() throws Exception {
        ZLinkSerialExecutionQueue queue = new ZLinkSerialExecutionQueue();
        CompletableFuture<Void> remote = new CompletableFuture<>();
        CompletableFuture<Boolean> sealed = new CompletableFuture<>();

        CompletableFuture<Void> dispatch =
                queue.enqueue(() -> ZLinkSerialExecutionQueue.yieldCurrent(remote), null)
                        .toCompletableFuture();
        queue.enqueue(
                () -> {
                    sealed.complete(
                            queue.trySealRelocation().toCompletableFuture().join().isPresent());
                    return CompletableFuture.completedFuture(null);
                },
                null);

        assertFalse(sealed.get(3, TimeUnit.SECONDS));
        remote.complete(null);
        dispatch.get(3, TimeUnit.SECONDS);
        queue.awaitQuiescence().toCompletableFuture().get(3, TimeUnit.SECONDS);
        assertTrue(queue.trySealRelocation().toCompletableFuture().join().isPresent());
    }

    @Test
    void publicCaptureCopiesBytesAndInternalCaptureKeepsTheWireRecord() throws Exception {
        var executor = new CountingExecutor();
        var queue = new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.generic());
        byte[] bytes = {1};
        var wire = ZLinkSerialExecutionQueueTestAccess.fixtureRecord(new byte[] {2});
        queue.enqueueRelocatable(
                bytes, () -> CompletableFuture.completedFuture(null), () -> {}, null);
        assertTrue(
                ZLinkSpotCloseCallAccess.tryEnqueueRelocatable(
                        queue, wire, () -> CompletableFuture.completedFuture(null)));
        bytes[0] = 9;

        var seal = queue.trySealRelocation().toCompletableFuture().join().orElseThrow();
        var captured = seal.captured();
        assertArrayEquals(new byte[] {1}, captured.getFirst().payload());
        captured.getLast().payload()[0] = 9;
        assertArrayEquals(new byte[] {2}, captured.getLast().payload());

        var internal =
                ZLinkSpotCloseCallAccess.relocationPreparationSeal(queue)
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        assertSame(wire, internal.captured().getLast().payload());
        assertTrue(queue.abortRelocation(seal).toCompletableFuture().join());
        executor.runUntil(queue.awaitQuiescence().toCompletableFuture());
    }

    @Test
    void relocationAbortRequiresTheExactSealReferenceAndGeneration() throws Exception {
        ZLinkSerialExecutionQueue queue = new ZLinkSerialExecutionQueue();
        ZLinkSerialExecutionQueue.RelocationSeal first =
                queue.trySealRelocation().toCompletableFuture().join().orElseThrow();
        var forged = new ZLinkSerialExecutionQueue.RelocationSeal(first.serial(), first.captured());

        assertFalse(queue.abortRelocation(forged).toCompletableFuture().join());
        assertTrue(queue.abortRelocation(first).toCompletableFuture().join());

        ZLinkSerialExecutionQueue.RelocationSeal second =
                queue.trySealRelocation().toCompletableFuture().join().orElseThrow();
        assertFalse(queue.abortRelocation(first).toCompletableFuture().join());
        assertTrue(queue.abortRelocation(second).toCompletableFuture().join());
    }

    @Test
    void sharedSpotBoundarySerializesMemberPublicationWithGateCheck() throws Exception {
        CountingExecutor executor = new CountingExecutor();
        ZLinkSerialExecutionQueue spot =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        ZLinkSerialExecutionQueue actor =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.actorDelivery());
        var gate = new ZLinkSerialExecutionQueue.SharedSpotGate(spot);
        actor.bindSharedSpotGate(gate);

        CompletableFuture<Void> spotYield = new CompletableFuture<>();
        CompletableFuture<Void> spotTurn =
                spot.enqueue(() -> ZLinkSerialExecutionQueue.yieldCurrent(spotYield), null)
                        .toCompletableFuture();
        executor.take().run();
        assertFalse(spotTurn.isDone());

        var reservation = gate.reserveBoundary(List.of(actor, spot)).toCompletableFuture();
        executor.runUntil(reservation);
        var boundaries = reservation.join();
        assertEquals(2, boundaries.size());
        while (!executor.pending.isEmpty()) {
            executor.take().run();
        }
        assertFalse(boundaries.get(actor).reached().toCompletableFuture().isDone());

        CountDownLatch published = new CountDownLatch(1);
        CountDownLatch gateChecked = new CountDownLatch(1);
        CompletableFuture<Boolean> protectedRead = new CompletableFuture<>();
        actor.publishedApplication =
                new ConcurrentLinkedDeque<>() {
                    @Override
                    public ZLinkSerialExecutionQueue.Entry peekFirst() {
                        if (Thread.currentThread().getName().equals("boundary-check")) {
                            protectedRead.complete(Thread.holdsLock(actor));
                        }
                        return super.peekFirst();
                    }

                    @Override
                    public boolean add(ZLinkSerialExecutionQueue.Entry entry) {
                        boolean added = super.add(entry);
                        published.countDown();
                        try {
                            gateChecked.await(200, TimeUnit.MILLISECONDS);
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                        }
                        return added;
                    }
                };

        CompletableFuture<Void> enqueued = new CompletableFuture<>();
        Thread producer =
                Thread.ofPlatform()
                        .daemon(true)
                        .start(
                                () -> {
                                    try {
                                        actor.enqueue(
                                                () -> CompletableFuture.completedFuture(null),
                                                null);
                                        enqueued.complete(null);
                                    } catch (Throwable failure) {
                                        enqueued.completeExceptionally(failure);
                                    }
                                });
        assertTrue(published.await(3, TimeUnit.SECONDS));

        spot.enqueue(() -> CompletableFuture.completedFuture(null), null);
        Runnable gateTask = executor.take();
        CompletableFuture<Void> gateDone = new CompletableFuture<>();
        Thread gateThread =
                Thread.ofPlatform()
                        .name("boundary-check")
                        .daemon(true)
                        .start(
                                () -> {
                                    try {
                                        gateTask.run();
                                        gateChecked.countDown();
                                        gateDone.complete(null);
                                    } catch (Throwable failure) {
                                        gateChecked.countDown();
                                        gateDone.completeExceptionally(failure);
                                    }
                                });

        enqueued.get(3, TimeUnit.SECONDS);
        gateDone.get(3, TimeUnit.SECONDS);
        producer.join(3000);
        gateThread.join(3000);

        assertTrue(protectedRead.get(3, TimeUnit.SECONDS));

        spotYield.complete(null);
        executor.runUntil(boundaries.get(actor).reached().toCompletableFuture());
        boundaries.values().forEach(ZLinkSerialExecutionQueue.RelocationBoundary::release);
        for (var boundary : boundaries.values()) {
            executor.runUntil(boundary.finished().toCompletableFuture());
        }
        executor.runUntil(spot.awaitQuiescence().toCompletableFuture());
        executor.runUntil(actor.awaitQuiescence().toCompletableFuture());
        actor.close();
        spot.close();
    }

    @Test
    void sharedSpotGateDrainsLifecycleWorkWhileApplicationExecutionIsPaused() throws Exception {
        class PauseOnApplicationStart
                implements ZLinkSpotCloseCallAccess.ExecutionPolicy, ZLinkExecutionAvailability {
            private volatile boolean paused = true;
            private volatile boolean pauseNextStart;

            @Override
            public void check(boolean application) {}

            @Override
            public void checkStarted(boolean application) {}

            @Override
            public ZLinkSpotCloseCallAccess.StartOutcome tryStart(boolean application) {
                if (application && (paused || pauseNextStart)) {
                    pauseNextStart = false;
                    paused = true;
                    return ZLinkSpotCloseCallAccess.StartOutcome.PAUSED;
                }
                return ZLinkSpotCloseCallAccess.StartOutcome.ALLOW;
            }

            @Override
            public boolean paused() {
                return paused;
            }

            @Override
            public void onResume(Runnable action) {}

            @Override
            public void lifecycleSettled() {}
        }

        CountingExecutor executor = new CountingExecutor();
        ZLinkSerialExecutionQueue spot =
                new ZLinkSerialExecutionQueue(
                        executor,
                        ZLinkExecutionLanePolicy.spot(),
                        1,
                        ZLinkSerialExecutionQueue.DEFAULT_OWNER_TIME_BUDGET);
        new ZLinkSerialExecutionQueue.SharedSpotGate(spot);
        var execution = new PauseOnApplicationStart();
        spot.executionPolicy(execution);

        // Stage the application turn in applicationPending while paused, leaving the gate idle.
        CompletableFuture<Void> application =
                spot.enqueue(() -> CompletableFuture.completedFuture(null), null)
                        .toCompletableFuture();
        executor.take().run();
        assertFalse(application.isDone());

        // Allow nextCandidate() to select the application turn after the first lifecycle burst,
        // then pause on tryStart() so restorePaused() runs with lifecycle2 still pending.
        execution.pauseNextStart = true;
        execution.paused = false;

        CompletableFuture<Void> lifecycle1 =
                spot.enqueueLifecycleAdmission(() -> CompletableFuture.completedFuture(null))
                        .toCompletableFuture();
        CompletableFuture<Void> lifecycle2 =
                spot.enqueueLifecycleAdmission(() -> CompletableFuture.completedFuture(null))
                        .toCompletableFuture();
        executor.runUntil(lifecycle2);
        assertTrue(lifecycle1.isDone(), "first lifecycle turn must complete");
        assertTrue(
                lifecycle2.isDone(),
                "waiting lifecycle turn must drain even when application execution pauses");
        assertFalse(application.isDone(), "paused application turn must remain pending");

        execution.paused = false;
        spot.resumePending();
        executor.runUntil(application);
        executor.runUntil(spot.awaitQuiescence().toCompletableFuture());
        spot.close();
    }

    private static ZLinkSerialExecutionQueue batchQueue(Executor executor, Duration budget) {
        return new ZLinkSerialExecutionQueue(
                executor,
                ZLinkExecutionLanePolicy.generic(),
                ZLinkSerialExecutionQueue.DEFAULT_LIFECYCLE_BURST_LIMIT,
                budget);
    }

    private static final class SharedFutureHandler {
        private final CompletionStage<String> reply;

        private SharedFutureHandler(CompletionStage<String> reply) {
            this.reply = reply;
        }

        public CompletionStage<String> handle() {
            return reply;
        }
    }

    private static final class CountingExecutor implements Executor {
        private final LinkedBlockingQueue<Runnable> pending = new LinkedBlockingQueue<>();
        private final AtomicInteger submissions = new AtomicInteger();

        @Override
        public void execute(Runnable command) {
            submissions.incrementAndGet();
            pending.add(command);
        }

        private Runnable take() throws InterruptedException {
            Runnable task = pending.poll(3, TimeUnit.SECONDS);
            assertTrue(task != null, "the configured executor must receive a drain task");
            return task;
        }

        private void runUntil(CompletableFuture<?> completion) throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (!completion.isDone()) {
                long remaining = deadline - System.nanoTime();
                assertTrue(remaining > 0, "the configured executor must finish the accepted work");
                Runnable task = pending.poll(remaining, TimeUnit.NANOSECONDS);
                assertTrue(task != null, "the configured executor must receive a drain task");
                task.run();
            }
        }
    }

    private static void waitForSize(List<String> values, int expected) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (values.size() < expected && System.nanoTime() < deadline) {
            Thread.sleep(1);
        }
        assertEquals(expected, values.size());
    }
}
