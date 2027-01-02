package systems.zlink.framework.runtime.actors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.execution.ZLinkSerialExecutionQueueTestAccess.fixtureRecord;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode;
import systems.zlink.framework.execution.ZLinkExecutionLanePolicy;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.relocation.ZLinkRelocationClosingRace;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;
import systems.zlink.framework.runtime.spots.ZLinkSpotSerialExecutor;
import systems.zlink.framework.runtime.spots.ZLinkSpotSerialExecutorTesting;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;

final class ZLinkActorDispatchSerialsTest {
    private enum ForwardResult {
        ACCEPTED,
        REJECTED,
        THROWS,
        ABSENT
    }

    @ParameterizedTest
    @CsvSource({
        "true,ACCEPTED", "true,REJECTED", "true,THROWS", "true,ABSENT",
        "false,ACCEPTED", "false,REJECTED", "false,THROWS", "false,ABSENT"
    })
    void candidateCutCombinesFollowResultBeforeCompletingAdmission(
            boolean lazy, ForwardResult result) {
        var target = actorTarget();
        var dispatches = dispatches(new AtomicReference<>(target));
        var turn = dispatches.prepareAsync("actor-1").toCompletableFuture().join();
        var queue = turn.activation().relocationLane();
        var seal = queue.trySealRelocation().toCompletableFuture().join().orElseThrow();
        queue.commitRelocation(seal).toCompletableFuture().join().orElseThrow();
        var calls = new AtomicInteger();
        var redirectFailure = new IllegalStateException("follow failed");
        ZLinkBackendActorReceived.RelocationRedirect redirect =
                result == ForwardResult.ABSENT
                        ? null
                        : (header, payload) -> {
                            calls.incrementAndGet();
                            assertEquals(11, payload.toByteArray()[0]);
                            if (result == ForwardResult.THROWS) throw redirectFailure;
                            return result == ForwardResult.ACCEPTED;
                        };
        try (var header = followHeader(redirect);
                var payload = Message.from(new byte[] {11})) {
            var admission = new CompletableFuture<Void>();
            var terminal =
                    candidate(
                            dispatches,
                            turn,
                            lazy,
                            admission,
                            header,
                            payload,
                            () -> {
                                throw new AssertionError("a cut candidate cannot execute");
                            });
            if (result == ForwardResult.ACCEPTED) {
                terminal.toCompletableFuture().join();
                admission.join();
            } else {
                var failure =
                        assertThrows(
                                        CompletionException.class,
                                        () -> terminal.toCompletableFuture().join())
                                .getCause();
                assertTrue(failure instanceof ZLinkSerialExecutionQueue.RelocatedOwnerException);
                assertSame(
                        failure,
                        assertThrows(CompletionException.class, admission::join).getCause());
                assertEquals(
                        result == ForwardResult.THROWS ? List.of(redirectFailure) : List.of(),
                        java.util.Arrays.asList(failure.getSuppressed()));
            }
            assertEquals(result == ForwardResult.ABSENT ? 0 : 1, calls.get());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void closingCandidateNeverCallsFollow(boolean lazy) {
        var dispatches = dispatches(new AtomicReference<>(actorTarget()));
        var turn = dispatches.prepareAsync("actor-1").toCompletableFuture().join();
        turn.activation().relocationLane().sealClosingAdmission();
        try (var header =
                        followHeader(
                                (h, p) -> {
                                    throw new AssertionError("Closing is not relocation");
                                });
                var payload = Message.from(new byte[] {11})) {
            var admission = new CompletableFuture<Void>();
            var terminal =
                    candidate(
                            dispatches,
                            turn,
                            lazy,
                            admission,
                            header,
                            payload,
                            () -> {
                                throw new AssertionError("Closing candidate cannot execute");
                            });
            var failure =
                    assertThrows(
                                    CompletionException.class,
                                    () -> terminal.toCompletableFuture().join())
                            .getCause();
            assertFalse(failure instanceof ZLinkSerialExecutionQueue.RelocatedOwnerException);
            assertSame(
                    failure, assertThrows(CompletionException.class, admission::join).getCause());
        }
    }

    @ParameterizedTest
    @CsvSource({"true,true", "true,false", "false,true", "false,false"})
    void acceptedCandidateDoesNotTurnHandlerFailureIntoAdmissionFailure(
            boolean lazy, boolean follow) {
        var dispatches = dispatches(new AtomicReference<>(actorTarget()));
        var turn = dispatches.prepareAsync("actor-1").toCompletableFuture().join();
        var handlerFailure = new IllegalArgumentException("handler failed inline");
        try (var header =
                        followHeader(
                                follow
                                        ? (h, p) -> {
                                            throw new AssertionError(
                                                    "handler failure cannot follow");
                                        }
                                        : null);
                var payload = Message.from(new byte[] {11})) {
            var admission = new CompletableFuture<Void>();
            var terminal =
                    candidate(
                            dispatches,
                            turn,
                            lazy,
                            admission,
                            header,
                            payload,
                            () -> CompletableFuture.failedFuture(handlerFailure));
            admission.join();
            assertSame(
                    handlerFailure,
                    assertThrows(
                                    CompletionException.class,
                                    () -> terminal.toCompletableFuture().join())
                            .getCause());
            admission.join();
        }
    }

    @Test
    void ordinarySpotLazyRejectionStillCompletesAdmission() {
        var queue = new ZLinkSerialExecutionQueue(Runnable::run, ZLinkExecutionLanePolicy.spot());
        queue.sealClosingAdmission();
        var admission = new CompletableFuture<Void>();
        var terminal =
                ZLinkSpotCloseCallAccess.enqueueRelocatableLazyRecord(
                        queue,
                        () -> fixtureRecord(new byte[] {1}),
                        1,
                        () -> {
                            throw new AssertionError("rejected Spot cannot execute");
                        },
                        () -> {},
                        admission);
        var failure =
                assertThrows(CompletionException.class, () -> terminal.toCompletableFuture().join())
                        .getCause();
        assertSame(failure, assertThrows(CompletionException.class, admission::join).getCause());
    }

    @Test
    void lifecycleFailureStillCompletesAdmission() {
        var target = actorTarget();
        var failure = new IllegalStateException("lifecycle failed");
        var admission = new CompletableFuture<Void>();
        var terminal =
                target.executeActorLifecycleNext(
                        "actor-1", () -> CompletableFuture.failedFuture(failure), admission);
        assertSame(
                failure,
                assertThrows(CompletionException.class, () -> terminal.toCompletableFuture().join())
                        .getCause());
        admission.join();
        var queue = target.claimActorQueue("actor-1").toCompletableFuture().join().relocationLane();
        queue.awaitQuiescence().toCompletableFuture().join();
        var seal = queue.trySealRelocation().toCompletableFuture().join().orElseThrow();
        queue.commitRelocation(seal).toCompletableFuture().join().orElseThrow();
        var rejectedAdmission = new CompletableFuture<Void>();
        var rejected =
                target.executeActorLifecycleNext(
                        "actor-1",
                        () -> {
                            throw new AssertionError("relocated lifecycle cannot run");
                        },
                        rejectedAdmission);
        var rejection =
                assertThrows(CompletionException.class, () -> rejected.toCompletableFuture().join())
                        .getCause();
        assertTrue(rejection instanceof ZLinkSerialExecutionQueue.RelocatedOwnerException);
        assertSame(
                rejection,
                assertThrows(CompletionException.class, rejectedAdmission::join).getCause());
    }

    private static CompletionStage<Void> candidate(
            ZLinkActorDispatchSerials dispatches,
            ZLinkActorDispatchTarget.QueuedTurn turn,
            boolean lazy,
            CompletableFuture<Void> admission,
            ZLinkBackendActorReceived header,
            Message payload,
            java.util.function.Supplier<CompletionStage<Void>> operation) {
        return lazy
                ? dispatches.enqueueLazyRecord(
                        turn,
                        () -> fixtureRecord(new byte[] {1}),
                        1,
                        operation,
                        () -> {},
                        admission,
                        header,
                        payload)
                : dispatches.enqueue(turn, operation, () -> {}, admission, header, payload);
    }

    private static ZLinkBackendActorReceived followHeader(
            ZLinkBackendActorReceived.RelocationRedirect redirect) {
        var node = RoutingId.from("source");
        return ZLinkBackendActorReceived.lazyJournal(
                new ZLinkBackendActorRef(node, "actor-1", 1),
                node,
                null,
                java.util.Optional.empty(),
                0,
                0,
                Message.from(new byte[] {1}),
                false,
                () -> fixtureRecord(new byte[] {1}),
                "application/json",
                () -> {},
                redirect);
    }

    @Test
    void failedLogicalRetirementStillObservesFailedDisposalOnce() {
        ZLinkActorDispatchSerials dispatches = dispatches(new AtomicReference<>(actorTarget()));
        dispatches.prepareAsync("actor-1").toCompletableFuture().join();
        AtomicInteger reports = new AtomicInteger();
        var logicalFailure = new IllegalStateException("logical retirement failed");
        var disposalFailure = new IllegalStateException("scope disposal failed");
        var registration =
                dispatches
                        .registerTeardown(
                                "actor-1",
                                () -> CompletableFuture.failedFuture(logicalFailure),
                                () -> CompletableFuture.failedFuture(disposalFailure))
                        .thenCompose(
                                terminal ->
                                        terminal.whenComplete(
                                                (ignored, failure) -> reports.incrementAndGet()));
        var failure =
                assertThrows(
                        CompletionException.class, () -> registration.toCompletableFuture().join());
        assertSame(logicalFailure, failure.getCause());
        assertEquals(
                List.of(disposalFailure), java.util.Arrays.asList(logicalFailure.getSuppressed()));
        assertEquals(
                1,
                reports.get(),
                "failed disposal must be observed even when logical retirement fails");
    }

    @Test
    void lateHostCloseAfterRelocationRetirementDoesNotResolveAnAbsentActor() {
        var owner = actorTarget();
        var incarnation = new Object();
        var snapshot =
                new AtomicReference<>(
                        new ZLinkActorDispatchTarget.ActivationSnapshot(owner, incarnation));
        var dispatches =
                new ZLinkActorDispatchSerials(
                        new Object(),
                        Runnable::run,
                        actorId -> CompletableFuture.completedFuture(snapshot.get()));
        dispatches.prepareAsync("actor-1").toCompletableFuture().join();
        var disposed = new AtomicInteger();
        dispatches
                .registerTeardown(
                        "actor-1",
                        () -> {
                            snapshot.set(null);
                            return CompletableFuture.completedFuture(null);
                        },
                        () -> {
                            disposed.incrementAndGet();
                            return CompletableFuture.completedFuture(null);
                        })
                .thenCompose(terminal -> terminal)
                .toCompletableFuture()
                .join();

        dispatches
                .beginTeardown(
                        "actor-1",
                        incarnation,
                        () -> {
                            disposed.incrementAndGet();
                            return CompletableFuture.completedFuture(null);
                        })
                .toCompletableFuture()
                .join();
        assertEquals(1, disposed.get());
        var rejected = dispatches.prepareAsync("actor-1").toCompletableFuture();
        assertThrows(CompletionException.class, rejected::join);
    }

    @Test
    void teardownJoinsTheReservedIncarnationWhileTargetResolutionWaits() {
        var incarnation = new Object();
        var resolution = new CompletableFuture<ZLinkActorDispatchTarget.ActivationSnapshot>();
        var lookups = new AtomicInteger();
        var dispatches =
                new ZLinkActorDispatchSerials(
                        new Object(),
                        Runnable::run,
                        actorId -> {
                            lookups.incrementAndGet();
                            return resolution;
                        });
        var cleanup = new AtomicInteger();
        java.util.function.Supplier<CompletionStage<Void>> dispose =
                () -> {
                    cleanup.incrementAndGet();
                    return CompletableFuture.completedFuture(null);
                };
        var first = dispatches.beginTeardown("actor-1", incarnation, dispose).toCompletableFuture();
        var second =
                dispatches.beginTeardown("actor-1", incarnation, dispose).toCompletableFuture();
        assertFalse(first.isDone());
        assertFalse(second.isDone());
        var replacement =
                dispatches.beginTeardown("actor-1", new Object(), dispose).toCompletableFuture();
        assertEquals(
                systems.zlink.framework.errors.ZLinkFrameworkErrorKind.INVALID_OPERATION,
                ((systems.zlink.framework.errors.ZLinkFrameworkException)
                                assertThrows(CompletionException.class, replacement::join)
                                        .getCause())
                        .kind());
        resolution.complete(
                new ZLinkActorDispatchTarget.ActivationSnapshot(actorTarget(), incarnation));
        first.join();
        second.join();
        assertEquals(1, lookups.get());
        assertEquals(1, cleanup.get());
    }

    @Test
    void staleTeardownCannotClaimTheReplacementIncarnation() {
        var incarnation = new Object();
        var target = actorTarget();
        var replacement = new Object();
        var dispatches =
                new ZLinkActorDispatchSerials(
                        new Object(),
                        Runnable::run,
                        actorId ->
                                CompletableFuture.completedFuture(
                                        new ZLinkActorDispatchTarget.ActivationSnapshot(
                                                target, replacement)));
        var closed = new AtomicInteger();
        var terminal =
                dispatches
                        .beginTeardown(
                                "actor-1",
                                incarnation,
                                () -> {
                                    closed.incrementAndGet();
                                    return CompletableFuture.completedFuture(null);
                                })
                        .toCompletableFuture();
        assertEquals(
                systems.zlink.framework.errors.ZLinkFrameworkErrorKind.INVALID_OPERATION,
                ((systems.zlink.framework.errors.ZLinkFrameworkException)
                                assertThrows(CompletionException.class, terminal::join).getCause())
                        .kind());
        assertEquals(0, closed.get());
        var turn = dispatches.prepareAsync("actor-1").toCompletableFuture().join();
        assertSame(replacement, turn.incarnation());
        dispatches
                .enqueue(turn, () -> CompletableFuture.completedFuture(null))
                .toCompletableFuture()
                .join();
    }

    @Test
    void idleSourceRegistersTeardownBeforeLogicalRetirementAndDisposesAfterIt() {
        ZLinkActorDispatchSerials dispatches = dispatches(new AtomicReference<>(actorTarget()));
        dispatches.prepareAsync("actor-1").toCompletableFuture().join();
        CompletableFuture<Void> logicalRetirement = new CompletableFuture<>();
        AtomicInteger disposed = new AtomicInteger();
        var registration =
                dispatches
                        .registerTeardown(
                                "actor-1",
                                () -> logicalRetirement,
                                () -> {
                                    disposed.incrementAndGet();
                                    return CompletableFuture.completedFuture(null);
                                })
                        .toCompletableFuture();
        var terminal = dispatches.awaitTeardown("actor-1").toCompletableFuture();
        try {
            assertFalse(registration.isDone());
            assertFalse(terminal.isDone());
            assertEquals(
                    0,
                    disposed.get(),
                    "disposal must follow bounded logical retirement even on an idle activation");
        } finally {
            logicalRetirement.complete(null);
            registration.join().toCompletableFuture().join();
            terminal.join();
        }
        assertEquals(1, disposed.get());
    }

    @Test
    void relocationLaneUsesCapturedActivationAfterQueueRemoval() {
        ZLinkActorDispatchTarget owner = actorTarget();
        ZLinkActorDispatchSerials dispatches = dispatches(new AtomicReference<>(owner));
        var claim = dispatches.prepareAsync("actor-1").toCompletableFuture().join();
        owner.removeActorQueueAsync("actor-1", claim.activation()).toCompletableFuture().join();
        var recreated = owner.claimActorQueue("actor-1").toCompletableFuture().join();
        assertNotSame(claim.activation().relocationLane(), recreated.relocationLane());
        assertSame(
                claim.activation().relocationLane(),
                dispatches.relocationLaneAsync("actor-1").toCompletableFuture().join());
    }

    @Test
    void teardownRetargetDoesNotCreateUnusedTargetQueue() throws Exception {
        ZLinkActorDispatchTarget source = actorTarget();
        ZLinkStateLane targetState = new ZLinkStateLane();
        ZLinkActorDispatchTarget target = actorTarget(targetState);
        AtomicReference<ZLinkActorDispatchTarget> owner = new AtomicReference<>(source);
        ZLinkActorDispatchSerials dispatches = dispatches(owner);
        dispatches.prepareAsync("actor-1").toCompletableFuture().join();
        CompletableFuture<Void> cleanup = new CompletableFuture<>();
        CompletableFuture<Void> cleanupEntered = new CompletableFuture<>();
        var teardown =
                dispatches.beginTeardown(
                        "actor-1",
                        () -> {
                            cleanupEntered.complete(null);
                            return cleanup;
                        });
        cleanupEntered.join();
        owner.set(target);
        var claim = dispatches.prepareAsync("actor-1").toCompletableFuture().join();
        assertSame(source, claim.target());
        try {
            assertTrue(
                    targetState
                            .runNowOrQueue(
                                    () ->
                                            systems.zlink.framework.runtime.spots
                                                    .ZLinkSpotRuntimeTestAccess.actorQueuesEmpty(
                                                    (ZLinkSpotSerialExecutor) target))
                            .toCompletableFuture()
                            .join());
        } finally {
            cleanup.complete(null);
            teardown.toCompletableFuture().join();
        }
    }

    @Test
    void retiredClaimCannotEnterRecreatedActivation() {
        ZLinkActorDispatchTarget owner = actorTarget();
        ZLinkActorDispatchSerials dispatches = dispatches(new AtomicReference<>(owner));
        var retired = dispatches.prepareAsync("actor-1").toCompletableFuture().join();
        dispatches
                .beginTeardown("actor-1", () -> CompletableFuture.completedFuture(null))
                .toCompletableFuture()
                .join();
        var recreated = dispatches.prepareAsync("actor-1").toCompletableFuture().join();
        AtomicInteger calls = new AtomicInteger();
        var stale =
                dispatches.enqueue(
                        retired,
                        () -> {
                            calls.incrementAndGet();
                            return CompletableFuture.completedFuture(null);
                        });
        assertThrows(CompletionException.class, () -> stale.toCompletableFuture().join());
        assertEquals(0, calls.get());
        dispatches
                .enqueue(
                        recreated,
                        () -> {
                            calls.incrementAndGet();
                            return CompletableFuture.completedFuture(null);
                        })
                .toCompletableFuture()
                .join();
        assertEquals(1, calls.get());
    }

    @Test
    void prepareAsyncDoesNotBlockWhenMetadataOwnerIsBusy() throws Exception {
        ZLinkStateLane lane = new ZLinkStateLane();
        ZLinkActorDispatchSerials dispatches =
                new ZLinkActorDispatchSerials(
                        ZLinkDeferredActorJoinScope.legacyRuntimeScope(), null, null, lane);
        lane.runAsync(
                        () -> {
                            assertTrue(
                                    dispatches
                                            .prepareAsync("owner-reentry")
                                            .toCompletableFuture()
                                            .isCompletedExceptionally());
                            return null;
                        })
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
        CompletableFuture<Void> entered = new CompletableFuture<>();
        CompletableFuture<Void> release = new CompletableFuture<>();
        lane.runAsync(
                () -> {
                    entered.complete(null);
                    release.join();
                    return null;
                });
        entered.join();
        try {
            var prepared = dispatches.prepareAsync("actor-1");
            assertFalse(prepared.toCompletableFuture().isDone());
            release.complete(null);
            assertEquals("actor-1", prepared.toCompletableFuture().join().actorId());
        } finally {
            release.complete(null);
        }
    }

    @Test
    void preparedClaimKeepsItsQueueOwnerAfterRetarget() {
        ZLinkActorDispatchTarget source = actorTarget();
        ZLinkActorDispatchTarget target = actorTarget();
        AtomicReference<ZLinkActorDispatchTarget> owner = new AtomicReference<>(source);
        ZLinkActorDispatchSerials dispatches = dispatches(owner);
        var claim = dispatches.prepareAsync("actor-1").toCompletableFuture().join();
        owner.set(target);
        dispatches.prepareAsync("actor-1").toCompletableFuture().join();
        CompletableFuture<Void> held = new CompletableFuture<>();
        var submitted = dispatches.enqueue(claim, () -> held);
        assertSame(source, claim.target());
        assertFalse(source.awaitActorQuiescence("actor-1").toCompletableFuture().isDone());
        assertTrue(target.awaitActorQuiescence("actor-1").toCompletableFuture().isDone());
        held.complete(null);
        submitted.toCompletableFuture().join();
    }

    @Test
    void teardownResolvesRetargetedIncarnationAfterSourceSpotCloses() throws Exception {
        var source = (ZLinkSpotSerialExecutor) actorTarget();
        var target = (ZLinkSpotSerialExecutor) actorTarget();
        var owner = new AtomicReference<ZLinkActorDispatchTarget>(source);
        var dispatches = dispatches(owner);
        try {
            var sourceClaim =
                    dispatches
                            .prepareAsync("actor-1")
                            .toCompletableFuture()
                            .get(3, TimeUnit.SECONDS);
            dispatches
                    .enqueue(sourceClaim, () -> CompletableFuture.completedFuture(null))
                    .toCompletableFuture()
                    .get(3, TimeUnit.SECONDS);
            owner.set(target);
            closeSpotExecutor(source);
            var targetActivation =
                    target.claimActorQueue("actor-1")
                            .toCompletableFuture()
                            .get(3, TimeUnit.SECONDS);
            var cleanupOnTarget = new AtomicReference<Boolean>();

            dispatches
                    .beginTeardown(
                            "actor-1",
                            () -> {
                                cleanupOnTarget.set(targetActivation.isCurrent());
                                return CompletableFuture.completedFuture(null);
                            })
                    .toCompletableFuture()
                    .get(3, TimeUnit.SECONDS);

            assertEquals(Boolean.TRUE, cleanupOnTarget.get());
            assertNotSame(
                    targetActivation,
                    target.claimActorQueue("actor-1")
                            .toCompletableFuture()
                            .get(3, TimeUnit.SECONDS));
        } finally {
            closeSpotExecutor(source);
            closeSpotExecutor(target);
        }
    }

    @Test
    void teardownAfterRetargetWaitsForAcceptedSourceTurnsBeforeTargetCleanup() throws Exception {
        var source = (ZLinkSpotSerialExecutor) actorTarget();
        var target = (ZLinkSpotSerialExecutor) actorTarget();
        var owner = new AtomicReference<ZLinkActorDispatchTarget>(source);
        var dispatches = dispatches(owner);
        var release = new CompletableFuture<Void>();
        try {
            var sourceClaim =
                    dispatches
                            .prepareAsync("actor-1")
                            .toCompletableFuture()
                            .get(3, TimeUnit.SECONDS);
            var active = dispatches.enqueue(sourceClaim, () -> release);
            var acceptedCount = new AtomicInteger();
            var accepted =
                    dispatches.enqueue(
                            sourceClaim,
                            () -> {
                                acceptedCount.incrementAndGet();
                                return CompletableFuture.completedFuture(null);
                            });
            owner.set(target);
            var targetActivation =
                    target.claimActorQueue("actor-1")
                            .toCompletableFuture()
                            .get(3, TimeUnit.SECONDS);
            var cleanupCount = new AtomicInteger();
            var cleanupOnTarget = new AtomicReference<Boolean>();
            var acceptedCountAtCleanup = new AtomicInteger(-1);
            var teardown =
                    dispatches
                            .registerTeardown(
                                    "actor-1",
                                    () -> CompletableFuture.completedFuture(null),
                                    () -> {
                                        acceptedCountAtCleanup.set(acceptedCount.get());
                                        cleanupOnTarget.set(targetActivation.isCurrent());
                                        cleanupCount.incrementAndGet();
                                        return CompletableFuture.completedFuture(null);
                                    })
                            .toCompletableFuture()
                            .get(3, TimeUnit.SECONDS);
            targetActivation
                    .executeLifecycle(() -> CompletableFuture.completedFuture(null))
                    .toCompletableFuture()
                    .get(3, TimeUnit.SECONDS);

            assertFalse(teardown.toCompletableFuture().isDone());
            assertEquals(0, acceptedCount.get());
            assertEquals(0, cleanupCount.get());
            release.complete(null);
            CompletableFuture.allOf(
                            active.toCompletableFuture(),
                            accepted.toCompletableFuture(),
                            teardown.toCompletableFuture())
                    .get(3, TimeUnit.SECONDS);
            assertEquals(1, acceptedCount.get());
            assertEquals(1, acceptedCountAtCleanup.get());
            assertEquals(1, cleanupCount.get());
            assertEquals(Boolean.TRUE, cleanupOnTarget.get());
        } finally {
            release.complete(null);
            closeSpotExecutor(source);
            closeSpotExecutor(target);
        }
    }

    @Test
    void teardownStartedInsideRetargetedSourceTurnDoesNotWaitForItself() throws Exception {
        var source = (ZLinkSpotSerialExecutor) actorTarget();
        var target = (ZLinkSpotSerialExecutor) actorTarget();
        var owner = new AtomicReference<ZLinkActorDispatchTarget>(source);
        var dispatches = dispatches(owner);
        try {
            var targetActivation =
                    target.claimActorQueue("actor-1")
                            .toCompletableFuture()
                            .get(3, TimeUnit.SECONDS);
            var cleanupCount = new AtomicInteger();
            var cleanupOnTarget = new AtomicReference<Boolean>();
            var sourceClaim =
                    dispatches
                            .prepareAsync("actor-1")
                            .toCompletableFuture()
                            .get(3, TimeUnit.SECONDS);
            var active =
                    dispatches.enqueue(
                            sourceClaim,
                            () -> {
                                owner.set(target);
                                return dispatches.beginTeardown(
                                        "actor-1",
                                        () -> {
                                            cleanupOnTarget.set(targetActivation.isCurrent());
                                            cleanupCount.incrementAndGet();
                                            return CompletableFuture.completedFuture(null);
                                        });
                            });

            active.toCompletableFuture().get(3, TimeUnit.SECONDS);
            dispatches.awaitTeardown("actor-1").toCompletableFuture().get(3, TimeUnit.SECONDS);
            assertEquals(1, cleanupCount.get());
            assertEquals(Boolean.TRUE, cleanupOnTarget.get());
        } finally {
            closeSpotExecutor(source);
            closeSpotExecutor(target);
        }
    }

    @Test
    void teardownAfterRetargetRejectsLateSubmissionThroughSourceClaim() throws Exception {
        var source = (ZLinkSpotSerialExecutor) actorTarget();
        var target = (ZLinkSpotSerialExecutor) actorTarget();
        var owner = new AtomicReference<ZLinkActorDispatchTarget>(source);
        var dispatches = dispatches(owner);
        var cleanupRelease = new CompletableFuture<Void>();
        try {
            var sourceClaim =
                    dispatches
                            .prepareAsync("actor-1")
                            .toCompletableFuture()
                            .get(3, TimeUnit.SECONDS);
            owner.set(target);
            var cleanupEntered = new CompletableFuture<Void>();
            var teardown =
                    dispatches.beginTeardown(
                            "actor-1",
                            () -> {
                                cleanupEntered.complete(null);
                                return cleanupRelease;
                            });
            try {
                cleanupEntered.get(3, TimeUnit.SECONDS);
                var lateCalls = new AtomicInteger();
                var late =
                        dispatches.enqueue(
                                sourceClaim,
                                () -> {
                                    lateCalls.incrementAndGet();
                                    return CompletableFuture.completedFuture(null);
                                });
                var failure =
                        assertThrows(
                                CompletionException.class, () -> late.toCompletableFuture().join());
                assertEquals(
                        systems.zlink.framework.errors.ZLinkFrameworkErrorKind.REJECTED,
                        ((systems.zlink.framework.errors.ZLinkFrameworkException)
                                        failure.getCause())
                                .kind());
                assertEquals(0, lateCalls.get());
                assertFalse(teardown.toCompletableFuture().isDone());
            } finally {
                cleanupRelease.complete(null);
                teardown.toCompletableFuture().get(3, TimeUnit.SECONDS);
            }
        } finally {
            cleanupRelease.complete(null);
            closeSpotExecutor(source);
            closeSpotExecutor(target);
        }
    }

    @Test
    void retargetTeardownRetiresSourceActivationBeforeActorIdIsReused() throws Exception {
        var source = (ZLinkSpotSerialExecutor) actorTarget();
        var target = (ZLinkSpotSerialExecutor) actorTarget();
        var owner = new AtomicReference<ZLinkActorDispatchTarget>(source);
        var dispatches = dispatches(owner);
        try {
            var old =
                    dispatches
                            .prepareAsync("actor-1")
                            .toCompletableFuture()
                            .get(3, TimeUnit.SECONDS);
            owner.set(target);
            dispatches
                    .beginTeardown("actor-1", () -> CompletableFuture.completedFuture(null))
                    .toCompletableFuture()
                    .get(3, TimeUnit.SECONDS);

            var recreated =
                    source.claimActorQueue("actor-1")
                            .toCompletableFuture()
                            .get(3, TimeUnit.SECONDS);
            assertNotSame(old.activation(), recreated);
            var calls = new AtomicInteger();
            recreated
                    .executeActor(
                            () -> {
                                calls.incrementAndGet();
                                return CompletableFuture.completedFuture(null);
                            },
                            null)
                    .toCompletableFuture()
                    .get(3, TimeUnit.SECONDS);
            assertEquals(1, calls.get());
        } finally {
            closeSpotExecutor(source);
            closeSpotExecutor(target);
        }
    }

    @Test
    void closedSpotAllowsIdentityRemovalButRejectsNewActorQueueClaims() throws Exception {
        var spot = (ZLinkSpotSerialExecutor) actorTarget();
        try {
            var activation =
                    spot.claimActorQueue("actor-1").toCompletableFuture().get(3, TimeUnit.SECONDS);
            closeSpotExecutor(spot);
            spot.removeActorQueueAsync("actor-1", activation)
                    .toCompletableFuture()
                    .get(3, TimeUnit.SECONDS);
            var failure =
                    assertThrows(
                            RuntimeException.class,
                            () -> spot.claimActorQueue("actor-1").toCompletableFuture().join());
            var cause = failure instanceof CompletionException ? failure.getCause() : failure;
            assertTrue(cause instanceof IllegalStateException);
        } finally {
            closeSpotExecutor(spot);
        }
    }

    @Test
    void identityRemovalDuringSpotCloseWaitsForCloseCompletion() throws Exception {
        ZLinkStateLane lane = new ZLinkStateLane();
        var spot = (ZLinkSpotSerialExecutor) actorTarget(lane);
        var release = new CompletableFuture<Void>();
        try {
            var activation =
                    spot.claimActorQueue("actor-1").toCompletableFuture().get(3, TimeUnit.SECONDS);
            var entered = new CompletableFuture<Void>();
            var held =
                    lane.runAsync(
                            () -> {
                                entered.complete(null);
                                release.join();
                                return null;
                            });
            entered.get(3, TimeUnit.SECONDS);
            var closing = closeSpotExecutorAsync(spot);
            var removed = spot.removeActorQueueAsync("actor-1", activation);
            assertFalse(closing.toCompletableFuture().isDone());
            assertFalse(removed.toCompletableFuture().isDone());

            release.complete(null);
            CompletableFuture.allOf(
                            held.toCompletableFuture(),
                            closing.toCompletableFuture(),
                            removed.toCompletableFuture())
                    .get(3, TimeUnit.SECONDS);
        } finally {
            release.complete(null);
            closeSpotExecutor(spot);
        }
    }

    @Test
    void teardownRetargetUsesTheSealedActivationQueue() {
        ZLinkActorDispatchTarget source = actorTarget();
        ZLinkActorDispatchTarget target = actorTarget();
        AtomicReference<ZLinkActorDispatchTarget> owner = new AtomicReference<>(source);
        ZLinkActorDispatchSerials dispatches = dispatches(owner);
        dispatches.prepareAsync("actor-1").toCompletableFuture().join();
        CompletableFuture<Void> cleanupEntered = new CompletableFuture<>();
        CompletableFuture<Void> cleanup = new CompletableFuture<>();
        var teardown =
                dispatches.beginTeardown(
                        "actor-1",
                        () -> {
                            cleanupEntered.complete(null);
                            return cleanup;
                        });
        cleanupEntered.join();
        try {
            owner.set(target);
            // spec/server/01-execution/02-handler-turn-and-execution-gate.ko.md:81:
            // Actor queue owns payload admission; prepare only captures that queue.
            // spec/server/00-foundation/06-framework-api.ko.md:926: admission seal -> Rejected.
            var claim = dispatches.prepareAsync("actor-1").toCompletableFuture().join();
            assertSame(source, claim.target());
            var submitted =
                    dispatches.enqueue(claim, () -> CompletableFuture.completedFuture(null));
            CompletionException failure =
                    assertThrows(
                            CompletionException.class,
                            () -> submitted.toCompletableFuture().join());
            assertEquals(
                    systems.zlink.framework.errors.ZLinkFrameworkErrorKind.REJECTED,
                    ((systems.zlink.framework.errors.ZLinkFrameworkException) failure.getCause())
                            .kind());
            assertTrue(target.awaitActorQuiescence("actor-1").toCompletableFuture().isDone());
        } finally {
            cleanup.complete(null);
            teardown.toCompletableFuture().join();
        }
    }

    @Test
    void retargetRetainsTheLifecycleBarrierClaim() {
        ZLinkActorDispatchTarget source = actorTarget();
        ZLinkActorDispatchTarget target = actorTarget();
        AtomicReference<ZLinkActorDispatchTarget> owner = new AtomicReference<>(source);
        ZLinkActorDispatchSerials dispatches = dispatches(owner);
        dispatches.prepareAsync("actor-1").toCompletableFuture().join();
        CompletableFuture<Void> entered = new CompletableFuture<>();
        CompletableFuture<Void> lifecycle = new CompletableFuture<>();
        var barrier =
                dispatches.enqueueBarrier(
                        "actor-1",
                        () -> {
                            entered.complete(null);
                            return lifecycle;
                        });
        entered.join();
        owner.set(target);
        AtomicInteger handlers = new AtomicInteger();
        var claim = dispatches.prepareAsync("actor-1").toCompletableFuture().join();
        var submitted =
                dispatches.enqueue(
                        claim,
                        () -> {
                            handlers.incrementAndGet();
                            return CompletableFuture.completedFuture(null);
                        });
        assertFalse(submitted.toCompletableFuture().isDone());
        assertEquals(0, handlers.get());
        lifecycle.complete(null);
        barrier.toCompletableFuture().join();
        submitted.toCompletableFuture().join();
        assertEquals(1, handlers.get());
    }

    @Test
    void retainedCommitWaitsForBusySpotOwnerWithoutBlockingCaller() throws Exception {
        ZLinkStateLane lane = new ZLinkStateLane();
        ZLinkSpotSerialExecutor spot = (ZLinkSpotSerialExecutor) actorTarget(lane);
        AtomicReference<ZLinkActorDispatchTarget> owner = new AtomicReference<>(spot);
        ZLinkActorDispatchSerials dispatches = dispatches(owner);
        var seal =
                spot.trySealActorRelocation("actor-1").toCompletableFuture().join().orElseThrow();
        CompletableFuture<Void> entered = new CompletableFuture<>();
        CompletableFuture<Void> release = new CompletableFuture<>();
        assertTrue(
                lane.tryPost(
                        () -> {
                            entered.complete(null);
                            return release;
                        }));
        entered.join();
        try {
            var retained = dispatches.retainCommitAsync("actor-1", seal).toCompletableFuture();
            assertFalse(retained.isDone());
            release.complete(null);
            var commit = retained.join().orElseThrow();
            systems.zlink.framework.runtime.internal.relocation.ZLinkRetainedSerialQueueCommit.Cut
                    cut;
            do {
                cut = commit.cut().toCompletableFuture().join();
            } while (!commit.tryEstablishAndFinishCapture(cut).toCompletableFuture().join());
            commit.complete();
        } finally {
            release.complete(null);
        }
    }

    @Test
    void teardownRemovalFailureCompletesTerminalExceptionally() {
        ZLinkActorDispatchTarget spot = actorTarget();
        IllegalStateException removalFailure = new IllegalStateException("remove failed");
        ZLinkActorDispatchTarget failing =
                (ZLinkActorDispatchTarget)
                        Proxy.newProxyInstance(
                                ZLinkActorDispatchTarget.class.getClassLoader(),
                                new Class<?>[] {ZLinkActorDispatchTarget.class},
                                (proxy, method, args) ->
                                        method.getName().equals("removeActorQueueAsync")
                                                ? CompletableFuture.failedFuture(removalFailure)
                                                : method.invoke(spot, args));
        ZLinkActorDispatchSerials dispatches = dispatches(new AtomicReference<>(failing));
        CompletionStage<Void> teardown =
                dispatches.beginTeardown("actor-1", () -> CompletableFuture.completedFuture(null));
        CompletionException terminal =
                assertThrows(
                        CompletionException.class, () -> teardown.toCompletableFuture().join());
        assertSame(removalFailure, terminal.getCause());
    }

    @Test
    void teardownKeepsAdmissionClosedUntilSpotRemovalFinishes() {
        ZLinkActorDispatchTarget spot = actorTarget();
        CompletableFuture<Void> removeEntered = new CompletableFuture<>();
        CompletableFuture<Void> removal = new CompletableFuture<>();
        ZLinkActorDispatchTarget delayed =
                (ZLinkActorDispatchTarget)
                        Proxy.newProxyInstance(
                                ZLinkActorDispatchTarget.class.getClassLoader(),
                                new Class<?>[] {ZLinkActorDispatchTarget.class},
                                (proxy, method, args) -> {
                                    if (method.getName().equals("removeActorQueueAsync")) {
                                        removeEntered.complete(null);
                                        return removal;
                                    }
                                    return method.invoke(spot, args);
                                });
        ZLinkActorDispatchSerials dispatches = dispatches(new AtomicReference<>(delayed));
        CompletionStage<Void> teardown =
                dispatches.beginTeardown("actor-1", () -> CompletableFuture.completedFuture(null));
        removeEntered.join();
        try {
            assertFalse(teardown.toCompletableFuture().isDone());
            // spec/server/01-execution/02-handler-turn-and-execution-gate.ko.md:81:
            // The sealed Actor queue rejects admission when enqueue is attempted.
            // spec/server/00-foundation/06-framework-api.ko.md:926: admission seal -> Rejected.
            var rejected =
                    dispatches.enqueue(
                            dispatches.prepareAsync("actor-1").toCompletableFuture().join(),
                            () -> CompletableFuture.completedFuture(null));
            CompletionException rejection =
                    assertThrows(
                            CompletionException.class, () -> rejected.toCompletableFuture().join());
            assertEquals(
                    systems.zlink.framework.errors.ZLinkFrameworkErrorKind.REJECTED,
                    ((systems.zlink.framework.errors.ZLinkFrameworkException) rejection.getCause())
                            .kind());
        } finally {
            removal.complete(null);
        }
        teardown.toCompletableFuture().join();
    }

    @Test
    void queuedBarrierWaitsForActiveActorDispatch() {
        ZLinkActorDispatchSerials dispatches = new ZLinkActorDispatchSerials();
        CompletableFuture<Void> active = new CompletableFuture<>();
        List<String> order = new ArrayList<>();

        var first =
                dispatches.enqueue(
                        dispatches.prepareAsync("actor-1").toCompletableFuture().join(),
                        () -> {
                            order.add("dispatch-started");
                            return active.thenRun(() -> order.add("dispatch-completed"));
                        });
        var barrier =
                dispatches.enqueue(
                        dispatches.prepareAsync("actor-1").toCompletableFuture().join(),
                        () -> {
                            order.add("handoff-started");
                            return CompletableFuture.completedFuture(null);
                        });

        assertFalse(barrier.toCompletableFuture().isDone());
        active.complete(null);
        CompletableFuture.allOf(first.toCompletableFuture(), barrier.toCompletableFuture()).join();

        assertEquals(List.of("dispatch-started", "dispatch-completed", "handoff-started"), order);
    }

    @Test
    void allActorBarrierWaitsForEveryIndependentLane() {
        ZLinkActorDispatchSerials dispatches = new ZLinkActorDispatchSerials();
        CompletableFuture<Void> actorA = new CompletableFuture<>();
        CompletableFuture<Void> actorB = new CompletableFuture<>();

        dispatches.enqueue(
                dispatches.prepareAsync("actor-a").toCompletableFuture().join(), () -> actorA);
        dispatches.enqueue(
                dispatches.prepareAsync("actor-b").toCompletableFuture().join(), () -> actorB);

        CompletableFuture<Void> barrier = dispatches.awaitQuiescence().toCompletableFuture();
        assertFalse(barrier.isDone());
        actorA.complete(null);
        assertFalse(barrier.isDone());
        actorB.complete(null);
        barrier.join();
    }

    @Test
    void teardownWaitsForAcceptedTurnsBeforeTheFirstDrain() throws Exception {
        LinkedBlockingQueue<Runnable> ready = new LinkedBlockingQueue<>();
        ZLinkActorDispatchSerials dispatches =
                new ZLinkActorDispatchSerials(new Object(), ready::add, null);
        CompletableFuture<Void> release = new CompletableFuture<>();
        CompletableFuture<Void> started = new CompletableFuture<>();
        AtomicInteger completedTurns = new AtomicInteger();
        AtomicInteger cleanupCount = new AtomicInteger();
        var active =
                dispatches.enqueue(
                        dispatches.prepareAsync("actor-1").toCompletableFuture().join(),
                        () -> {
                            started.complete(null);
                            return release.thenRun(completedTurns::incrementAndGet);
                        });
        var accepted =
                dispatches.enqueue(
                        dispatches.prepareAsync("actor-1").toCompletableFuture().join(),
                        () -> {
                            completedTurns.incrementAndGet();
                            return CompletableFuture.completedFuture(null);
                        });
        var teardown =
                dispatches.beginTeardown(
                        "actor-1",
                        () -> {
                            assertEquals(2, completedTurns.get());
                            cleanupCount.incrementAndGet();
                            return CompletableFuture.completedFuture(null);
                        });
        while (!started.isDone() && !teardown.toCompletableFuture().isDone()) {
            java.util.Objects.requireNonNull(ready.poll(3, TimeUnit.SECONDS)).run();
        }
        try {
            assertFalse(teardown.toCompletableFuture().isDone());
            assertEquals(0, cleanupCount.get());
        } finally {
            release.complete(null);
        }
        var terminal =
                CompletableFuture.allOf(
                        active.toCompletableFuture(),
                        accepted.toCompletableFuture(),
                        teardown.toCompletableFuture());
        terminal.whenComplete((ignored, failure) -> ready.add(() -> {}));
        while (!terminal.isDone()) {
            java.util.Objects.requireNonNull(ready.poll(3, TimeUnit.SECONDS)).run();
        }
        terminal.join();
        assertEquals(1, cleanupCount.get());
    }

    @Test
    void teardownWaitsForAcceptedTurnsAndClosesAdmission() {
        ZLinkActorDispatchSerials dispatches = new ZLinkActorDispatchSerials();
        CompletableFuture<Void> release = new CompletableFuture<>();
        AtomicInteger cleanupCount = new AtomicInteger();

        CompletionStage<Void> active =
                dispatches.enqueue(
                        dispatches.prepareAsync("actor-1").toCompletableFuture().join(),
                        () -> release);
        CompletionStage<Void> accepted =
                dispatches.enqueue(
                        dispatches.prepareAsync("actor-1").toCompletableFuture().join(),
                        () -> CompletableFuture.completedFuture(null));
        CompletionStage<Void> teardown =
                dispatches.beginTeardown(
                        "actor-1",
                        () -> {
                            cleanupCount.incrementAndGet();
                            return CompletableFuture.completedFuture(null);
                        });

        assertFalse(teardown.toCompletableFuture().isDone());
        var rejected =
                dispatches.enqueue(
                        dispatches.prepareAsync("actor-1").toCompletableFuture().join(),
                        () -> CompletableFuture.completedFuture(null));
        CompletionException rejection =
                assertThrows(
                        CompletionException.class, () -> rejected.toCompletableFuture().join());
        assertEquals(
                systems.zlink.framework.errors.ZLinkFrameworkErrorKind.REJECTED,
                ((systems.zlink.framework.errors.ZLinkFrameworkException) rejection.getCause())
                        .kind());
        assertEquals(0, cleanupCount.get());

        release.complete(null);
        CompletableFuture.allOf(
                        active.toCompletableFuture(),
                        accepted.toCompletableFuture(),
                        teardown.toCompletableFuture())
                .join();
        assertEquals(1, cleanupCount.get());
    }

    @Test
    void teardownStartedInsideCurrentTurnDoesNotWaitForItself() {
        ZLinkActorDispatchSerials dispatches = new ZLinkActorDispatchSerials();
        AtomicInteger cleanupCount = new AtomicInteger();

        CompletionStage<Void> active =
                dispatches.enqueue(
                        dispatches.prepareAsync("actor-1").toCompletableFuture().join(),
                        () ->
                                dispatches.beginTeardown(
                                        "actor-1",
                                        () -> {
                                            cleanupCount.incrementAndGet();
                                            return CompletableFuture.completedFuture(null);
                                        }));

        active.toCompletableFuture().join();
        dispatches.awaitQuiescence().toCompletableFuture().join();
        assertEquals(1, cleanupCount.get());
    }

    @Test
    void destroyInTheActorTurnDoesNotWaitForARunningTeardownWithoutAClosingCas() throws Exception {
        ZLinkActorDispatchSerials dispatches = new ZLinkActorDispatchSerials();
        var proceed = new CompletableFuture<Void>();
        CompletionStage<Void> active =
                dispatches.enqueue(
                        dispatches.prepareAsync("actor-1").toCompletableFuture().join(),
                        () ->
                                ZLinkSerialExecutionQueue.manageCurrent(proceed)
                                        .thenCompose(
                                                ignored ->
                                                        dispatches.destroy(
                                                                "actor-1",
                                                                "actor-1",
                                                                null,
                                                                ZLinkActorDispatchSerials.Caller
                                                                        .current(),
                                                                () -> {
                                                                    throw new AssertionError(
                                                                            "joined teardown");
                                                                },
                                                                seal -> {},
                                                                () ->
                                                                        CompletableFuture
                                                                                .completedFuture(
                                                                                        null),
                                                                () ->
                                                                        CompletableFuture
                                                                                .completedFuture(
                                                                                        null),
                                                                failure -> {})));
        var teardown =
                dispatches.beginTeardown("actor-1", () -> CompletableFuture.completedFuture(null));
        assertFalse(teardown.toCompletableFuture().isDone());

        proceed.complete(null);

        CompletableFuture.allOf(active.toCompletableFuture(), teardown.toCompletableFuture())
                .get(3, TimeUnit.SECONDS);
    }

    /** The source of a finished relocation ends its Actor in its own steps, in their order. */
    @Test
    void aRelocationSourceTakesOverADestroyWithAnUnknownClosingResult() throws Exception {
        ZLinkActorDispatchSerials dispatches = new ZLinkActorDispatchSerials();
        dispatches.prepareAsync("actor-1").toCompletableFuture().join();
        var destroyCleanups = new AtomicInteger();
        var failure =
                new ZLinkRelocationClosingRace.UncertainCommitFailure(
                        new IllegalStateException("write"), new IllegalStateException("read"));
        assertRefused(
                failure,
                destroy(
                        dispatches,
                        CompletableFuture.failedFuture(failure),
                        destroyCleanups,
                        new AtomicInteger()));

        var steps = new CopyOnWriteArrayList<String>();
        var terminal =
                dispatches
                        .registerTeardown(
                                "actor-1",
                                "actor-1",
                                () -> {
                                    steps.add("membership");
                                    return CompletableFuture.completedFuture(null);
                                },
                                () -> {
                                    steps.add("context");
                                    return CompletableFuture.completedFuture(null);
                                })
                        .toCompletableFuture()
                        .get(3, TimeUnit.SECONDS);
        terminal.toCompletableFuture().get(3, TimeUnit.SECONDS);

        assertEquals(List.of("membership", "context"), steps);
        assertEquals(0, destroyCleanups.get());
    }

    /** Actor model §6.8: only the destroy call returns on the Closing CAS. */
    @Test
    void stopThatJoinsADestroyWaitsForItsTerminal() throws Exception {
        ZLinkActorDispatchSerials dispatches = new ZLinkActorDispatchSerials();
        dispatches.prepareAsync("actor-1").toCompletableFuture().join();
        var cleanup = new CompletableFuture<Void>();
        var destroy =
                dispatches.destroy(
                        "actor-1",
                        "actor-1",
                        null,
                        ZLinkActorDispatchSerials.Caller.current(),
                        () -> CompletableFuture.completedFuture(null),
                        java.util.function.BooleanSupplier::getAsBoolean,
                        () -> CompletableFuture.completedFuture(null),
                        () -> cleanup,
                        failure -> {});
        var stop =
                dispatches.beginTeardown(
                        "actor-1",
                        "actor-1",
                        () -> {
                            throw new AssertionError("joined teardown");
                        });
        try {
            destroy.toCompletableFuture().get(3, TimeUnit.SECONDS);
            assertFalse(stop.toCompletableFuture().isDone(), "the destroy has not ended");
        } finally {
            cleanup.complete(null);
        }
        stop.toCompletableFuture().get(3, TimeUnit.SECONDS);
    }

    /** Actor model §6.8: a refused Closing CAS leaves the Actor as it was; the stop ends it. */
    @Test
    void stopThatJoinedADestroyRunsItsOwnCleanupWhenTheClosingCasFails() throws Exception {
        ZLinkActorDispatchSerials dispatches = new ZLinkActorDispatchSerials();
        dispatches.prepareAsync("actor-1").toCompletableFuture().join();
        var closing = new CompletableFuture<Void>();
        var failure = new IllegalStateException("injected Actor Closing CAS failure");
        var cleanups = new AtomicInteger();
        var destroyCleanups = new AtomicInteger();
        var reports = new AtomicInteger();
        var destroy = destroy(dispatches, closing, destroyCleanups, reports);
        var stop =
                dispatches.beginTeardown(
                        "actor-1",
                        "actor-1",
                        () -> {
                            cleanups.incrementAndGet();
                            return CompletableFuture.completedFuture(null);
                        });
        assertFalse(stop.toCompletableFuture().isDone(), "the Closing CAS has not completed");

        closing.completeExceptionally(failure);

        stop.toCompletableFuture().get(3, TimeUnit.SECONDS);
        assertEquals(1, cleanups.get());
        assertRefused(failure, destroy);
        assertEquals(0, destroyCleanups.get(), "a refused destroy cleans nothing up");
        assertEquals(0, reports.get(), "the caller received this failure");
    }

    @Test
    void stopRunsItsOwnCleanupAfterEachDestroyThatItJoinedIsRefused() throws Exception {
        ZLinkActorDispatchSerials dispatches = new ZLinkActorDispatchSerials();
        dispatches.prepareAsync("actor-1").toCompletableFuture().join();
        var firstClosing = new AwaitedClosing();
        var secondClosing = new CompletableFuture<Void>();
        var firstFailure = new IllegalStateException("first Actor Closing CAS failure");
        var secondFailure = new IllegalStateException("second Actor Closing CAS failure");
        var cleanups = new AtomicInteger();
        var destroyCleanups = new AtomicInteger();
        var reports = new AtomicInteger();
        var first = destroy(dispatches, firstClosing, destroyCleanups, reports);
        firstClosing.awaited.get(3, TimeUnit.SECONDS);
        var stop =
                dispatches
                        .beginTeardown(
                                "actor-1",
                                "actor-1",
                                () -> {
                                    cleanups.incrementAndGet();
                                    return CompletableFuture.completedFuture(null);
                                })
                        .toCompletableFuture();
        var firstEnded = dispatches.awaitTeardown("actor-1").toCompletableFuture();

        // The registry lane runs the rollback of the first destroy and then the registration of the
        // second one. The stop learns of the refusal after the rollback, so it comes third.
        var laneHeld = new CompletableFuture<Void>();
        var releaseLane = new CompletableFuture<Void>();
        CompletionStage<Void> second;
        assertTrue(
                dispatches.stateLane.tryPost(
                        () -> {
                            laneHeld.complete(null);
                            return releaseLane;
                        }));
        try {
            laneHeld.get(3, TimeUnit.SECONDS);
            firstClosing.completeExceptionally(firstFailure);
            second = destroy(dispatches, secondClosing, destroyCleanups, reports);
        } finally {
            releaseLane.complete(null);
        }
        // The refusal reaches the stop before the terminal, and the lane then runs its call.
        assertThrows(ExecutionException.class, () -> firstEnded.get(3, TimeUnit.SECONDS));
        dispatches.stateLane.runAsync(() -> null).toCompletableFuture().get(3, TimeUnit.SECONDS);
        assertFalse(stop.isDone(), "the stop joined the second destroy");
        assertEquals(0, cleanups.get(), "the stop joined the second destroy");

        secondClosing.completeExceptionally(secondFailure);

        stop.get(3, TimeUnit.SECONDS);
        assertEquals(1, cleanups.get());
        assertRefused(firstFailure, first);
        assertRefused(secondFailure, second);
        assertEquals(0, destroyCleanups.get(), "a refused destroy cleans nothing up");
        assertEquals(0, reports.get(), "the caller received this failure");
    }

    @ParameterizedTest
    @EnumSource(ZLinkRelocationClosingRace.UncertainClosingOutcome.class)
    void removeAsyncEndsUncertainClosingAndIgnoresLateOutcome(
            ZLinkRelocationClosingRace.UncertainClosingOutcome lateOutcome) throws Exception {
        var target = (ZLinkSpotSerialExecutor) actorTarget();
        var oldIncarnation = new Object();
        var newIncarnation = new Object();
        var current = new AtomicReference<>(oldIncarnation);
        var dispatches =
                new ZLinkActorDispatchSerials(
                        new Object(),
                        Runnable::run,
                        actorId ->
                                CompletableFuture.completedFuture(
                                        new ZLinkActorDispatchTarget.ActivationSnapshot(
                                                target, current.get())));
        var resolveEntered = new CompletableFuture<Void>();
        var resolveResult =
                new CompletableFuture<ZLinkRelocationClosingRace.UncertainClosingOutcome>();
        var reopenCount = new AtomicInteger();
        var cleanupCount = new AtomicInteger();
        var reportCount = new AtomicInteger();
        var uncertain =
                new ZLinkRelocationClosingRace.UncertainCommitFailure(
                        new IllegalStateException("write"), new IllegalStateException("read"));
        try {
            var firstQueue =
                    target.claimActorQueue("actor-1")
                            .toCompletableFuture()
                            .get(3, TimeUnit.SECONDS);
            var barrierRelease = new CompletableFuture<Void>();
            var barrier =
                    dispatches
                            .enqueueBarrier("actor-1", () -> barrierRelease)
                            .toCompletableFuture();
            var firstDestroy =
                    dispatches.destroy(
                            "actor-1",
                            oldIncarnation,
                            target,
                            ZLinkActorDispatchSerials.Caller.current(),
                            () -> CompletableFuture.failedFuture(uncertain),
                            () -> {
                                resolveEntered.complete(null);
                                return resolveResult;
                            },
                            java.util.function.BooleanSupplier::getAsBoolean,
                            () -> {
                                reopenCount.incrementAndGet();
                                return CompletableFuture.completedFuture(null);
                            },
                            () -> {
                                cleanupCount.incrementAndGet();
                                return CompletableFuture.completedFuture(null);
                            },
                            ignored -> reportCount.incrementAndGet());
            assertRefused(uncertain, firstDestroy);

            var pendingDecisions = dispatches.awaitPendingDestroyDecisions().toCompletableFuture();
            var closingDecision = dispatches.closingDecision("actor-1").toCompletableFuture();
            var retryDestroy =
                    dispatches
                            .destroy(
                                    "actor-1",
                                    oldIncarnation,
                                    target,
                                    ZLinkActorDispatchSerials.Caller.current(),
                                    () -> CompletableFuture.completedFuture(null),
                                    () -> resolveResult,
                                    java.util.function.BooleanSupplier::getAsBoolean,
                                    () -> CompletableFuture.completedFuture(null),
                                    () -> CompletableFuture.completedFuture(null),
                                    ignored -> {})
                            .toCompletableFuture();
            resolveEntered.get(3, TimeUnit.SECONDS);
            assertFalse(pendingDecisions.isDone());
            assertFalse(closingDecision.isDone());
            assertFalse(retryDestroy.isDone());

            // A different incarnation cannot remove the uncertain closing.
            dispatches
                    .removeAsync("actor-1", newIncarnation)
                    .toCompletableFuture()
                    .get(3, TimeUnit.SECONDS);
            assertFalse(pendingDecisions.isDone());

            // Discarding the matching incarnation ends the uncertain closing and its waiters.
            dispatches
                    .removeAsync("actor-1", oldIncarnation)
                    .toCompletableFuture()
                    .get(3, TimeUnit.SECONDS);
            pendingDecisions.get(3, TimeUnit.SECONDS);
            assertRefused(uncertain, closingDecision);
            assertRefused(uncertain, retryDestroy);
            barrierRelease.complete(null);
            barrier.get(3, TimeUnit.SECONDS);
            assertNotSame(
                    firstQueue,
                    target.claimActorQueue("actor-1")
                            .toCompletableFuture()
                            .get(3, TimeUnit.SECONDS));

            // Register a new incarnation with its own in-flight destroy.
            current.set(newIncarnation);
            var newCas = new CompletableFuture<Void>();
            var newCleanup = new AtomicInteger();
            var newDestroy =
                    dispatches
                            .destroy(
                                    "actor-1",
                                    newIncarnation,
                                    target,
                                    ZLinkActorDispatchSerials.Caller.current(),
                                    () -> newCas,
                                    java.util.function.BooleanSupplier::getAsBoolean,
                                    () -> CompletableFuture.completedFuture(null),
                                    () -> {
                                        newCleanup.incrementAndGet();
                                        return CompletableFuture.completedFuture(null);
                                    },
                                    ignored -> {})
                            .toCompletableFuture();
            assertFalse(newDestroy.isDone());

            // The late resolution from the discarded incarnation does not reopen, clean up, or
            // remove the new incarnation's registration.
            resolveResult.complete(lateOutcome);
            dispatches.stateLane.awaitResult(() -> null);
            assertEquals(0, reopenCount.get());
            assertEquals(0, cleanupCount.get());
            assertEquals(0, reportCount.get());
            assertFalse(newDestroy.isDone());
            assertFalse(dispatches.closingDecision("actor-1").toCompletableFuture().isDone());

            newCas.complete(null);
            newDestroy.get(3, TimeUnit.SECONDS);
            dispatches.awaitTeardown("actor-1").toCompletableFuture().get(3, TimeUnit.SECONDS);
            assertEquals(1, newCleanup.get());
        } finally {
            resolveResult.complete(
                    ZLinkRelocationClosingRace.UncertainClosingOutcome.STILL_UNCERTAIN);
            closeSpotExecutor(target);
        }
    }

    @Test
    void removeAsyncWhileReopenRunsDoesNotClobberNewIncarnation() throws Exception {
        var target = (ZLinkSpotSerialExecutor) actorTarget();
        var oldIncarnation = new Object();
        var newIncarnation = new Object();
        var current = new AtomicReference<>(oldIncarnation);
        var dispatches =
                new ZLinkActorDispatchSerials(
                        new Object(),
                        Runnable::run,
                        actorId ->
                                CompletableFuture.completedFuture(
                                        new ZLinkActorDispatchTarget.ActivationSnapshot(
                                                target, current.get())));
        var reopenEntered = new CompletableFuture<Void>();
        var reopenRelease = new CompletableFuture<Void>();
        var uncertain =
                new ZLinkRelocationClosingRace.UncertainCommitFailure(
                        new IllegalStateException("write"), new IllegalStateException("read"));
        try {
            var firstDestroy =
                    dispatches.destroy(
                            "actor-1",
                            oldIncarnation,
                            target,
                            ZLinkActorDispatchSerials.Caller.current(),
                            () -> CompletableFuture.failedFuture(uncertain),
                            () ->
                                    CompletableFuture.completedFuture(
                                            ZLinkRelocationClosingRace.UncertainClosingOutcome
                                                    .READY),
                            java.util.function.BooleanSupplier::getAsBoolean,
                            () -> {
                                reopenEntered.complete(null);
                                return reopenRelease;
                            },
                            () -> CompletableFuture.completedFuture(null),
                            ignored -> {});
            assertRefused(uncertain, firstDestroy);

            var reconcile = dispatches.reconcileUncertainDestroys().toCompletableFuture();
            reopenEntered.get(3, TimeUnit.SECONDS);

            dispatches
                    .removeAsync("actor-1", oldIncarnation)
                    .toCompletableFuture()
                    .get(3, TimeUnit.SECONDS);
            reconcile.get(3, TimeUnit.SECONDS);

            current.set(newIncarnation);
            var newCas = new CompletableFuture<Void>();
            var newDestroy =
                    dispatches
                            .destroy(
                                    "actor-1",
                                    newIncarnation,
                                    target,
                                    ZLinkActorDispatchSerials.Caller.current(),
                                    () -> newCas,
                                    java.util.function.BooleanSupplier::getAsBoolean,
                                    () -> CompletableFuture.completedFuture(null),
                                    () -> CompletableFuture.completedFuture(null),
                                    ignored -> {})
                            .toCompletableFuture();
            assertFalse(newDestroy.isDone());

            reopenRelease.complete(null);
            dispatches.stateLane.awaitResult(() -> null);
            assertFalse(dispatches.closingDecision("actor-1").toCompletableFuture().isDone());
            newCas.complete(null);
            newDestroy.get(3, TimeUnit.SECONDS);
            dispatches.awaitTeardown("actor-1").toCompletableFuture().get(3, TimeUnit.SECONDS);
        } finally {
            reopenRelease.complete(null);
            closeSpotExecutor(target);
        }
    }

    /** A Closing CAS that tells when the destroy waits for its result. */
    private static final class AwaitedClosing extends CompletableFuture<Void> {
        private final CompletableFuture<Void> awaited = new CompletableFuture<>();

        @Override
        public <U> CompletableFuture<U> handle(
                BiFunction<? super Void, Throwable, ? extends U> result) {
            CompletableFuture<U> handled = super.handle(result);
            awaited.complete(null);
            return handled;
        }
    }

    private static CompletionStage<Void> destroy(
            ZLinkActorDispatchSerials dispatches,
            CompletionStage<Void> closing,
            AtomicInteger cleanups,
            AtomicInteger reports) {
        return dispatches.destroy(
                "actor-1",
                "actor-1",
                null,
                ZLinkActorDispatchSerials.Caller.current(),
                () -> closing,
                java.util.function.BooleanSupplier::getAsBoolean,
                () -> CompletableFuture.completedFuture(null),
                () -> {
                    cleanups.incrementAndGet();
                    return CompletableFuture.completedFuture(null);
                },
                failure -> reports.incrementAndGet());
    }

    private static void assertRefused(Throwable failure, CompletionStage<?> destroy) {
        var refused =
                assertThrows(
                        ExecutionException.class,
                        () -> destroy.toCompletableFuture().get(3, TimeUnit.SECONDS));
        assertSame(failure, refused.getCause());
    }

    @Test
    void consecutiveAcceptedPacketTurnsReleaseTheActorLane() {
        ZLinkActorDispatchSerials dispatches = new ZLinkActorDispatchSerials();
        List<String> order = new ArrayList<>();

        CompletionStage<Void> first =
                dispatches.enqueue(
                        dispatches.prepareAsync("actor-1").toCompletableFuture().join(),
                        fixtureRecord(new byte[] {1}),
                        () -> {
                            order.add("first");
                            return CompletableFuture.completedFuture(null);
                        });
        CompletionStage<Void> second =
                dispatches.enqueue(
                        dispatches.prepareAsync("actor-1").toCompletableFuture().join(),
                        fixtureRecord(new byte[] {2}),
                        () -> {
                            order.add("second");
                            return CompletableFuture.completedFuture(null);
                        });

        CompletableFuture.allOf(first.toCompletableFuture(), second.toCompletableFuture()).join();
        assertEquals(List.of("first", "second"), order);
    }

    @Test
    void yieldedContinuationDoesNotBlockTheNextActorTurn() throws Exception {
        ZLinkActorDispatchSerials dispatches = new ZLinkActorDispatchSerials();
        CompletableFuture<Void> remote = new CompletableFuture<>();
        CompletableFuture<Void> firstStarted = new CompletableFuture<>();
        CompletableFuture<Void> secondStarted = new CompletableFuture<>();

        CompletionStage<Void> first =
                dispatches.enqueue(
                        dispatches.prepareAsync("actor-1").toCompletableFuture().join(),
                        () -> {
                            firstStarted.complete(null);
                            return ZLinkSerialExecutionQueue.yieldCurrent(remote);
                        });
        CompletionStage<Void> second =
                dispatches.enqueue(
                        dispatches.prepareAsync("actor-1").toCompletableFuture().join(),
                        () -> {
                            secondStarted.complete(null);
                            return CompletableFuture.completedFuture(null);
                        });

        firstStarted.get();
        secondStarted.get();
        assertFalse(first.toCompletableFuture().isDone());

        remote.complete(null);
        CompletableFuture.allOf(first.toCompletableFuture(), second.toCompletableFuture()).join();
    }

    @Test
    void committedQueuesAreRetiredAcrossActorReturnToPreviousSpot() {
        AtomicReference<ZLinkActorDispatchTarget> owner = new AtomicReference<>();
        ZLinkActorDispatchSerials dispatches = dispatches(owner);
        ZLinkActorDispatchTarget spotA = actorTarget();
        ZLinkActorDispatchTarget spotB = actorTarget();
        List<String> order = new ArrayList<>();

        relocateAndRetire(dispatches, owner, spotA, order, "A");
        relocateAndRetire(dispatches, owner, spotB, order, "B");
        owner.set(spotA);

        enqueueLazy(dispatches, order, "A-return").toCompletableFuture().join();

        assertEquals(List.of("A", "B", "A-return"), order);
    }

    @Test
    void removeRetiresLastPreparedTargetAfterResolverLosesActor() {
        AtomicReference<ZLinkActorDispatchTarget> owner = new AtomicReference<>();
        ZLinkActorDispatchSerials dispatches = dispatches(owner);
        ZLinkActorDispatchTarget spotA = actorTarget();
        List<String> order = new ArrayList<>();

        owner.set(spotA);
        enqueueLazy(dispatches, order, "before-remove").toCompletableFuture().join();
        dispatches.awaitQuiescence().toCompletableFuture().join();
        var seal =
                dispatches
                        .relocationLaneAsync("actor-1")
                        .toCompletableFuture()
                        .join()
                        .trySealRelocation()
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        dispatches
                .relocationLaneAsync("actor-1")
                .toCompletableFuture()
                .join()
                .commitRelocation(seal)
                .toCompletableFuture()
                .join()
                .orElseThrow();

        owner.set(null);
        dispatches.removeAsync("actor-1").toCompletableFuture().join();
        owner.set(spotA);
        enqueueLazy(dispatches, order, "after-remove").toCompletableFuture().join();

        assertEquals(List.of("before-remove", "after-remove"), order);
    }

    @Test
    void removeRetiresQueueCreatedOnlyForRelocation() {
        AtomicReference<ZLinkActorDispatchTarget> owner = new AtomicReference<>();
        ZLinkActorDispatchSerials dispatches = dispatches(owner);
        ZLinkActorDispatchTarget spotA = actorTarget();
        List<String> order = new ArrayList<>();

        owner.set(spotA);
        dispatches.relocationLaneAsync("actor-1").toCompletableFuture().join();
        var seal =
                dispatches
                        .relocationLaneAsync("actor-1")
                        .toCompletableFuture()
                        .join()
                        .trySealRelocation()
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        dispatches
                .relocationLaneAsync("actor-1")
                .toCompletableFuture()
                .join()
                .commitRelocation(seal)
                .toCompletableFuture()
                .join()
                .orElseThrow();

        owner.set(null);
        dispatches.removeAsync("actor-1").toCompletableFuture().join();
        owner.set(spotA);
        enqueueLazy(dispatches, order, "after-remove").toCompletableFuture().join();

        assertEquals(List.of("after-remove"), order);
    }

    /** Same-Actor order holds in both modes (spec 01-execution/07-serial-executor-layers §10). */
    @ParameterizedTest
    @EnumSource(ZLinkUserSpotExecutionMode.class)
    void messageWhoseLookupWaitsStaysAheadOfTheNextMessage(ZLinkUserSpotExecutionMode mode)
            throws Exception {
        try (var ingress = new Ingress(actorTarget(mode))) {
            var lookup = ingress.holdFirstLookup("actor-1");
            var first = ingress.send("actor-1", "first");
            var second = ingress.send("actor-1", "second");
            lookup.complete(ingress.snapshot("actor-1"));
            await(first);
            await(second);
            assertEquals(List.of("first", "second"), ingress.started);
        }
    }

    /**
     * No lookup is replaced here. Other work owns a lane that every Actor shares, so the first
     * message resumes on the thread that publishes the lane result. That thread is held where it
     * reaches the Spot executor, in place of a scheduler that has not run it yet.
     */
    @ParameterizedTest
    @EnumSource(SharedLane.class)
    void messageResumedAfterABusyLaneStaysAheadOfTheNextMessage(SharedLane shared)
            throws Exception {
        var sender = Thread.currentThread();
        var resumed = new CompletableFuture<Void>();
        var resume = new CompletableFuture<Void>();
        var laneTaken = new CompletableFuture<Void>();
        var laneRelease = new CompletableFuture<Void>();
        var target =
                beforeActorAdmission(
                        actorTarget(),
                        () -> {
                            if (Thread.currentThread() == sender) return;
                            resumed.complete(null);
                            resume.join();
                        });
        try (var ingress = new Ingress(target)) {
            try {
                var otherWork =
                        shared.of(ingress.runtime)
                                .runAsync(
                                        () -> {
                                            laneTaken.complete(null);
                                            laneRelease.join();
                                            return null;
                                        });
                await(laneTaken);
                var first = ingress.send("actor-1", "first");
                assertEquals(List.of(), ingress.started);
                laneRelease.complete(null);
                await(otherWork);
                await(CompletableFuture.anyOf(resumed, first.toCompletableFuture()));
                for (var lane : SharedLane.values()) awaitFree(lane.of(ingress.runtime));
                var second = ingress.send("actor-1", "second");
                resume.complete(null);
                await(first);
                await(second);
                assertEquals(List.of("first", "second"), ingress.started);
            } finally {
                laneRelease.complete(null);
                resume.complete(null);
            }
        }
    }

    @ParameterizedTest
    @EnumSource(LookupEnd.class)
    void messageThatLosesItsLookupDoesNotHoldTheNextMessage(LookupEnd end) throws Exception {
        try (var ingress = new Ingress(actorTarget())) {
            var lookup = ingress.holdFirstLookup("actor-1");
            var first = ingress.send("actor-1", "first").toCompletableFuture();
            var second = ingress.send("actor-1", "second");
            switch (end) {
                case FAILED -> lookup.completeExceptionally(new IllegalStateException("lookup"));
                case CANCELLED -> lookup.cancel(false);
                case CALLER_CANCELLED -> first.cancel(false);
            }
            await(second);
            assertTrue(first.isCompletedExceptionally());
            lookup.complete(ingress.snapshot("actor-1"));
            assertEquals(List.of("second"), ingress.started);
        }
    }

    @Test
    void messageThatCannotEnterTheQueueDoesNotHoldTheNextMessage() throws Exception {
        var refused = new AtomicBoolean();
        var target =
                beforeActorAdmission(
                        actorTarget(),
                        () -> {
                            if (refused.compareAndSet(false, true)) {
                                throw new IllegalStateException("the first entry is refused");
                            }
                        });
        try (var ingress = new Ingress(target)) {
            var lookup = ingress.holdFirstLookup("actor-1");
            var first = ingress.send("actor-1", "first");
            var second = ingress.send("actor-1", "second");
            lookup.complete(ingress.snapshot("actor-1"));
            assertThrows(ExecutionException.class, () -> await(first));
            await(second);
            assertEquals(List.of("second"), ingress.started);
        }
    }

    @Test
    void messageCancelledWhileItWaitsIsLeftOut() throws Exception {
        try (var ingress = new Ingress(actorTarget())) {
            var lookup = ingress.holdFirstLookup("actor-1");
            var first = ingress.send("actor-1", "first");
            var second = ingress.send("actor-1", "second");
            var third = ingress.send("actor-1", "third");
            assertTrue(second.toCompletableFuture().cancel(false));
            lookup.complete(ingress.snapshot("actor-1"));
            await(first);
            await(third);
            assertEquals(List.of("first", "third"), ingress.started);
        }
    }

    @Test
    void waitingLookupDoesNotHoldAnotherActor() throws Exception {
        try (var ingress = new Ingress(actorTarget())) {
            var lookup = ingress.holdFirstLookup("actor-1");
            var waiting = ingress.send("actor-1", "waiting");
            await(ingress.send("actor-2", "other"));
            assertEquals(List.of("other"), ingress.started);
            lookup.complete(ingress.snapshot("actor-1"));
            await(waiting);
            assertEquals(List.of("other", "waiting"), ingress.started);
        }
    }

    /**
     * STREAM relays name no Spot, so each one goes to the Spot that its lookup finds. The relays
     * were submitted one after another and run in that order although the Actor moved to another
     * Spot while the first one waited (spec 01-execution/07-serial-executor-layers §10).
     */
    @Test
    void waitingMessagesStayAheadOfOneSentAfterTheActorMoved() throws Exception {
        try (var ingress = new Ingress(actorTarget())) {
            var lookup = ingress.holdFirstLookup("actor-1");
            var first = ingress.relay("actor-1", "first");
            var second = ingress.relay("actor-1", "second");
            ingress.target = actorTarget();
            var third = ingress.relay("actor-1", "third");
            lookup.complete(ingress.snapshot("actor-1"));
            await(first);
            await(second);
            await(third);
            assertEquals(List.of("first", "second", "third"), ingress.started);
        }
    }

    /**
     * Destroy closes payload admission before it removes the Actor (spec
     * 03-spot-actor/04-actor-model §6.8). A message that still waits then ends without running, on
     * neither the removed Actor nor the next one with its id, and does not hold that next one.
     */
    @Test
    void waitingMessagesEndWithTheRemovedActorAndDoNotHoldTheNextOne() throws Exception {
        try (var ingress = new Ingress(actorTarget())) {
            var lookup = ingress.holdFirstLookup("actor-1");
            var first = ingress.send("actor-1", "first");
            var second = ingress.send("actor-1", "second");
            ingress.destroy("actor-1");
            assertEquals(List.of(), ingress.started);
            ingress.register("actor-1", 2);
            await(ingress.send("actor-1", "next"));
            lookup.complete(new ZLinkActorDispatchTarget.ActivationSnapshot(null, null));
            assertThrows(ExecutionException.class, () -> await(first));
            assertThrows(ExecutionException.class, () -> await(second));
            assertEquals(List.of("next"), ingress.started);
        }
    }

    private enum LookupEnd {
        FAILED,
        CANCELLED,
        CALLER_CANCELLED
    }

    /** The lanes that the lookups of every Actor on a host go through. */
    private enum SharedLane {
        ACTOR_REGISTRY {
            @Override
            ZLinkStateLane of(ZLinkActorRuntime runtime) {
                return runtime.actorRegistry.stateLane;
            }
        },
        DISPATCH {
            @Override
            ZLinkStateLane of(ZLinkActorRuntime runtime) {
                return ZLinkActorRuntimeTestAccess.dispatchLane(runtime);
            }
        };

        abstract ZLinkStateLane of(ZLinkActorRuntime runtime);
    }

    @Test
    void removalBetweenActorLookupAndEntrySpotReadKeepsTheOriginalIncarnation() throws Exception {
        try (var ingress = new Ingress(actorTarget())) {
            var registry = ingress.runtime.actorRegistry;
            var original = registry.currentContext("actor-1");
            // Before the fix the first context read raced retirement. With a registry
            // snapshot the first external call is the Spot resolver instead.
            Runnable retire =
                    () -> {
                        registry.remove("actor-1");
                        ingress.register("actor-1", 2);
                    };
            registry.register(
                    "actor-1",
                    "player",
                    () -> {
                        retire.run();
                        return original;
                    },
                    original);
            var snapshot =
                    systems.zlink.framework.runtime.spots.ZLinkSpotRuntimeTestAccess
                            .dispatchIncarnation(ingress.runtime, "actor-1", retire);
            assertSame(original, snapshot.toCompletableFuture().join());
            org.junit.jupiter.api.Assertions.assertNotSame(
                    original, registry.currentContext("actor-1"));
        }
    }

    /** Two managed Actors whose messages enter the way a Spot submits a push. */
    static final class Ingress implements AutoCloseable {
        private ZLinkActorDispatchTarget target;
        final ZLinkActorRuntime runtime;
        private final Map<String, ZLinkActorContext> contexts = new ConcurrentHashMap<>();
        private final List<String> started = new CopyOnWriteArrayList<>();

        Ingress(ZLinkActorDispatchTarget target) {
            this.target = target;
            var node =
                    (ZLinkInternalSpotNode)
                            Proxy.newProxyInstance(
                                    ZLinkInternalSpotNode.class.getClassLoader(),
                                    new Class<?>[] {ZLinkInternalSpotNode.class},
                                    (proxy, method, args) -> {
                                        if (method.getName().equals("routingId"))
                                            return RoutingId.from("node");
                                        throw new AssertionError(method);
                                    });
            runtime =
                    new ZLinkActorRuntime(
                            node,
                            Map.of(),
                            Duration.ofSeconds(5),
                            new ZLinkJsonMessageSerializer());
            runtime.setMeshName("mesh");
            register("actor-1", 1);
            register("actor-2", 1);
        }

        private void register(String actorId, long generation) {
            var context =
                    runtime
                    .new DefaultActorContext(
                            new ZLinkBackendActorRef(RoutingId.from("node"), actorId, generation));
            contexts.put(actorId, context);
            runtime.actorRegistry.register(actorId, "player", () -> context, context);
        }

        /** Seals and drains the Actor queue before the Actor leaves the registry. */
        private void destroy(String actorId) throws Exception {
            await(
                    runtime.dispatches.beginTeardown(
                            actorId,
                            contexts.get(actorId),
                            () -> {
                                contexts.remove(actorId);
                                runtime.actorRegistry.remove(actorId);
                                return CompletableFuture.completedFuture(null);
                            }));
        }

        private CompletionStage<Void> send(String actorId, String message) {
            return runtime.submitActorDispatch(target, actorId, () -> start(message));
        }

        /** Enters the way a Session submits a relay, without naming the Spot. */
        private CompletionStage<Void> relay(String actorId, String message) {
            return runtime.submitActorDispatch(actorId, () -> start(message));
        }

        private CompletionStage<Void> start(String message) {
            started.add(message);
            return CompletableFuture.completedFuture(null);
        }

        ZLinkActorDispatchTarget.ActivationSnapshot snapshot(String actorId) {
            return new ZLinkActorDispatchTarget.ActivationSnapshot(target, contexts.get(actorId));
        }

        /** The first lookup of this Actor ends when the returned future does. */
        private CompletableFuture<ZLinkActorDispatchTarget.ActivationSnapshot> holdFirstLookup(
                String heldActorId) {
            var lookup = new CompletableFuture<ZLinkActorDispatchTarget.ActivationSnapshot>();
            var held = new AtomicBoolean();
            runtime.setActorDispatchTargetResolver(
                    actorId ->
                            actorId.equals(heldActorId) && held.compareAndSet(false, true)
                                    ? lookup
                                    : CompletableFuture.completedFuture(snapshot(actorId)));
            return lookup;
        }

        @Override
        public void close() throws Exception {
            contexts.keySet().forEach(runtime.actorRegistry::remove);
            await(runtime.closeAsync());
        }
    }

    /** Runs the action on the thread that is about to put a message in the Actor queue. */
    private static ZLinkActorDispatchTarget beforeActorAdmission(
            ZLinkActorDispatchTarget target, Runnable action) {
        return (ZLinkActorDispatchTarget)
                Proxy.newProxyInstance(
                        ZLinkActorDispatchTarget.class.getClassLoader(),
                        new Class<?>[] {ZLinkActorDispatchTarget.class},
                        (proxy, method, args) -> {
                            if (method.getName().equals("executeActor")) action.run();
                            try {
                                return method.invoke(target, args);
                            } catch (InvocationTargetException failure) {
                                throw failure.getCause();
                            }
                        });
    }

    /** One message on its way to an Actor must not keep a lane that the other Actors need. */
    private static void awaitFree(ZLinkStateLane lane) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (lane.tryRunNow(() -> null) == null) {
            assertTrue(System.nanoTime() < deadline, "a waiting message keeps the shared lane");
            Thread.onSpinWait();
        }
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    private static ZLinkActorDispatchSerials dispatches(
            AtomicReference<ZLinkActorDispatchTarget> owner) {
        return new ZLinkActorDispatchSerials(
                new Object(),
                Runnable::run,
                actorId ->
                        CompletableFuture.completedFuture(
                                new ZLinkActorDispatchTarget.ActivationSnapshot(
                                        owner.get(), actorId)));
    }

    static ZLinkActorDispatchTarget actorTarget() {
        return actorTarget(ZLinkUserSpotExecutionMode.PER_ACTOR);
    }

    private static ZLinkActorDispatchTarget actorTarget(ZLinkUserSpotExecutionMode mode) {
        return new ZLinkSpotSerialExecutor(
                new ZLinkSerialExecutionQueue(Runnable::run, ZLinkExecutionLanePolicy.spot()),
                Runnable::run,
                Runnable::run,
                mode,
                false);
    }

    private static ZLinkActorDispatchTarget actorTarget(ZLinkStateLane stateLane) {
        return ZLinkSpotSerialExecutorTesting.inlinePerActor(stateLane);
    }

    private static void closeSpotExecutor(ZLinkSpotSerialExecutor executor) throws Exception {
        closeSpotExecutorAsync(executor).toCompletableFuture().get(3, TimeUnit.SECONDS);
    }

    private static CompletionStage<?> closeSpotExecutorAsync(ZLinkSpotSerialExecutor executor)
            throws Exception {
        return ZLinkSpotSerialExecutorTesting.closeAsync(executor);
    }

    private static void relocateAndRetire(
            ZLinkActorDispatchSerials dispatches,
            AtomicReference<ZLinkActorDispatchTarget> owner,
            ZLinkActorDispatchTarget target,
            List<String> order,
            String step) {
        owner.set(target);
        enqueueLazy(dispatches, order, step).toCompletableFuture().join();
        dispatches.awaitQuiescence().toCompletableFuture().join();
        var seal =
                dispatches
                        .relocationLaneAsync("actor-1")
                        .toCompletableFuture()
                        .join()
                        .trySealRelocation()
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        dispatches
                .relocationLaneAsync("actor-1")
                .toCompletableFuture()
                .join()
                .commitRelocation(seal)
                .toCompletableFuture()
                .join()
                .orElseThrow();
        dispatches
                .beginTeardown(
                        "actor-1",
                        () -> {
                            owner.set(null);
                            return CompletableFuture.completedFuture(null);
                        })
                .toCompletableFuture()
                .join();
    }

    private static CompletionStage<Void> enqueueLazy(
            ZLinkActorDispatchSerials dispatches, List<String> order, String step) {
        return dispatches.enqueueLazyRecord(
                dispatches.prepareAsync("actor-1").toCompletableFuture().join(),
                () -> fixtureRecord(new byte[] {1}),
                1,
                () -> {
                    order.add(step);
                    return CompletableFuture.completedFuture(null);
                },
                () -> {});
    }
}
