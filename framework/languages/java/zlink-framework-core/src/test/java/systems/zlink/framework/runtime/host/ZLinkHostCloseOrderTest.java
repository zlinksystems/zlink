package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.await;
import static systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.awaitCondition;
import static systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.clearGates;
import static systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.gate;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import systems.zlink.framework.actors.ZLinkActorJoinCompletion;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueueTestAccess;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.Gate;
import systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.HeldCall;
import systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.Hosts;
import systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.Kind;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.spots.ZLinkSpotRuntimeTestAccess;

import zlink.framework.service.v1.ServiceWireV1;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

final class ZLinkHostCloseOrderTest {
    @Test
    void directCloseFollowsHostRelocationSection14() throws Exception {
        checkActorOrder(true);
    }

    @Test
    void directCloseControl() throws Exception {
        checkActorOrder(false);
    }

    @Test
    void directCloseFollowsHostRelocationSection14ForPerActorUserSpot() throws Exception {
        checkUserSpotOrder(Kind.PER_ACTOR_SPOT);
    }

    @Test
    void directCloseFollowsHostRelocationSection14ForSpotWideUserSpot() throws Exception {
        checkUserSpotOrder(Kind.SPOT_WIDE_SPOT);
    }

    @Test
    void directCloseDuringRelocationPreflightReturnsShutdownRequested() throws Exception {
        try (var hosts = new Hosts()) {
            hosts.beginHeldCreationOnSource(Kind.ACTOR, "pending");
            var move = hosts.relocate(Duration.ofSeconds(30)).toCompletableFuture();
            try {
                awaitCondition(hosts::placementClosed);
                var closed = hosts.source.closeAsync(Duration.ofSeconds(30)).toCompletableFuture();
                awaitCondition(
                        () -> hosts.source.status().state() == ZLinkFrameworkRuntimeState.DRAINING);
                clearGates();
                var result = move.get(5, TimeUnit.SECONDS);
                assertEquals(ZLinkFrameworkRelocationOutcome.BLOCKED, result.outcome());
                assertEquals(ZLinkFrameworkRelocationReason.SHUTDOWN_REQUESTED, result.reason());
                closed.get(5, TimeUnit.SECONDS);
            } finally {
                clearGates();
            }
        }
    }

    @Test
    void directCloseDuringDescriptorRollbackAfterDeadlineReturnsShutdownRequested()
            throws Exception {
        var prepareEntered = new CompletableFuture<Void>();
        var prepareResult = new CompletableFuture<ServiceWireV1.ServiceRecord>();
        try (var hosts =
                new Hosts(
                        null,
                        node ->
                                (ZLinkInternalMeshNode)
                                        Proxy.newProxyInstance(
                                                ZLinkInternalMeshNode.class.getClassLoader(),
                                                new Class<?>[] {ZLinkInternalMeshNode.class},
                                                (proxy, method, args) -> {
                                                    if (method.getName()
                                                            .equals(
                                                                    "requestCanonicalRelocationPrepare")) {
                                                        prepareEntered.complete(null);
                                                        return prepareResult;
                                                    }
                                                    try {
                                                        return method.invoke(node, args);
                                                    } catch (InvocationTargetException failure) {
                                                        throw failure.getCause();
                                                    }
                                                }))) {
            hosts.createOnSource(Kind.SPOT_WIDE_SPOT, "room", "");
            var descriptorKey = new AtomicReference<ZLinkStoreKey>();
            var rollbackGate = new Gate();
            hosts.sourceStore.onWrite =
                    request -> {
                        if (descriptorKey.get() == null) {
                            request.mutations().stream()
                                    .filter(
                                            mutation ->
                                                    mutation.key().value().contains("mesh-node"))
                                    .findFirst()
                                    .ifPresent(
                                            mutation ->
                                                    descriptorKey.compareAndSet(
                                                            null, mutation.key()));
                        }
                    };
            var move = hosts.relocate(Duration.ofMillis(250)).toCompletableFuture();
            try {
                await(hosts.sourceStore.relocatingPublished);
                await(prepareEntered);
                assertTrue(descriptorKey.get() != null);
                hosts.sourceStore.heldWrite.set(new HeldCall(descriptorKey.get(), rollbackGate));
                await(rollbackGate.entered);

                var closed = hosts.source.closeAsync(Duration.ofSeconds(30)).toCompletableFuture();
                awaitCondition(
                        () -> hosts.source.status().state() == ZLinkFrameworkRuntimeState.DRAINING);
                rollbackGate.release.complete(null);
                prepareResult.completeExceptionally(new IllegalStateException("test cleanup"));

                var result = move.get(5, TimeUnit.SECONDS);
                assertEquals(ZLinkFrameworkRelocationOutcome.BLOCKED, result.outcome());
                assertEquals(ZLinkFrameworkRelocationReason.SHUTDOWN_REQUESTED, result.reason());
                closed.get(5, TimeUnit.SECONDS);
            } finally {
                rollbackGate.release.complete(null);
                prepareResult.completeExceptionally(new IllegalStateException("test cleanup"));
            }
        }
    }

    @Test
    void directCloseAfterCompletedRelocationKeepsExistingResult() throws Exception {
        try (var hosts = new Hosts()) {
            hosts.createOnSource(Kind.SPOT_WIDE_SPOT, "room", "");
            var moved =
                    hosts.relocate(Duration.ofSeconds(30))
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
            assertEquals(ZLinkFrameworkRelocationOutcome.RELOCATED, moved.outcome());
            assertEquals(ZLinkFrameworkRelocationReason.NONE, moved.reason());

            hosts.source
                    .closeAsync(Duration.ofSeconds(30))
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            assertEquals(moved, hosts.source.status().relocationResult().orElseThrow());
        }

        try (var hosts = new Hosts()) {
            hosts.beginHeldCreationOnSource(Kind.ACTOR, "pending");
            try {
                var timedOut =
                        hosts.relocate(Duration.ofMillis(150))
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS);
                assertEquals(ZLinkFrameworkRelocationOutcome.BLOCKED, timedOut.outcome());
                assertEquals(ZLinkFrameworkRelocationReason.DEADLINE_EXCEEDED, timedOut.reason());

                var closed = hosts.source.closeAsync(Duration.ofSeconds(30)).toCompletableFuture();
                clearGates();
                closed.get(5, TimeUnit.SECONDS);
                assertEquals(timedOut, hosts.source.status().relocationResult().orElseThrow());
            } finally {
                clearGates();
            }
        }
    }

    @Test
    void directCloseStartsDrainingWhenItsBudgetEnds() throws Exception {
        try (var hosts = new Hosts()) {
            var id = hosts.createOnSource(Kind.SPOT_WIDE_SPOT, "source", "");
            var spots = ZLinkFrameworkRuntimeTestAccess.spots(hosts.source);
            var lane = ZLinkSpotRuntimeTestAccess.spotQueue(spots, id);
            var yielded = new CompletableFuture<Void>();
            var remote = new CompletableFuture<Void>();
            var resumed = new CompletableFuture<Void>();
            var hold = new CompletableFuture<Void>();
            var turn =
                    lane.enqueue(
                            () -> {
                                CompletionStage<Void> continuation =
                                        ZLinkSerialExecutionQueue.yieldCurrent(remote)
                                                .thenRun(
                                                        () -> {
                                                            resumed.complete(null);
                                                            try {
                                                                hold.get(10, TimeUnit.SECONDS);
                                                            } catch (Exception ignored) {
                                                            }
                                                        });
                                yielded.complete(null);
                                return continuation;
                            },
                            null);
            try {
                await(yielded);
                long next = ZLinkSerialExecutionQueueTestAccess.nextSequence(lane);
                var move = hosts.relocate(Duration.ofSeconds(30));
                awaitCondition(() -> ZLinkSerialExecutionQueueTestAccess.nextSequence(lane) > next);
                remote.complete(null);
                await(resumed);

                var closed = hosts.source.closeAsync(Duration.ofMillis(250));
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                while (hosts.source.status().state() != ZLinkFrameworkRuntimeState.DRAINING
                        && System.nanoTime() < deadline) {
                    Thread.sleep(10);
                }
                assertEquals(ZLinkFrameworkRuntimeState.DRAINING, hosts.source.status().state());
                hold.complete(null);
                Throwable closeFailure =
                        closed.toCompletableFuture()
                                .handle((ignored, failure) -> failure)
                                .get(5, TimeUnit.SECONDS);
                org.junit.jupiter.api.Assertions.assertNotNull(closeFailure);
                await(turn);
                move.toCompletableFuture().get(5, TimeUnit.SECONDS);
            } finally {
                hold.complete(null);
                remote.complete(null);
            }
        }
    }

    private void checkActorOrder(boolean relocate) throws Exception {
        try (var hosts = new Hosts()) {
            var id = hosts.createOnSource(Kind.ACTOR, "source", "");
            var actors = ZLinkFrameworkRuntimeTestAccess.actors(hosts.source);
            var lane = await(actors.actorRelocationLaneAsync(id));
            var entered = new CompletableFuture<Void>();
            var start = new CompletableFuture<Void>();
            var closing = new CompletableFuture<CompletionStage<Void>>();
            var rescue = new CompletableFuture<Void>();
            var turn =
                    actors.submitActorDispatch(
                            id,
                            () -> {
                                entered.complete(null);
                                try {
                                    start.get(10, TimeUnit.SECONDS);
                                } catch (Exception failure) {
                                    closing.completeExceptionally(failure);
                                    return CompletableFuture.failedFuture(failure);
                                }
                                var closed = hosts.source.closeAsync(Duration.ofSeconds(30));
                                closing.complete(closed);
                                return closed.toCompletableFuture()
                                        .applyToEither(rescue, done -> done);
                            });
            try {
                await(entered);
                long next = ZLinkSerialExecutionQueueTestAccess.nextSequence(lane);
                var move =
                        relocate
                                ? hosts.relocate(Duration.ofSeconds(30))
                                : CompletableFuture.<ZLinkFrameworkRelocationResult>completedFuture(
                                        null);
                if (relocate) {
                    awaitCondition(
                            () -> ZLinkSerialExecutionQueueTestAccess.nextSequence(lane) > next);
                }
                start.complete(null);
                var closed = await(closing);
                var result = move.toCompletableFuture().get(5, TimeUnit.SECONDS);
                if (relocate) {
                    assertEquals(ZLinkFrameworkRelocationOutcome.BLOCKED, result.outcome());
                    assertEquals(
                            ZLinkFrameworkRelocationReason.SHUTDOWN_REQUESTED, result.reason());
                }
                closed.toCompletableFuture().get(5, TimeUnit.SECONDS);
                await(turn);
            } finally {
                rescue.complete(null);
                start.complete(null);
            }
        }
    }

    private void checkUserSpotOrder(Kind kind) throws Exception {
        try (var hosts = new Hosts()) {
            var id = hosts.createOnSource(kind, "source", "");
            var spots = ZLinkFrameworkRuntimeTestAccess.spots(hosts.source);
            var lane = ZLinkSpotRuntimeTestAccess.spotQueue(spots, id);
            var entered = new CompletableFuture<Void>();
            var start = new CompletableFuture<Void>();
            var closing = new CompletableFuture<CompletionStage<Void>>();
            var rescue = new CompletableFuture<Void>();
            var turn =
                    lane.enqueue(
                            () -> {
                                entered.complete(null);
                                try {
                                    start.get(10, TimeUnit.SECONDS);
                                } catch (Exception failure) {
                                    closing.completeExceptionally(failure);
                                    return CompletableFuture.failedFuture(failure);
                                }
                                var closed = hosts.source.closeAsync(Duration.ofSeconds(30));
                                closing.complete(closed);
                                return rescue;
                            },
                            null);
            try {
                await(entered);
                long next = ZLinkSerialExecutionQueueTestAccess.nextSequence(lane);
                var move = hosts.relocate(Duration.ofSeconds(30));
                if (lane.sharedSpotGate() == null) {
                    awaitCondition(
                            () -> ZLinkSerialExecutionQueueTestAccess.nextSequence(lane) > next);
                } else {
                    await(hosts.sourceStore.relocatingPublished);
                    awaitCondition(
                            () -> ZLinkSerialExecutionQueueTestAccess.hasSharedGateWork(lane));
                }
                start.complete(null);
                var closed = await(closing);
                var result = move.toCompletableFuture().get(5, TimeUnit.SECONDS);
                assertEquals(ZLinkFrameworkRelocationOutcome.BLOCKED, result.outcome());
                assertEquals(ZLinkFrameworkRelocationReason.SHUTDOWN_REQUESTED, result.reason());
                rescue.complete(null);
                closed.toCompletableFuture().get(5, TimeUnit.SECONDS);
                await(turn);
            } finally {
                rescue.complete(null);
                start.complete(null);
            }
        }
    }

    @AfterEach
    void releaseGates() {
        clearGates();
    }

    @Test
    void directCloseDiscardsUnclaimedTargetPreparation() throws Exception {
        try (var hosts = new Hosts()) {
            var room = hosts.createOnSource(Kind.SPOT_WIDE_SPOT, "room", "");
            var incoming = hosts.createOnTarget(Kind.ACTOR, "incoming", "");

            var beforePrepare = hosts.holdBeforePrepareOnTarget(incoming);
            var joined = hosts.beginJoinFromTarget(incoming, room);
            await(beforePrepare.entered);

            var spots = ZLinkFrameworkRuntimeTestAccess.spots(hosts.source);
            var retire = ZLinkFrameworkRuntimeTestAccess.spotRetire(hosts.source);
            assertFalse(ZLinkSpotRuntimeTestAccess.isPrewarmEmpty(retire));
            assertEquals(
                    1, ZLinkSpotRuntimeTestAccess.membershipAdmissions(spots).snapshot().active());

            try {
                hosts.source
                        .closeAsync(Duration.ofSeconds(30))
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
                assertTrue(ZLinkSpotRuntimeTestAccess.isPrewarmEmpty(retire));
                assertEquals(
                        0,
                        ZLinkSpotRuntimeTestAccess.membershipAdmissions(spots).snapshot().active());
            } finally {
                beforePrepare.release.complete(null);
            }
            var outcome =
                    joined.toCompletableFuture()
                            .handle((completion, failure) -> completion)
                            .get(5, TimeUnit.SECONDS);
            assertFalse(outcome instanceof ZLinkActorJoinCompletion.Accepted);
        }
    }

    @Test
    void directCloseSettlesAcceptedTargetRelocation() throws Exception {
        try (var hosts = new Hosts()) {
            var room = hosts.createOnSource(Kind.SPOT_WIDE_SPOT, "room", "");
            var incoming = hosts.createOnTarget(Kind.ACTOR, "incoming", "");

            var restoreGate = gate("factory:" + incoming);
            var joined = hosts.beginJoinFromTarget(incoming, room);
            await(restoreGate.entered);

            var spots = ZLinkFrameworkRuntimeTestAccess.spots(hosts.source);
            var retire = ZLinkFrameworkRuntimeTestAccess.spotRetire(hosts.source);
            var closed = hosts.source.closeAsync(Duration.ofSeconds(30)).toCompletableFuture();
            try {
                awaitCondition(
                        () -> hosts.source.status().state() == ZLinkFrameworkRuntimeState.DRAINING);
                assertFalse(closed.isDone());
            } finally {
                restoreGate.release.complete(null);
            }

            closed.get(5, TimeUnit.SECONDS);
            assertTrue(ZLinkSpotRuntimeTestAccess.isPrewarmEmpty(retire));
            assertEquals(
                    0, ZLinkSpotRuntimeTestAccess.membershipAdmissions(spots).snapshot().active());
            var outcome =
                    joined.toCompletableFuture()
                            .handle((completion, failure) -> completion)
                            .get(5, TimeUnit.SECONDS);
            assertFalse(outcome instanceof ZLinkActorJoinCompletion.Accepted);
        }
    }

    @Test
    void shutdownForceStopsWithDeadlineExceededWhenPreReadyAbortFails() throws Exception {
        var prepareEntered = new CompletableFuture<Void>();
        var prepareResult = new CompletableFuture<ServiceWireV1.ServiceRecord>();
        try (var hosts =
                new Hosts(
                        null,
                        node ->
                                (ZLinkInternalMeshNode)
                                        Proxy.newProxyInstance(
                                                ZLinkInternalMeshNode.class.getClassLoader(),
                                                new Class<?>[] {ZLinkInternalMeshNode.class},
                                                (proxy, method, args) -> {
                                                    if (method.getName()
                                                            .equals(
                                                                    "requestCanonicalRelocationPrepare")) {
                                                        prepareEntered.complete(null);
                                                        return prepareResult;
                                                    }
                                                    if (method.getName()
                                                            .equals(
                                                                    "sendCanonicalRelocationControl")) {
                                                        return CompletableFuture.failedFuture(
                                                                new IllegalStateException(
                                                                        "target abort transport closed"));
                                                    }
                                                    try {
                                                        return method.invoke(node, args);
                                                    } catch (InvocationTargetException failure) {
                                                        throw failure.getCause();
                                                    }
                                                }))) {
            var id = hosts.createOnSource(Kind.SPOT_WIDE_SPOT, "source", "");
            var spots = ZLinkFrameworkRuntimeTestAccess.spots(hosts.source);
            var lane = ZLinkSpotRuntimeTestAccess.spotQueue(spots, id);
            var move = hosts.relocate(Duration.ofSeconds(30)).toCompletableFuture();
            try {
                await(prepareEntered);
                var runs = new AtomicInteger();
                var released = new AtomicInteger();
                lane.enqueueMessage(
                        "held",
                        ignored -> true,
                        () -> new byte[] {1},
                        () -> {
                            runs.incrementAndGet();
                            return CompletableFuture.completedFuture(null);
                        },
                        released::incrementAndGet,
                        null);
                var quiescence = lane.awaitQuiescence().toCompletableFuture();
                assertFalse(quiescence.isDone());

                var stopped = hosts.source.shutdown(Duration.ofMillis(250)).toCompletableFuture();
                awaitCondition(() -> hosts.source.hostStop.forcing());
                prepareResult.completeExceptionally(
                        new IllegalStateException("prepare transport failed"));

                move.get(5, TimeUnit.SECONDS);
                var termination = stopped.get(5, TimeUnit.SECONDS);
                assertEquals(ZLinkFrameworkRuntimeState.STOPPED, hosts.source.status().state());
                assertEquals(ZLinkFrameworkTerminationOutcome.FORCE_STOPPED, termination.outcome());
                assertEquals(
                        ZLinkFrameworkTerminationReason.DEADLINE_EXCEEDED, termination.reason());
                assertFalse(lane.steady());
                quiescence.get(5, TimeUnit.SECONDS);
                assertEquals(1, released.get());
                assertEquals(0, runs.get());
            } finally {
                prepareResult.completeExceptionally(new IllegalStateException("test cleanup"));
            }
        }
    }
}
