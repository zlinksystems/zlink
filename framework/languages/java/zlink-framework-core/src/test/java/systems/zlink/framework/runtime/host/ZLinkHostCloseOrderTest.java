package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.assertEquals;

import static systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.await;
import static systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.awaitCondition;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.execution.ZLinkSerialExecutionQueueTestAccess;
import systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.Hosts;
import systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.Kind;
import systems.zlink.framework.runtime.spots.ZLinkSpotRuntimeTestAccess;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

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
}
