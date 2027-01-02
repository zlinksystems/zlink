package systems.zlink.framework.runtime.actors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceMessageFollowWireCodec;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

final class ZLinkActorTransferHandoffShutdownScheduleTest {
    @Test
    void retainRacingWithCloseBeforeRetirementScheduleCompletesWithoutRejectedExecution() {
        var handoff = new ZLinkActorTransferHandoff();
        try {
            var source = route("node-a", 11, 3);
            var targetFence = new CompletableFuture<ZLinkServiceM6BWireCodec.ActorRouteFence>();
            handoff.stageRelocationRouteAsync("mesh-b", source, ref("node-b", 7), targetFence)
                    .toCompletableFuture()
                    .orTimeout(5, TimeUnit.SECONDS)
                    .join();
            var staged = handoff.messageFollowSource(source).orElseThrow();
            staged.targetReady().whenComplete((ignored, failure) -> handoff.close());

            var removedCount = new AtomicInteger();
            handoff.retain(
                    source.actorId(),
                    "mesh-a",
                    ref("node-a", 11),
                    ref("node-c", 19),
                    "mesh-c",
                    Duration.ofSeconds(30),
                    ignored -> removedCount.incrementAndGet());

            assertEquals(0, handoff.messageFollowSourceCount());
            assertEquals(1, removedCount.get());
        } finally {
            handoff.close();
        }
    }

    @Test
    void commitRelocationRouteRacingWithCloseCompletesAndRetiresCleanly() {
        var handoffRef = new AtomicReference<ZLinkActorTransferHandoff>();
        var closeOnSchedule = new AtomicBoolean(true);
        var executor =
                new ScheduledThreadPoolExecutor(1) {
                    @Override
                    public ScheduledFuture<?> schedule(
                            Runnable command, long delay, TimeUnit unit) {
                        if (closeOnSchedule.compareAndSet(true, false)) {
                            handoffRef.get().close();
                        }
                        return super.schedule(command, delay, unit);
                    }
                };
        var handoff = new ZLinkActorTransferHandoff(executor);
        handoffRef.set(handoff);
        try {
            var source = route("node-a", 11, 3);
            var target = route("node-b", 12, 4);
            handoff.stageRelocationRouteAsync(
                            "mesh-b",
                            source,
                            ref("node-b", 7),
                            CompletableFuture.completedFuture(rawRoute(target)))
                    .toCompletableFuture()
                    .orTimeout(5, TimeUnit.SECONDS)
                    .join();

            handoff.commitRelocationRoute(source, Duration.ofSeconds(30));

            assertEquals(0, handoff.messageFollowSourceCount());
        } finally {
            handoff.close();
        }
    }

    @Test
    void commitRelocationRouteAsyncRacingWithCloseCompletesAndRetiresCleanly() {
        var handoffRef = new AtomicReference<ZLinkActorTransferHandoff>();
        var closeOnSchedule = new AtomicBoolean(true);
        var executor =
                new ScheduledThreadPoolExecutor(1) {
                    @Override
                    public ScheduledFuture<?> schedule(
                            Runnable command, long delay, TimeUnit unit) {
                        if (closeOnSchedule.compareAndSet(true, false)) {
                            handoffRef.get().close();
                        }
                        return super.schedule(command, delay, unit);
                    }
                };
        var handoff = new ZLinkActorTransferHandoff(executor);
        handoffRef.set(handoff);
        try {
            var source = route("node-a", 11, 3);
            var target = route("node-b", 12, 4);
            handoff.stageRelocationRouteAsync(
                            "mesh-b",
                            source,
                            ref("node-b", 7),
                            CompletableFuture.completedFuture(rawRoute(target)))
                    .toCompletableFuture()
                    .orTimeout(5, TimeUnit.SECONDS)
                    .join();

            handoff.commitRelocationRouteAsync(source, Duration.ofSeconds(30))
                    .toCompletableFuture()
                    .orTimeout(5, TimeUnit.SECONDS)
                    .join();

            assertEquals(0, handoff.messageFollowSourceCount());
        } finally {
            handoff.close();
        }
    }

    @Test
    void nonShutdownRejectionRetiresEntryAndRethrows() {
        var expected = new RejectedExecutionException("unexpected rejection");
        var executor =
                new ScheduledThreadPoolExecutor(1) {
                    @Override
                    public ScheduledFuture<?> schedule(
                            Runnable command, long delay, TimeUnit unit) {
                        throw expected;
                    }
                };
        try (var handoff = new ZLinkActorTransferHandoff(executor)) {
            var removedCount = new AtomicInteger();
            var thrown =
                    assertThrows(
                            RejectedExecutionException.class,
                            () ->
                                    handoff.retain(
                                            "actor",
                                            "mesh-a",
                                            ref("node-a", 11),
                                            ref("node-c", 19),
                                            "mesh-c",
                                            Duration.ofSeconds(30),
                                            ignored -> removedCount.incrementAndGet()));
            assertSame(expected, thrown);
            assertEquals(0, handoff.messageFollowSourceCount());
            assertEquals(1, removedCount.get());
        }
    }

    private static ZLinkServiceMessageFollowWireCodec.ActorRoute route(
            String node, long authorityGeneration, long leaseGeneration) {
        return new ZLinkServiceMessageFollowWireCodec.ActorRoute(
                "actor",
                7,
                RoutingId.from(node),
                authorityGeneration,
                authorityGeneration,
                leaseGeneration);
    }

    private static ZLinkBackendActorRef ref(String node, long generation) {
        return new ZLinkBackendActorRef(RoutingId.from(node), "actor", generation);
    }

    private static ZLinkServiceM6BWireCodec.ActorRouteFence rawRoute(
            ZLinkServiceMessageFollowWireCodec.ActorRoute route) {
        return new ZLinkServiceM6BWireCodec.ActorRouteFence(
                new ZLinkBackendActorRef(
                        route.targetNodeRid(), route.actorId(), route.objectGeneration()),
                route.targetNodeGeneration(),
                route.authorityOwnerGeneration(),
                route.ownerLeaseGeneration());
    }
}
