/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.actors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode;
import systems.zlink.framework.execution.ZLinkExecutionLanePolicy;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;
import systems.zlink.framework.runtime.locations.ZLinkLocationLifecycle;
import systems.zlink.framework.runtime.locations.ZLinkLocationRuntime;
import systems.zlink.framework.runtime.locations.ZLinkLocationStoreOutageTest;
import systems.zlink.framework.runtime.locations.ZLinkTimerAdmissionTestRuntime;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;
import systems.zlink.framework.runtime.spots.ZLinkSpotSerialExecutor;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotContext;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;

final class ZLinkActorPausedExecutionContractTest {

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void actorIncarnationExecutionDeliversStartedCompletionWhenPausedBetweenReads(
            boolean pauseSpotRuntime) throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        AtomicLong actorNow = new AtomicLong(100);
        AtomicBoolean stallActorAfterFirstRead = new AtomicBoolean();
        ZLinkLocationRuntime actorLocations =
                startRuntime("actor-paused-owner", actorNow, stallActorAfterFirstRead);
        AtomicLong spotNow = new AtomicLong(100);
        AtomicBoolean unusedSpotStall = new AtomicBoolean();
        ZLinkLocationRuntime spotLocations =
                startRuntime("spot-paused-owner", spotNow, unusedSpotStall);
        ZLinkSerialExecutionQueue spotQueue =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        ZLinkSpotSerialExecutor serials =
                new ZLinkSpotSerialExecutor(
                        spotQueue, executor, executor, ZLinkUserSpotExecutionMode.SPOT_WIDE, false);
        try {
            ZLinkLocationRuntime.Execution spotExecution =
                    ZLinkLocationStoreOutageTest.objectExecution(
                            spotLocations, () -> true, spotQueue::discardApplications);
            ZLinkSpotCloseCallAccess.executionPolicy(spotQueue, spotExecution);
            spotExecution.ready().toCompletableFuture().get(5, TimeUnit.SECONDS);

            ActorFixture fixture = createActorRuntime(actorLocations, serials, "actor-1");
            var turn =
                    fixture.actors()
                            .dispatches
                            .prepareAsync("actor-1")
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);

            CountDownLatch workerStarted = new CountDownLatch(1);
            CountDownLatch releaseWorker = new CountDownLatch(1);
            AtomicReference<String> delivered = new AtomicReference<>();

            CompletableFuture<Void> completed =
                    fixture.actors()
                            .dispatches
                            .enqueue(
                                    turn,
                                    () ->
                                            ZLinkSerialExecutionQueue.manageCurrent(
                                                            CompletableFuture.supplyAsync(
                                                                    () -> {
                                                                        workerStarted.countDown();
                                                                        awaitLatch(releaseWorker);
                                                                        return "actor-ok";
                                                                    }))
                                                    .thenAccept(delivered::set))
                            .toCompletableFuture();

            assertTrue(workerStarted.await(5, TimeUnit.SECONDS));
            if (pauseSpotRuntime) {
                ZLinkTimerAdmissionTestRuntime.stall(spotLocations, spotNow);
            } else {
                stallActorAfterFirstRead.set(true);
            }
            releaseWorker.countDown();

            completed.get(5, TimeUnit.SECONDS);
            assertEquals("actor-ok", delivered.get());
        } finally {
            spotQueue.close();
            actorLocations.close();
            spotLocations.close();
            executor.shutdownNow();
        }
    }

    @Test
    void actorIncarnationExecutionStillRejectsSealedJoinCompletionWhilePaused() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        AtomicLong now = new AtomicLong(100);
        AtomicBoolean unused = new AtomicBoolean();
        ZLinkLocationRuntime locations = startRuntime("actor-sealed-owner", now, unused);
        ZLinkSerialExecutionQueue spotQueue =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        ZLinkSpotSerialExecutor serials =
                new ZLinkSpotSerialExecutor(
                        spotQueue, executor, executor, ZLinkUserSpotExecutionMode.SPOT_WIDE, false);
        try {
            ZLinkLocationRuntime.Execution spotExecution =
                    ZLinkLocationStoreOutageTest.objectExecution(
                            locations, () -> true, spotQueue::discardApplications);
            ZLinkSpotCloseCallAccess.executionPolicy(spotQueue, spotExecution);
            spotExecution.ready().toCompletableFuture().get(5, TimeUnit.SECONDS);

            ActorFixture fixture = createActorRuntime(locations, serials, "actor-sealed");
            var turn =
                    fixture.actors()
                            .dispatches
                            .prepareAsync("actor-sealed")
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);

            CountDownLatch workerStarted = new CountDownLatch(1);
            CountDownLatch releaseWorker = new CountDownLatch(1);

            CompletableFuture<Void> completed =
                    fixture.actors()
                            .dispatches
                            .enqueue(
                                    turn,
                                    () ->
                                            ZLinkSerialExecutionQueue.manageCurrent(
                                                            CompletableFuture.supplyAsync(
                                                                    () -> {
                                                                        workerStarted.countDown();
                                                                        awaitLatch(releaseWorker);
                                                                        return "ignored";
                                                                    }))
                                                    .thenAccept(ignored -> {}))
                            .toCompletableFuture();

            assertTrue(workerStarted.await(5, TimeUnit.SECONDS));
            ZLinkTimerAdmissionTestRuntime.stall(locations, now);
            fixture.context().sealDeferredJoin();
            releaseWorker.countDown();

            ExecutionException error =
                    assertThrows(
                            ExecutionException.class, () -> completed.get(5, TimeUnit.SECONDS));
            assertInstanceOf(ZLinkActorJoinCompletionSealedException.class, error.getCause());
        } finally {
            spotQueue.close();
            locations.close();
            executor.shutdownNow();
        }
    }

    private record ActorFixture(
            ZLinkActorRuntime actors, ZLinkActorRuntime.DefaultActorContext context) {}

    private static ZLinkLocationRuntime startRuntime(
            String owner, AtomicLong now, AtomicBoolean stallAfterFirstRead) {
        LongSupplier clock =
                () -> {
                    long current = now.get();
                    if (stallAfterFirstRead.compareAndSet(true, false)) {
                        now.addAndGet(ZLinkTimerAdmissionTestRuntime.STALL.toNanos());
                    }
                    return current;
                };
        ZLinkLocationRuntime runtime = ZLinkTimerAdmissionTestRuntime.createWithClock(owner, clock);
        runtime.start(RoutingId.from("node")).toCompletableFuture().join();
        return runtime;
    }

    private static ActorFixture createActorRuntime(
            ZLinkLocationRuntime locations, ZLinkSpotSerialExecutor serials, String actorId) {
        ZLinkInternalSpotNode node =
                (ZLinkInternalSpotNode)
                        Proxy.newProxyInstance(
                                ZLinkInternalSpotNode.class.getClassLoader(),
                                new Class<?>[] {ZLinkInternalSpotNode.class},
                                (proxy, method, args) ->
                                        switch (method.getName()) {
                                            case "routingId" -> RoutingId.from("node");
                                            case "destroyActor" ->
                                                    CompletableFuture.completedFuture(null);
                                            default -> throw new AssertionError(method);
                                        });
        ZLinkActorRuntime actors =
                new ZLinkActorRuntime(
                        node, Map.of(), Duration.ofSeconds(5), new ZLinkJsonMessageSerializer());
        actors.setMeshName("mesh");
        actors.setLocationLifecycle(new ZLinkLocationLifecycle(locations));
        ZLinkSpot<ZLinkActor> spot =
                new ZLinkSpot<>() {
                    @Override
                    public ZLinkSpotContext context() {
                        return null;
                    }

                    @Override
                    public CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
                        return CompletableFuture.completedFuture(null);
                    }

                    @Override
                    public CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
                        return CompletableFuture.completedFuture(null);
                    }
                };
        var ref = new ZLinkBackendActorRef(RoutingId.from("node"), actorId, 1);
        var context = actors.new DefaultActorContext(ref);
        ZLinkActor actor = () -> context;
        context.setActor(actor);
        actors.actorRegistry.register(actorId, "type", actor, context);
        context.markJoined(ref, "spot", spot);
        actors.setActorDispatchTargetResolver(
                id ->
                        CompletableFuture.completedFuture(
                                new ZLinkActorDispatchTarget.ActivationSnapshot(serials, context)));
        actors.confirmReady(actorId, null).toCompletableFuture().join();
        return new ActorFixture(actors, context);
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            assertTrue(latch.await(5, TimeUnit.SECONDS));
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError(interrupted);
        }
    }
}
