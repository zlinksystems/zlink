package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.sockets.ReceiveFlowState;
import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;

import java.time.Duration;
import java.util.OptionalLong;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

final class ZLinkJavaRawMeshNodeInfrastructureProgressTest {
    @Test
    void reverseControlAdmissionDoesNotHoldOtherPeerReceive() throws Exception {
        var sourceRid = RoutingId.from("infra-progress-source");
        var pausedRid = RoutingId.from("infra-progress-paused");
        var otherRid = RoutingId.from("infra-progress-other");
        String sourceEndpoint = "inproc://infra-source-" + System.nanoTime();
        String pausedEndpoint = "inproc://infra-paused-" + System.nanoTime();
        try (var context = Zlink.createContext();
                var pausedPort = new ZLinkJavaRawServicePort(context);
                var paused = pausedPort.openRouter(pausedRid);
                var source = new ZLinkJavaRawMeshNode(context, "infra-progress");
                var other = new ZLinkJavaRawMeshNode(context, "infra-progress")) {
            paused.setRoutingId(pausedRid);
            paused.options().recvHwm(1);
            paused.options().receiveFlowState(ReceiveFlowState.PAUSED);
            paused.bind(pausedEndpoint);
            source.setRoutingId(sourceRid);
            source.setBind(sourceEndpoint);
            source.start();
            var router = source.router;
            router.options().sendHwm(1);
            source.connectPeer(pausedEndpoint, pausedRid);
            await(() -> !router.routesSnapshot().isEmpty());

            var frames =
                    ZLinkJavaRawMeshNode.encodeLiveness(
                            zlink.framework.service.v1.ServiceWireV1.ServiceRecord.CommandCase
                                    .LIVENESS_PROBE,
                            1L);
            var fill = source.sendLiveness(pausedRid, frames);
            var pending = source.sendLiveness(pausedRid, frames);
            assertFalse(pending.toCompletableFuture().isDone(), pending.toString());

            other.setRoutingId(otherRid);
            other.setBind("inproc://infra-other-" + System.nanoTime());
            other.start();
            other.connectPeer(sourceEndpoint, sourceRid);
            await(() -> source.isPeerTransportConnected(otherRid));
            assertFalse(pending.toCompletableFuture().isDone());
            paused.options().receiveFlowState(ReceiveFlowState.RUNNING);
            await(
                    () -> {
                        try (var inbound = pausedPort.receiveNow(paused)) {
                            // Closing a present record releases the receive storage.
                        }
                        return pending.toCompletableFuture().isDone()
                                && fill.toCompletableFuture().isDone();
                    });
            pending.toCompletableFuture().get(2, TimeUnit.SECONDS);
            fill.toCompletableFuture().get(2, TimeUnit.SECONDS);
        }
    }

    private static void await(BooleanSupplier ready) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();
        while (!ready.getAsBoolean()) {
            if (System.nanoTime() >= deadline)
                throw new AssertionError("infrastructure did not progress");
            Thread.sleep(1);
        }
    }

    @Test
    void exhaustedOrdinaryPermitEndsReceiveTurnBeforeNextInfrastructureTurn() throws Exception {
        var queue =
                systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueueTesting
                        .withMemoryLimit(
                                ZLinkApplicationJobQueueProfile.BALANCED,
                                OptionalLong.of(1),
                                new ZLinkApplicationJobQueue.ProcessorCandidates(
                                        1, null, null, null),
                                100,
                                0,
                                4096L);
        var held =
                queue.acquire(
                                systems.zlink.framework.runtime.internal.dispatch
                                        .ZLinkApplicationJobQueue.Origin.REMOTE)
                        .toCompletableFuture()
                        .join();
        held.queued();
        var executor = Executors.newSingleThreadExecutor();
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "infra-progress")) {
            node.setApplicationJobQueue(queue);
            node.pumpForTest(executor);
            var ticks = new AtomicInteger();
            // No socket is needed: a pre-receive permit must prevent native receive.
            var round =
                    executor.submit(
                            () -> {
                                node.drainIngressBatchForTest(null);
                                node.tickLiveness(System.nanoTime());
                                ticks.incrementAndGet();
                                return null;
                            });
            round.get(1, TimeUnit.SECONDS);
            assertEquals(1, ticks.get());
            node.drainIngressBatchForTest(null);
            assertEquals(1, queue.snapshot().capacityWaitCount());
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(2, TimeUnit.SECONDS));
            held.close();
            queue.close();
        }
    }
}
