package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.locations.ZLinkAutoConnectPeer;
import systems.zlink.framework.runtime.internal.locations.ZLinkAutoConnectType;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

final class ZLinkJavaRawMeshNodeDescriptorPortLaneTest {
    @Test
    void descriptorTurnsDoNotWaitForPortLane() throws Exception {
        var localRid = RoutingId.from("descriptor-port-lane-local");
        var peerRid = RoutingId.from("descriptor-port-lane-peer");
        var releasePort = new CountDownLatch(1);
        var portEntered = new CountDownLatch(1);
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            node.setRoutingId(localRid);
            node.setBind("inproc://descriptor-port-lane-" + System.nanoTime());
            node.start();
            node.observePeerAdmissionExpectation(
                            peerRid, "inproc://peer", 1, "plain", ZLinkMeshNodeObjectRole.NONE)
                    .toCompletableFuture()
                    .get(2, TimeUnit.SECONDS);

            node.port
                    .stateLane()
                    .runAsync(
                            () -> {
                                portEntered.countDown();
                                await(releasePort);
                                return null;
                            });
            assertTrue(portEntered.await(2, TimeUnit.SECONDS));

            var refresh =
                    callWithin100ms(
                            () ->
                                    node.refreshSessionFences(
                                            List.of(
                                                    new ZLinkAutoConnectPeer(
                                                            ZLinkAutoConnectType.ROUTE_MESH,
                                                            "mesh",
                                                            peerRid,
                                                            null,
                                                            "inproc://peer",
                                                            1,
                                                            ZLinkFrameworkRuntimeState.SERVING,
                                                            2,
                                                            Map.of(),
                                                            List.of(),
                                                            "owner",
                                                            3,
                                                            null),
                                                    new ZLinkAutoConnectPeer(
                                                            ZLinkAutoConnectType.ROUTE_MESH,
                                                            "mesh",
                                                            localRid,
                                                            null,
                                                            "inproc://local",
                                                            1,
                                                            ZLinkFrameworkRuntimeState.SERVING,
                                                            1,
                                                            Map.of(),
                                                            List.of(),
                                                            "local-owner",
                                                            1,
                                                            null)),
                                            null));
            var second =
                    callWithin100ms(
                            () -> {
                                var started = new CountDownLatch(1);
                                var secondTurn =
                                        node.runDescriptorTurn(
                                                () -> {
                                                    started.countDown();
                                                    return CompletableFuture.completedStage(null);
                                                });
                                assertTrue(started.await(100, TimeUnit.MILLISECONDS));
                                return secondTurn;
                            });

            assertTrue(!refresh.isDone(), "refresh must await its posted port work");
            assertTrue(second.isDone(), "second descriptor turn must finish while port work waits");
            releasePort.countDown();
            refresh.toCompletableFuture().get(2, TimeUnit.SECONDS);
            second.toCompletableFuture().get(2, TimeUnit.SECONDS);

            assertTrue(node.sessionFenceCurrent(peerRid, 2, "owner", 3));
            assertTrue(!node.sessionFenceCurrent(peerRid, 2, "owner", 4));
        } finally {
            releasePort.countDown();
        }
    }

    private static CompletableFuture<Void> callWithin100ms(
            java.util.concurrent.Callable<java.util.concurrent.CompletionStage<Void>> call)
            throws Exception {
        var future = new java.util.concurrent.FutureTask<>(call::call);
        var thread = new Thread(future, "descriptor-port-lane-test-caller");
        thread.start();
        return future.get(100, TimeUnit.MILLISECONDS).toCompletableFuture();
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(5, TimeUnit.SECONDS));
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError(interrupted);
        }
    }
}
