/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotDispatchInfo;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalAsyncSpotDispatchHandler;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

final class ZLinkJavaRawSpotEnqueueOwnershipTest {
    @Test
    void synchronousHandlerFailureBeforeHandoffClosesReceivedAndFailsAdmission() throws Exception {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            node.setRoutingId(RoutingId.from("owner"));
            var spots = (ZLinkJavaRawSpotNode) node.spotNode();
            var spot = (ZLinkJavaRawSpot) spots.createSpot();
            spot.setRoutingId("room");
            spot.onDispatchEvent(
                    new ZLinkInternalAsyncSpotDispatchHandler() {
                        @Override
                        public CompletionStage<Void> handleAsync(
                                ZLinkBackendSpotDispatchInfo info) {
                            return CompletableFuture.completedFuture(null);
                        }

                        @Override
                        public CompletionStage<Void> handleRoute(
                                ZLinkBackendReceived received, CompletableFuture<Void> admission) {
                            return CompletableFuture.completedFuture(null);
                        }
                    });
            var thrown = new IllegalStateException("before handoff");
            var fired = new AtomicBoolean();
            var closed = new AtomicInteger();
            var admission = new CompletableFuture<Void>();
            var received =
                    new ZLinkBackendReceived(
                            Optional.empty(),
                            Optional.of("room"),
                            Optional.empty(),
                            List.of(Message.from("payload")),
                            ignored -> {},
                            closed::incrementAndGet);
            try (var hook = ZLinkJavaRawSpotTestAccess.throwOnNextRouteOnce(spot, thrown, fired)) {
                var stage =
                        ZLinkJavaRawSpotTestAccess.enqueueRoute(spot, received, admission)
                                .toCompletableFuture();
                assertTrue(fired.get());
                assertTrue(stage.isCompletedExceptionally());
                assertTrue(admission.isCompletedExceptionally());
                assertSame(thrown, stage.exceptionNow());
                assertSame(thrown, admission.exceptionNow());
                assertEquals(1, closed.get());
            } finally {
                spot.close();
            }
        }
    }

    @Test
    void synchronousRelocatedFailureBeforeHandoffKeepsReceivedOpenForForwarding() throws Exception {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            node.setRoutingId(RoutingId.from("owner"));
            var spots = (ZLinkJavaRawSpotNode) node.spotNode();
            var spot = (ZLinkJavaRawSpot) spots.createSpot();
            spot.setRoutingId("room");
            spot.onDispatchEvent(
                    new ZLinkInternalAsyncSpotDispatchHandler() {
                        @Override
                        public CompletionStage<Void> handleAsync(
                                ZLinkBackendSpotDispatchInfo info) {
                            return CompletableFuture.completedFuture(null);
                        }

                        @Override
                        public CompletionStage<Void> handleRoute(
                                ZLinkBackendReceived received, CompletableFuture<Void> admission) {
                            return CompletableFuture.completedFuture(null);
                        }
                    });
            var thrown = new ZLinkSerialExecutionQueue.RelocatedOwnerException();
            var fired = new AtomicBoolean();
            var closed = new AtomicInteger();
            var admission = new CompletableFuture<Void>();
            var received =
                    new ZLinkBackendReceived(
                            Optional.empty(),
                            Optional.of("room"),
                            Optional.empty(),
                            List.of(Message.from("payload")),
                            ignored -> {},
                            closed::incrementAndGet);
            try (var hook = ZLinkJavaRawSpotTestAccess.throwOnNextRouteOnce(spot, thrown, fired)) {
                var stage =
                        ZLinkJavaRawSpotTestAccess.enqueueRoute(spot, received, admission)
                                .toCompletableFuture();
                assertTrue(fired.get());
                assertTrue(stage.isCompletedExceptionally());
                assertTrue(admission.isCompletedExceptionally());
                assertSame(thrown, stage.exceptionNow());
                assertEquals(0, closed.get());
            } finally {
                received.close();
                spot.close();
            }
        }
    }
}
