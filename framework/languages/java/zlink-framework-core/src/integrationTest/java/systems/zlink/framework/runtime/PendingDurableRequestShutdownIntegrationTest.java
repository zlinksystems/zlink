package systems.zlink.framework.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.channels.ZLinkRouteMessageContext;
import systems.zlink.framework.channels.ZLinkRouteRequestHandler;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.host.ZLinkFrameworkTerminationOutcome;
import systems.zlink.framework.runtime.host.ZLinkFrameworkTerminationReason;
import systems.zlink.framework.runtime.host.ZLinkFrameworkTerminationResult;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

@Timeout(value = 40, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
final class PendingDurableRequestShutdownIntegrationTest {
    private static final String MESH = "pending-durable-shutdown";
    private static final RoutingId SOURCE_RID = RoutingId.from("pending-durable-source");
    private static final RoutingId CALLER_RID = RoutingId.from("pending-durable-caller");
    private static final RoutingId MISSING_RID = RoutingId.from("pending-durable-missing");
    private static final Duration SHUTDOWN_DEADLINE = Duration.ofSeconds(8);
    private static final AtomicReference<HandlerState> ACTIVE = new AtomicReference<>();

    public record Ping(String value) {}

    public record Pong(String value) {}

    private static final class HandlerState {
        final ZLinkInternalMeshNode sourceMesh;
        final CompletableFuture<Void> entered = new CompletableFuture<>();
        final CompletableFuture<Throwable> pendingFailure = new CompletableFuture<>();

        HandlerState(ZLinkInternalMeshNode sourceMesh) {
            this.sourceMesh = sourceMesh;
        }
    }

    public static final class HoldingNodeHandler implements ZLinkRouteRequestHandler<Ping, Pong> {
        @Override
        public CompletionStage<Pong> handle(Ping request, ZLinkRouteMessageContext context) {
            HandlerState state = ACTIVE.get();
            long missingGeneration = 1L;
            var joinRequest =
                    new ZLinkInternalMeshNode.CanonicalActorJoinRequest(
                            new ZLinkBackendActorRef(SOURCE_RID, "actor-1", 1L),
                            state.sourceMesh.lifecycleGeneration(),
                            1L,
                            1L,
                            MISSING_RID,
                            missingGeneration,
                            "spot-1",
                            1L,
                            1L,
                            1L,
                            false,
                            "JoinPayload",
                            "application/octet-stream",
                            new byte[] {1});
            CompletionStage<ZLinkInternalMeshNode.CanonicalActorJoinReply> pending =
                    state.sourceMesh.requestCanonicalActorJoin(joinRequest, Duration.ofSeconds(30));
            state.entered.complete(null);
            return pending.handle(
                    (reply, failure) -> {
                        state.pendingFailure.complete(failure);
                        return new Pong(failure == null ? "unexpected" : "failed");
                    });
        }
    }

    @Test
    void shutdownStopsPromptlyWhenAcceptedHandlerWaitsOnDisconnectedPeer() throws Exception {
        var sourceOptions = new DefaultZLinkFrameworkOptions();
        sourceOptions
                .addRouteMesh(MESH)
                .setRoutingId(SOURCE_RID)
                .listen("tcp://127.0.0.1:0")
                .addRouteRequestHandler(HoldingNodeHandler.class, Ping.class, Pong.class);

        var callerOptions = new DefaultZLinkFrameworkOptions();
        callerOptions.addRouteMesh(MESH).setRoutingId(CALLER_RID).listen("tcp://127.0.0.1:0");

        try (var source = ZLinkFrameworkRuntimeTestAccess.start(sourceOptions);
                var caller = ZLinkFrameworkRuntimeTestAccess.start(callerOptions)) {
            String sourceEndpoint =
                    source.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH).endpoint();
            ZLinkInternalMeshNode sourceMesh =
                    ZLinkFrameworkRuntimeTestAccess.meshNode(source, MESH);
            ZLinkInternalMeshNode callerMesh =
                    ZLinkFrameworkRuntimeTestAccess.meshNode(caller, MESH);
            sourceMesh.connectPeer(
                    "inproc://pending-durable-missing-" + System.nanoTime(), MISSING_RID);
            callerMesh.connectPeer(sourceEndpoint, SOURCE_RID);
            awaitPeerReady(callerMesh, SOURCE_RID);

            var state = new HandlerState(sourceMesh);
            ACTIVE.set(state);

            var call =
                    caller.route()
                            .requestToNode(MESH, SOURCE_RID, new Ping("go"))
                            .timeout(Duration.ofSeconds(15))
                            .submit(Pong.class)
                            .toCompletableFuture();
            state.entered.get(5, TimeUnit.SECONDS);
            assertFalse(state.pendingFailure.isDone());

            long startedNanos = System.nanoTime();
            ZLinkFrameworkTerminationResult termination =
                    source.shutdown(SHUTDOWN_DEADLINE)
                            .toCompletableFuture()
                            .get(SHUTDOWN_DEADLINE.toMillis() + 5_000L, TimeUnit.MILLISECONDS);
            long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedNanos);

            assertEquals(
                    ZLinkFrameworkTerminationOutcome.STOPPED,
                    termination.outcome(),
                    () ->
                            "expected STOPPED but got "
                                    + termination
                                    + " after "
                                    + elapsedMillis
                                    + " ms");
            assertEquals(ZLinkFrameworkTerminationReason.NONE, termination.reason());
            assertTrue(
                    elapsedMillis < 4_000L,
                    "shutdown should not wait for disconnected durable request timeout, took "
                            + elapsedMillis
                            + " ms");

            Throwable joinFailure = state.pendingFailure.get(2, TimeUnit.SECONDS);
            var framework = assertInstanceOf(ZLinkFrameworkException.class, unwrap(joinFailure));
            assertEquals(ZLinkFrameworkErrorKind.SHUTTING_DOWN, framework.kind());

            Pong pong = call.get(5, TimeUnit.SECONDS);
            assertEquals("failed", pong.value());
        } finally {
            ACTIVE.set(null);
        }
    }

    private static void awaitPeerReady(ZLinkInternalMeshNode node, RoutingId peer)
            throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (System.nanoTime() < deadline) {
            if (node.observePeerRoute(peer).ready()) {
                return;
            }
            Thread.sleep(10L);
        }
        throw new AssertionError("peer did not become ready: " + peer);
    }

    private static Throwable unwrap(Throwable failure) {
        Throwable current = failure;
        while (current.getCause() != null
                && (current instanceof java.util.concurrent.CompletionException
                        || current instanceof ExecutionException)) {
            current = current.getCause();
        }
        return current;
    }
}
