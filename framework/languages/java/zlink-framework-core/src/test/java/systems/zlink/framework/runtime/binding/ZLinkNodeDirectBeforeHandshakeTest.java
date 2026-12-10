package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.channels.ZLinkRouteMessageContext;
import systems.zlink.framework.channels.ZLinkRouteRequestHandler;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerState;
import systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

final class ZLinkNodeDirectBeforeHandshakeTest {
    @Test
    void descriptorBackedObjectClientIsNotFoundBeforeHandshake() {
        observeBeforeHandshake(ZLinkMeshNodeObjectRole.CLIENT, true);
    }

    @Test
    void descriptorBackedObjectServerKeepsConnectionResultBeforeHandshake() {
        observeBeforeHandshake(ZLinkMeshNodeObjectRole.SERVER, true);
    }

    @Test
    void manualEndpointOnlyObjectClientKeepsConnectionResultBeforeHandshake() {
        observeBeforeHandshake(ZLinkMeshNodeObjectRole.CLIENT, false);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void nodeRequestWaitsForKnownDescriptorWithinItsDeadline(boolean connectBeforeDeadline)
            throws Exception {
        String mesh = "descriptor-wait";
        var targetRid = RoutingId.from("descriptor-wait-target");
        var timeout = Duration.ofSeconds(5);
        var targetOptions = new DefaultZLinkFrameworkOptions();
        targetOptions.configureLocations().setOwnerLeaseFencingMargin(Duration.ofNanos(1));
        targetOptions
                .addRouteMesh(mesh)
                .listen("tcp://127.0.0.1:0")
                .setRoutingId(targetRid)
                .addRouteRequestHandler(Echo.class, Probe.class, Probe.class);
        var sourceOptions = new DefaultZLinkFrameworkOptions();
        sourceOptions.addRouteMesh(mesh).listen("tcp://127.0.0.1:0");

        try (var target = ZLinkFrameworkRuntimeTestAccess.start(targetOptions);
                var source = ZLinkFrameworkRuntimeTestAccess.start(sourceOptions)) {
            String endpoint = target.listenerStatus(ZLinkListenerKind.ROUTE_MESH, mesh).endpoint();
            var targetNode = ZLinkFrameworkRuntimeTestAccess.meshNode(target, mesh);
            var sourceNode =
                    (ZLinkJavaRawMeshNode) ZLinkFrameworkRuntimeTestAccess.meshNode(source, mesh);
            sourceNode
                    .observePeerAdmissionExpectation(
                            targetRid,
                            endpoint,
                            targetNode.lifecycleGeneration(),
                            ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY,
                            ZLinkMeshNodeObjectRole.SERVER)
                    .toCompletableFuture()
                    .join();
            assertTrue(sourceNode.peers().isEmpty());
            var operations = sourceNode.operationRegistry();
            assertEquals(0, operations.pendingCount());

            var request =
                    source.route()
                            .requestToNode(mesh, targetRid, new Probe("waiting"))
                            .timeout(timeout)
                            .submit(Probe.class);
            var completion = request.toCompletableFuture();
            if (connectBeforeDeadline) {
                long guard = System.nanoTime() + timeout.toNanos();
                while (operations.pendingCount() == 0 && !completion.isDone()) {
                    assertTrue(
                            System.nanoTime() < guard, "request did not reach its operation owner");
                    Thread.sleep(1);
                }
                assertFalse(
                        request.admitted().toCompletableFuture().isDone() && !completion.isDone());
                sourceNode.connectPeer(endpoint, targetRid);
                assertEquals(
                        new Probe("waiting"),
                        completion.get(timeout.toMillis(), TimeUnit.MILLISECONDS));
            } else {
                // Submit and Completion §§5 and 9 include the admission wait in the deadline.
                var failure =
                        assertThrows(
                                ExecutionException.class,
                                () ->
                                        completion.get(
                                                timeout.multipliedBy(2).toMillis(),
                                                TimeUnit.MILLISECONDS));
                assertEquals(
                        ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                        assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            }
            assertEquals(0, operations.pendingCount());
        }
    }

    public record Probe(String value) {}

    public static final class Echo implements ZLinkRouteRequestHandler<Probe, Probe> {
        @Override
        public CompletionStage<Probe> handle(Probe request, ZLinkRouteMessageContext context) {
            return CompletableFuture.completedFuture(request);
        }
    }

    private void observeBeforeHandshake(ZLinkMeshNodeObjectRole role, boolean descriptorKnown) {
        try (var context = Zlink.createContext();
                var source = new ZLinkJavaRawMeshNode(context, "repro-1826");
                var target = new ZLinkJavaRawMeshNode(context, "repro-1826")) {
            var targetRid = RoutingId.from("z-target");
            String endpoint = "inproc://repro-1826-target-" + role;
            target.setRoutingId(targetRid);
            target.setBind(endpoint);
            target.setObjectRole(role);
            // Keep the actual target configured but unstarted: no HELLO can race this probe.
            source.setRoutingId(RoutingId.from("a-source"));
            source.setBind("inproc://repro-1826-source-" + role);
            source.start();
            if (descriptorKnown) {
                source.observePeerAdmissionExpectation(
                                targetRid,
                                endpoint,
                                1,
                                ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY,
                                role)
                        .toCompletableFuture()
                        .join();
            }
            source.connectPeer(endpoint, targetRid);
            assertEquals(MeshPeerState.CONNECTING, source.peers().getFirst().state());
            var classification = source.spotNode().classifyNodeSendTarget(targetRid);
            try (var packet = Message.from("repro")) {
                var submission = source.spotNode().sendToNode(targetRid, List.of(packet));
                assertTrue(submission.toCompletableFuture().isDone());
                var failure =
                        assertThrows(
                                CompletionException.class,
                                () -> submission.toCompletableFuture().join());
                assertInstanceOf(ZlinkSubmitException.class, failure.getCause());
                assertEquals(
                        SubmitResult.NOT_CONNECTED,
                        ((ZlinkSubmitException) failure.getCause()).getResult());
            }
            if (descriptorKnown && role == ZLinkMeshNodeObjectRole.CLIENT) {
                assertEquals(Optional.of(ZLinkOneWayCalls.TARGET_NOT_FOUND), classification);
                source.forgetPeerAdmissionExpectation(targetRid).toCompletableFuture().join();
                assertTrue(source.spotNode().classifyNodeSendTarget(targetRid).isEmpty());
            } else {
                assertTrue(classification.isEmpty());
            }
        }
    }
}
