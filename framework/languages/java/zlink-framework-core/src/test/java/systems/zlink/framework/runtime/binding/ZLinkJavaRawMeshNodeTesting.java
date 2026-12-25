package systems.zlink.framework.runtime.binding;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceLivenessRegistry;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceTopologyRegistry;

import zlink.framework.service.v1.ServiceWireV1;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;

public final class ZLinkJavaRawMeshNodeTesting {
    private ZLinkJavaRawMeshNodeTesting() {}

    static ZLinkJavaRawMeshNode create(
            String name,
            ZLinkJavaRawServicePort port,
            RouterSocket router,
            ZLinkServiceNodeDescriptor descriptor,
            ZLinkServiceTopologyRegistry topology,
            Map<RoutingId, Long> routes,
            Executor dispatch) {
        return new ZLinkJavaRawMeshNode(
                name,
                System::currentTimeMillis,
                System::nanoTime,
                ZLinkServiceLivenessRegistry.DEFAULT_PROBE_INTERVAL,
                ZLinkServiceLivenessRegistry.DEFAULT_PEER_TIMEOUT,
                port,
                dispatch,
                router,
                descriptor,
                topology,
                routes);
    }

    static ZLinkJavaRawMeshNode create(
            Context context,
            String name,
            BiFunction<ZLinkServiceNodeDescriptor, ZLinkStateLane, ZLinkServiceTopologyRegistry>
                    topologyFactory) {
        return new ZLinkJavaRawMeshNode(
                name,
                System::currentTimeMillis,
                System::nanoTime,
                ZLinkServiceLivenessRegistry.DEFAULT_PROBE_INTERVAL,
                ZLinkServiceLivenessRegistry.DEFAULT_PEER_TIMEOUT,
                new ZLinkJavaRawServicePort(context),
                ZLinkProcessExecutionLanes.applicationLane(),
                null,
                null,
                null,
                Map.of(),
                topologyFactory);
    }

    /**
     * Gives this node's HELLO for the peer's selected route to Core. A raw peer calls this before
     * it sends ADMIT, because an ADMIT answers a HELLO of the same route (MeshNode §7.1).
     */
    static void submitHello(ZLinkJavaRawMeshNode node, RoutingId peer) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        node.observeTransportState(ZLinkJavaSocketReceivePoller.ROUTE_CHANGED);
        while (!node.isPeerTransportConnected(peer)) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) throw new AssertionError("Core did not select a route to " + peer);
            node.port.waitForReady(node.router, Duration.ofNanos(remaining));
            node.observeTransportState(ZLinkJavaSocketReceivePoller.ROUTE_CHANGED);
        }
        node.tickLiveness(System.nanoTime());
        node.helloExchanges.get(peer).submission().get(5, TimeUnit.SECONDS);
    }

    static systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord
            journal(byte[] payload) {
        return new systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec
                .WireRecord(ServiceWireV1.FrozenRecord.getDefaultInstance(), payload);
    }

    public static int observedCommand(byte[] head) {
        return ZLinkServiceM6AWireCodec.parseRecord(java.nio.ByteBuffer.wrap(head))
                .getCommandCase()
                .getNumber();
    }

    static ServiceWireV1.ServiceRecord record(byte[] head) {
        return ZLinkServiceM6AWireCodec.parseRecord(java.nio.ByteBuffer.wrap(head));
    }

    static systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode
                    .CanonicalRelocationControlHandler
            prepareHandler(PrepareHandler prepare) {
        return relocationHandler(
                prepare,
                (source, record, payload) -> {
                    throw new AssertionError(
                            "unexpected relocation control " + record.getCommandCase());
                });
    }

    static systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode
                    .CanonicalRelocationControlHandler
            controlHandler(ControlHandler control) {
        return relocationHandler(
                (source, sequence, prepare) -> {
                    throw new AssertionError("unexpected relocation prepare");
                },
                control);
    }

    private static systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode
                    .CanonicalRelocationControlHandler
            relocationHandler(PrepareHandler prepareHandler, ControlHandler controlHandler) {
        return new systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode
                .CanonicalRelocationControlHandler() {
            @Override
            public java.util.concurrent.CompletionStage<ServiceWireV1.ServiceRecord> claimPrepare(
                    systems.zlink.contracts.core.RoutingId source,
                    Long sequence,
                    ServiceWireV1.RelocationPrepare prepare,
                    java.time.Instant arrivedAt) {
                return prepareHandler.apply(source, sequence, prepare);
            }

            @Override
            public java.util.concurrent.CompletionStage<Void> handleRecord(
                    systems.zlink.contracts.core.RoutingId source,
                    ServiceWireV1.ServiceRecord record,
                    byte[] payload,
                    com.google.protobuf.ByteString frozenFieldBytes) {
                return controlHandler.apply(source, record, payload);
            }
        };
    }

    interface PrepareHandler {
        java.util.concurrent.CompletionStage<ServiceWireV1.ServiceRecord> apply(
                systems.zlink.contracts.core.RoutingId source,
                Long sequence,
                ServiceWireV1.RelocationPrepare prepare);
    }

    interface ControlHandler {
        java.util.concurrent.CompletionStage<Void> apply(
                systems.zlink.contracts.core.RoutingId source,
                ServiceWireV1.ServiceRecord record,
                byte[] payload);
    }

    /**
     * One-line admission state of a RouteMesh node for intermittent-failure messages: the local
     * descriptor revision, every HELLO exchange (route generation, snapshot revision, outstanding
     * submissions) and each admitted peer (route, ready, revision, channel weights). It reads the
     * owner state through the state lane with a short deadline and never throws.
     */
    public static String admissionDiagnostics(
            systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode meshNode) {
        if (!(meshNode instanceof ZLinkJavaRawMeshNode node)) {
            return "node=" + (meshNode == null ? "null" : meshNode.getClass().getName());
        }
        var out = new StringBuilder();
        var local = node.localDescriptor;
        out.append("local.revision=")
                .append(local == null ? "null" : local.descriptorRevision())
                .append(" local.channels=")
                .append(local == null ? "null" : local.channels());
        out.append(" selectedRoutes=").append(node.selectedRoutes);
        out.append(" exchanges=[");
        node.helloExchanges.forEach(
                (target, exchange) -> {
                    out.append(target)
                            .append("{generation=")
                            .append(exchange.routeGeneration())
                            .append(" snapshotRevision=")
                            .append(snapshotRevision(exchange))
                            .append(" helloDone=")
                            .append(done(exchange.submission()))
                            .append(" admitDone=")
                            .append(done(exchange.admitSubmission()))
                            .append("} ");
                });
        out.append("]");
        try {
            var peers =
                    java.util.concurrent.CompletableFuture.supplyAsync(
                                    () ->
                                            node.port.inStateLane(
                                                    () -> {
                                                        var peerText = new StringBuilder();
                                                        for (var peer : node.topology.peers()) {
                                                            var rid =
                                                                    peer.descriptor()
                                                                            .nodeRoutingId();
                                                            peerText.append(rid)
                                                                    .append("{connection=")
                                                                    .append(peer.connectionId())
                                                                    .append(" ready=")
                                                                    .append(
                                                                            node.topology.isReady(
                                                                                    rid))
                                                                    .append(" revision=")
                                                                    .append(
                                                                            peer.descriptor()
                                                                                    .descriptorRevision())
                                                                    .append(" channels=")
                                                                    .append(
                                                                            peer.descriptor()
                                                                                    .channels())
                                                                    .append("} ");
                                                        }
                                                        return peerText.toString();
                                                    }))
                            .get(2, java.util.concurrent.TimeUnit.SECONDS);
            out.append(" peers=[").append(peers).append("]");
        } catch (Exception failure) {
            out.append(" peers=unavailable(").append(failure).append(")");
        }
        return out.toString();
    }

    private static String done(java.util.concurrent.CompletableFuture<Void> future) {
        return future == null ? "none" : future.isDone() ? "done" : "pending";
    }

    private static Object snapshotRevision(ZLinkJavaRawMeshNode.HelloExchange exchange) {
        var snapshot = exchange.snapshot();
        return snapshot == null ? "none" : snapshot.descriptorRevision();
    }
}
