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

import java.util.Map;
import java.util.concurrent.Executor;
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
}
