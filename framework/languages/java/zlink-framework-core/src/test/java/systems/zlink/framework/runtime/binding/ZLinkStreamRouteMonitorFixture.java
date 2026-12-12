package systems.zlink.framework.runtime.binding;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.eventing.MonitorEventType;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendStreamErrorHandler;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendStreamSocket;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.runtime.framework.FrameworkStreamOperations;

import java.util.List;

public final class ZLinkStreamRouteMonitorFixture implements AutoCloseable {
    private final Context context = Zlink.createContext();
    private final ZLinkJavaStreamSocket socket;

    public ZLinkStreamRouteMonitorFixture() {
        this(FrameworkStreamOperations::send);
    }

    public ZLinkStreamRouteMonitorFixture(FrameworkStreamOperations.Access admission) {
        socket = new ZLinkJavaStreamSocket(
                context.createStreamSocket(), new ZLinkStateLane(), admission);
    }

    public ZLinkBackendStreamSocket socket() {
        return socket;
    }

    public void deliverDisconnect(RoutingId rid, ZLinkBackendStreamErrorHandler handler) {
        var event =
                ZLinkJavaStreamSocketUnreliableRouteTest.event(MonitorEventType.DISCONNECTED, rid);
        socket.receiveMonitorEvents(
                        ZLinkJavaStreamSocketUnreliableRouteTest.monitorOf(List.of(event)), handler)
                .toCompletableFuture()
                .join();
    }

    @Override
    public void close() {
        try (context; socket) {
            // Close the STREAM socket before its context.
        }
    }
}
