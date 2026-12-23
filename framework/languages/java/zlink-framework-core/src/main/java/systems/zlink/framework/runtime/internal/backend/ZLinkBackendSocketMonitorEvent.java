package systems.zlink.framework.runtime.internal.backend;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.eventing.MonitorEventFlags;
import systems.zlink.contracts.eventing.MonitorEventType;

import java.util.Optional;

public record ZLinkBackendSocketMonitorEvent(
        MonitorEventType eventType,
        String event,
        Optional<RoutingId> routingId,
        String localAddress,
        String remoteAddress,
        int flags,
        long value,
        long connectionId) {
    public ZLinkBackendSocketMonitorEvent(
            MonitorEventType eventType,
            Optional<RoutingId> routingId,
            String localAddress,
            String remoteAddress,
            int flags,
            long value,
            long connectionId) {
        this(
                eventType,
                eventType == null ? "" : eventType.name(),
                routingId,
                localAddress,
                remoteAddress,
                flags,
                value,
                connectionId);
    }

    public ZLinkBackendSocketMonitorEvent(
            String event,
            Optional<RoutingId> routingId,
            String localAddress,
            String remoteAddress,
            int flags,
            long value,
            long connectionId) {
        this(
                parseEventType(event),
                event,
                routingId,
                localAddress,
                remoteAddress,
                flags,
                value,
                connectionId);
    }

    public ZLinkBackendSocketMonitorEvent(
            String event,
            Optional<RoutingId> routingId,
            String localAddress,
            String remoteAddress,
            int flags,
            long value) {
        this(event, routingId, localAddress, remoteAddress, flags, value, 0L);
    }

    public ZLinkBackendSocketMonitorEvent(
            String event,
            Optional<RoutingId> routingId,
            String localAddress,
            String remoteAddress,
            int flags) {
        this(event, routingId, localAddress, remoteAddress, flags, 0, 0L);
    }

    public ZLinkBackendSocketMonitorEvent(
            String event,
            Optional<RoutingId> routingId,
            String localAddress,
            String remoteAddress) {
        this(event, routingId, localAddress, remoteAddress, 0, 0, 0L);
    }

    /**
     * Whether a connection became ready. A CONNECTION_READY without the edge flag only reports the
     * ready count, and Core also sends it when a connection ends.
     */
    public boolean isReadyEdge() {
        return eventType == MonitorEventType.CONNECTION_READY
                && (flags & MonitorEventFlags.CONNECTION_READY_EDGE.mask()) != 0;
    }

    private static MonitorEventType parseEventType(String event) {
        if (event == null || event.isBlank()) {
            return null;
        }
        try {
            return MonitorEventType.valueOf(event);
        } catch (IllegalArgumentException ignored) {
            return switch (event) {
                case "Connected" -> MonitorEventType.CONNECTED;
                case "ConnectDelayed" -> MonitorEventType.CONNECT_DELAYED;
                case "ConnectRetried" -> MonitorEventType.CONNECT_RETRIED;
                case "Listening" -> MonitorEventType.LISTENING;
                case "BindFailed" -> MonitorEventType.BIND_FAILED;
                case "Accepted" -> MonitorEventType.ACCEPTED;
                case "AcceptFailed" -> MonitorEventType.ACCEPT_FAILED;
                case "Closed" -> MonitorEventType.CLOSED;
                case "CloseFailed" -> MonitorEventType.CLOSE_FAILED;
                case "Disconnected" -> MonitorEventType.DISCONNECTED;
                case "MonitorStopped" -> MonitorEventType.MONITOR_STOPPED;
                case "HandshakeFailedNoDetail" -> MonitorEventType.HANDSHAKE_FAILED_NO_DETAIL;
                case "ConnectionReady" -> MonitorEventType.CONNECTION_READY;
                case "HandshakeFailedProtocol" -> MonitorEventType.HANDSHAKE_FAILED_PROTOCOL;
                case "HandshakeFailedAuth" -> MonitorEventType.HANDSHAKE_FAILED_AUTH;
                case "PeerWeightChanged" -> MonitorEventType.PEER_WEIGHT_CHANGED;
                case "SendFlowPaused" -> MonitorEventType.SEND_FLOW_PAUSED;
                case "SendFlowResumed" -> MonitorEventType.SEND_FLOW_RESUMED;
                case "FlowStateStale" -> MonitorEventType.FLOW_STATE_STALE;
                default -> null;
            };
        }
    }
}
