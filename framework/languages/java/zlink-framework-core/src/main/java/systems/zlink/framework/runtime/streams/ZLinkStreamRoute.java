package systems.zlink.framework.runtime.streams;

/**
 * How one STREAM connection carries unreliable sends (stream-connector spec 5.1). Core names the
 * connection's transport in the local endpoint of its ConnectionReady event; the route is set from
 * that scheme once per connection. There is no send whose route is unknown.
 */
public enum ZLinkStreamRoute {
    /** UDP or QUIC: a Send header and the Core unreliable prefix carry channel and generation. */
    DATAGRAM,
    /** TCP, TLS, WS, WSS, IPC or inproc: a kind 6 header into Core's per-connection queue. */
    BYTE_STREAM;

    /**
     * The route of a connection from the local endpoint Core reports. Core names every STREAM
     * transport by that scheme and has no other per-connection transport field. Any other value is
     * an error, not a default.
     */
    public static ZLinkStreamRoute fromLocalEndpoint(String localEndpoint) {
        int separator = localEndpoint == null ? -1 : localEndpoint.indexOf("://");
        String scheme = separator > 0 ? localEndpoint.substring(0, separator) : null;
        if (scheme == null) {
            throw unknown(localEndpoint);
        }
        return switch (scheme) {
            case "udp", "quic" -> DATAGRAM;
            case "tcp", "tls", "ws", "wss", "ipc", "inproc" -> BYTE_STREAM;
            default -> throw unknown(localEndpoint);
        };
    }

    private static IllegalStateException unknown(String localEndpoint) {
        return new IllegalStateException(
                "STREAM connection local endpoint '"
                        + localEndpoint
                        + "' names no known transport.");
    }
}
