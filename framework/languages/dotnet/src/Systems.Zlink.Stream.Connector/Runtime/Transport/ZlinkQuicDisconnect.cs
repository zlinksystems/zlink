namespace Systems.Zlink.Stream.Connector.Runtime.Transport;

internal sealed class ZlinkQuicDisconnect(ZlinkQuicDisconnectReason reason, bool connected)
    : Exception(
        reason == ZlinkQuicDisconnectReason.Refused
            ? "UDP connection denied (QUIC Refused)."
            : $"QUIC connection ended ({reason})."
    )
{
    internal ZlinkQuicDisconnectReason Reason => reason;

    // UDP transport spec §5.1 (6). A session-closing message is handled by the receive dispatcher.
    internal (ZlinkStreamErrorCode? Code, ZlinkStreamCloseReason? CloseReason) Outcome =>
        (reason, connected) switch
        {
            (ZlinkQuicDisconnectReason.CertVerifyFailed, false) => (
                ZlinkStreamErrorCode.TlsValidationFailed,
                ZlinkStreamCloseReason.TransportError
            ),
            (ZlinkQuicDisconnectReason.Timeout or ZlinkQuicDisconnectReason.IdleTimeout, false) => (
                ZlinkStreamErrorCode.ConnectTimeout,
                ZlinkStreamCloseReason.TransportError
            ),
            (ZlinkQuicDisconnectReason.ClosedByApp, false) => (null, null),
            (ZlinkQuicDisconnectReason.ClosedByApp, true) => (
                ZlinkStreamErrorCode.Disconnected,
                ZlinkStreamCloseReason.ClientClose
            ),
            (ZlinkQuicDisconnectReason.IdleTimeout, true) => (
                ZlinkStreamErrorCode.Disconnected,
                ZlinkStreamCloseReason.HeartbeatTimeout
            ),
            (ZlinkQuicDisconnectReason.ProtocolError, _) => (
                ZlinkStreamErrorCode.FrameDecodeFailed,
                ZlinkStreamCloseReason.ProtocolError
            ),
            _ => (ZlinkStreamErrorCode.Disconnected, ZlinkStreamCloseReason.TransportError),
        };

    internal ZlinkStreamException ToStreamException() =>
        ZlinkStreamConnector.Error(
            Outcome.Code ?? ZlinkStreamErrorCode.Disconnected,
            Message,
            this
        );
}
