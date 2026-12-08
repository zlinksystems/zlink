// Contract enums for the Unity WebGL adapter.
//
// Values mirror Systems.Zlink.Stream.Connector (NuGet Zlink.Stream.Connector)
// member for member and ordinal for ordinal, so game code compiles unchanged
// against either assembly. Only one of the two is compiled per build target:
// this assembly is WebGL-only (see the asmdef), the native one is excluded from
// WebGL.

namespace Systems.Zlink.Stream.Connector.Contracts
{
    public enum ZlinkStreamTransport
    {
        Tcp,
        Tls,
        WebSocket,
        WebSocketSecure,
    }

    public enum ZlinkStreamCodec : byte
    {
        Raw = 0,
        Json = 1,
        MessagePack = 2,
        Protobuf = 3,
    }

    public enum ZlinkStreamCompression
    {
        None,
        Lz4,
    }

    public enum ZlinkStreamDispatchMode
    {
        Manual,
        Immediate,
    }

    public enum ZlinkStreamMessageKind : byte
    {
        Send = 1,
        Request = 2,
        Response = 3,
        Error = 4,
        Control = 5,
    }

    public enum ZlinkStreamErrorCode
    {
        Disconnected,
        ConfigurationError,
        ValidationFailed,
        RequestTimeout,
        ConnectTimeout,
        FrameDecodeFailed,
        SendFailed,
        CompressionFailed,
        TlsValidationFailed,
        DecompressionFailed,
        UserCallbackFailed,
        RemoteError,
    }

    public enum ZlinkStreamConnectionState
    {
        Created,
        Connecting,
        Connected,
        Reconnecting,
        Disconnected,
        Closed,
    }

    public enum ZlinkStreamCloseReason
    {
        ClientClose = 0,
        IdleTimeout = 1,
        HeartbeatTimeout = 2,
        ServerDrain = 3,
        ProtocolError = 4,
        TransportError = 5,
    }
}
