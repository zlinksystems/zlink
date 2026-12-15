namespace Systems.Zlink.Stream.Connector.Contracts;

public sealed class ZlinkStreamUdpOptions
{
    /// <summary>The optional tls:// endpoint to try if the UDP connection cannot be made.</summary>
    public Uri? TlsFallbackEndpoint { get; init; }

    /// <summary>The optional wss:// endpoint to try if the UDP connection cannot be made.</summary>
    public Uri? WssFallbackEndpoint { get; init; }

    /// <summary>
    ///     Path to the PEM CA bundle for QUIC server verification. Required on Windows,
    ///     Android and iOS. Linux uses the system trust store when omitted.
    /// </summary>
    public string? CaCertificatePath { get; init; }

    /// <summary>
    ///     QUIC server name for certificate verification. Defaults to the UDP endpoint host.
    /// </summary>
    public string? ServerName { get; init; }
}
