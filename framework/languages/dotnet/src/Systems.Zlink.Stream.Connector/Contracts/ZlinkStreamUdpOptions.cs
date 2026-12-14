namespace Systems.Zlink.Stream.Connector.Contracts;

public sealed class ZlinkStreamUdpOptions
{
    public required Uri FallbackEndpoint { get; init; }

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
