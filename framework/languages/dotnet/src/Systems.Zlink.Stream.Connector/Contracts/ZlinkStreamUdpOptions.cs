namespace Systems.Zlink.Stream.Connector.Contracts;

public sealed class ZlinkStreamUdpOptions
{
    public required ulong ProtocolId { get; init; }

    public required ulong ClientId { get; init; }

    public required Uri FallbackEndpoint { get; init; }

    /// <summary>
    ///     Supplies a fresh connect token for each connection attempt. The token contains the
    ///     UDP addresses used by the native client.
    /// </summary>
    public required Func<
        CancellationToken,
        ValueTask<ReadOnlyMemory<byte>>
    > ConnectTokenProvider { get; init; }
}
