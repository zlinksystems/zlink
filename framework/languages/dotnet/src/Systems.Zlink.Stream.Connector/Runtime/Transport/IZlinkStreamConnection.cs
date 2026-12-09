namespace Systems.Zlink.Stream.Connector.Runtime.Transport;

internal interface IZlinkStreamConnection
{
    ValueTask<ZlinkStreamFrame> ReadFrameAsync(
        CancellationToken cancellationToken
    );

    /// <summary>
    ///     True when unreliable sends use the native datagram path (UDP): the Core unreliable
    ///     prefix carries the channel and binding generation and the header stays <c>Send</c>.
    ///     Otherwise an unreliable send is an <c>Unreliable</c> (kind 6) frame in the connector's
    ///     per-connection latest-per-channel queue (stream-connector spec §5.1).
    /// </summary>
    bool HasDatagramUnreliablePath { get; }

    /// <summary>Submits an unreliable frame on the datagram path.</summary>
    void SubmitDatagramUnreliable(
        ZlinkStreamOutboundFrame frame,
        byte channel,
        ZlinkStreamActor? actor,
        CancellationToken cancellationToken
    );

    ZlinkUdpReceiveDrops GetReceiveDrops();

    ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken);

    ValueTask CloseAsync(CancellationToken cancellationToken);
}

internal abstract class ZlinkByteStreamConnection : IZlinkStreamConnection
{
    public abstract ValueTask<int> ReadAsync(
        Memory<byte> buffer,
        CancellationToken cancellationToken
    );

    public ValueTask<ZlinkStreamFrame> ReadFrameAsync(
        CancellationToken cancellationToken
    ) => ZlinkStreamFrameCodec.ReadAsync(this, cancellationToken);

    public bool HasDatagramUnreliablePath => false;

    public void SubmitDatagramUnreliable(
        ZlinkStreamOutboundFrame frame,
        byte channel,
        ZlinkStreamActor? actor,
        CancellationToken cancellationToken
    ) =>
        throw new InvalidOperationException(
            "A byte-stream connection has no datagram unreliable path."
        );

    public ZlinkUdpReceiveDrops GetReceiveDrops() => default;

    public abstract ValueTask WriteAsync(
        ReadOnlyMemory<byte> buffer,
        CancellationToken cancellationToken
    );

    public abstract ValueTask CloseAsync(CancellationToken cancellationToken);
}
