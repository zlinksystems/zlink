namespace Systems.Zlink.Stream.Connector.Runtime.Transport;

internal interface IZlinkStreamConnection
{
    ValueTask<ZlinkStreamFrame> ReadFrameAsync(
        int maxReceivePayloadSize,
        CancellationToken cancellationToken
    );

    bool TrySubmitUnreliable(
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
        int maxReceivePayloadSize,
        CancellationToken cancellationToken
    ) => ZlinkStreamFrameCodec.ReadAsync(this, maxReceivePayloadSize, cancellationToken);

    public bool TrySubmitUnreliable(
        ZlinkStreamOutboundFrame frame,
        byte channel,
        ZlinkStreamActor? actor,
        CancellationToken cancellationToken
    ) => false;

    public ZlinkUdpReceiveDrops GetReceiveDrops() => default;

    public abstract ValueTask WriteAsync(
        ReadOnlyMemory<byte> buffer,
        CancellationToken cancellationToken
    );

    public abstract ValueTask CloseAsync(CancellationToken cancellationToken);
}
