namespace Systems.Zlink.Stream.Connector.Runtime;

internal sealed class ZlinkStreamReceiveLoop(
    ZlinkStreamReceiveDispatcher dispatcher,
    Func<IZlinkStreamConnection?> connectionProvider,
    Action recordInbound,
    int maxReceivePayloadSize
)
{
    public async Task RunAsync(CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            var connection = connectionProvider();
            if (connection is null)
                return;

            var packet = connection is UdpStreamConnection udp
                ? await udp.ReadFrameAsync(maxReceivePayloadSize, cancellationToken)
                    .ConfigureAwait(false)
                : await ZlinkStreamFrameCodec
                    .ReadAsync(
                        (IZlinkByteStreamConnection)connection,
                        maxReceivePayloadSize,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            recordInbound();
            await dispatcher.DispatchPacketAsync(packet, cancellationToken).ConfigureAwait(false);
        }
    }
}
