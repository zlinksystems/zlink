using System.Buffers;

namespace Systems.Zlink.Stream.Connector.Runtime.Transport;

internal sealed class UdpStreamConnection(IZlinkUdpClient client) : IZlinkStreamConnection
{
    private static readonly TimeSpan ReliableSendBusyRetryDelay = TimeSpan.FromMilliseconds(2);

    private readonly object _clientGate = new();
    private readonly SemaphoreSlim _reader = new(1, 1);
    private IZlinkUdpClient? _client = client;
    private bool _disconnected;

    public static async ValueTask<IZlinkStreamConnection> ConnectAsync(
        IZlinkUdpClient client,
        CancellationToken cancellationToken
    )
    {
        var connection = new UdpStreamConnection(client);
        try
        {
            cancellationToken.ThrowIfCancellationRequested();
            client.Connect();
            while (true)
            {
                var entry = await connection
                    .ReadEventAsync(cancellationToken)
                    .ConfigureAwait(false);
                if (entry.Type == ZlinkUdpEventType.Connected)
                    return connection;

                if (entry.Type == ZlinkUdpEventType.Disconnected)
                    throw new ZlinkQuicDisconnect(entry.DisconnectReason, connected: false);
            }
        }
        catch
        {
            await connection.CloseAsync(CancellationToken.None).ConfigureAwait(false);
            throw;
        }
    }

    private async ValueTask<ZlinkUdpEvent> ReadEventAsync(CancellationToken cancellationToken)
    {
        await _reader.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            using var stopWaiting = cancellationToken.Register(CloseClient);
            return await Task.Run(() => WaitAndPoll(cancellationToken)).ConfigureAwait(false);
        }
        finally
        {
            _reader.Release();
        }
    }

    private ZlinkUdpEvent WaitAndPoll(CancellationToken cancellationToken)
    {
        while (true)
        {
            IZlinkUdpClient reader;
            lock (_clientGate)
            {
                cancellationToken.ThrowIfCancellationRequested();
                reader = GetClient();
            }

            bool ready;
            try
            {
                ready = reader.WaitForEvent();
            }
            catch (ObjectDisposedException)
            {
                // Shutdown may dispose the handle before P/Invoke takes its reference.
                lock (_clientGate)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    _ = GetClient();
                }
                throw;
            }

            lock (_clientGate)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var current = GetClient();
                if (!ready)
                    continue;

                var entry = current.Poll();
                if (entry.Type == ZlinkUdpEventType.Disconnected)
                    _disconnected = true;
                if (entry.Type != ZlinkUdpEventType.None)
                    return entry;
            }
        }
    }

    public async ValueTask<ZlinkStreamFrame> ReadFrameAsync(CancellationToken cancellationToken)
    {
        while (true)
        {
            var entry = await ReadEventAsync(cancellationToken).ConfigureAwait(false);
            if (entry.Type == ZlinkUdpEventType.Disconnected)
                throw new ZlinkQuicDisconnect(entry.DisconnectReason, connected: true)
                    .ToStreamException();

            if (entry.Type != ZlinkUdpEventType.Message)
                continue;

            return DecodeFrame(entry);
        }
    }

    private static ZlinkStreamFrame DecodeFrame(ZlinkUdpEvent entry)
    {
        var frame = entry.Data.AsMemory();
        if (!ZlinkStreamFrameCodec.TryDecode(frame.Span, out var header, out var payload))
            throw ZlinkStreamConnector.Error(
                ZlinkStreamErrorCode.FrameDecodeFailed,
                "A UDP message must contain one complete STREAM frame."
            );
        // Reliable or unreliable, a UDP packet is never kind 6 (stream-connector spec §5.1).
        if (ZlinkStreamHeaderCodec.IsUnreliableKind(header))
            ZlinkStreamHeaderCodec.RejectUnreliableOnDatagram(ZlinkStreamMessageKind.Unreliable);
        var first = ZlinkStreamFrameCodec.PrefixSize;
        return new ZlinkStreamFrame(
            frame.Slice(first, header.Length),
            frame.Slice(first + header.Length, payload.Length),
            entry.PacketInfo
        );
    }

    public bool HasDatagramUnreliablePath => true;

    public void SubmitDatagramUnreliable(
        ZlinkStreamOutboundFrame frame,
        byte channel,
        ZlinkStreamActor? actor,
        CancellationToken cancellationToken
    )
    {
        var packet = ZlinkStreamFrameSender.RentEncodedFrame(
            frame.HeaderBytes,
            frame.PayloadBytes,
            out var buffer
        );
        try
        {
            lock (_clientGate)
            {
                cancellationToken.ThrowIfCancellationRequested();
                IZlinkUdpClient sender;
                try
                {
                    sender = GetSendClient();
                }
                catch (IOException failure)
                {
                    throw ZlinkStreamConnector.Error(
                        ZlinkStreamErrorCode.Disconnected,
                        "The UDP connection is closed.",
                        failure
                    );
                }

                sender.SendUnreliable(
                    channel,
                    actor?.GetUnreliableBindingGeneration() ?? 0,
                    (ushort)frame.HeaderBytes.Length,
                    packet[ZlinkStreamFrameCodec.PrefixSize..]
                );
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    public ZlinkUdpReceiveDrops GetReceiveDrops()
    {
        lock (_clientGate)
            return _client?.GetReceiveDrops() ?? default;
    }

    public async ValueTask WriteAsync(
        ReadOnlyMemory<byte> buffer,
        CancellationToken cancellationToken
    )
    {
        while (true)
        {
            lock (_clientGate)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (GetSendClient().TrySendReliable(buffer))
                    return;
                // ACKs release native send budget without producing a receive event.
            }

            await Task.Delay(ReliableSendBusyRetryDelay, cancellationToken).ConfigureAwait(false);
        }
    }

    public ValueTask CloseAsync(CancellationToken cancellationToken)
    {
        CloseClient();
        return default;
    }

    private void CloseClient()
    {
        lock (_clientGate)
        {
            var closing = _client;
            if (closing is null)
                return;

            _client = null;
            try
            {
                // Wait pins the SafeHandle. Signal native close before requesting destroy.
                closing.Close();
            }
            finally
            {
                closing.Dispose();
            }
        }
    }

    private IZlinkUdpClient GetSendClient() =>
        _disconnected ? throw new IOException("The UDP connection was disconnected.") : GetClient();

    private IZlinkUdpClient GetClient() =>
        _client ?? throw new IOException("The UDP connection is closed.");
}
