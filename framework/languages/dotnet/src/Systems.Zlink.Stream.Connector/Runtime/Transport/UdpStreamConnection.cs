using System.Buffers;
using System.Runtime.ExceptionServices;

namespace Systems.Zlink.Stream.Connector.Runtime.Transport;

internal sealed class UdpStreamConnection(IZlinkUdpClient client) : IZlinkStreamConnection
{
    // Client update period. The #6533 scope 3 loss measurements drove the client at a 2 ms tick
    // (issue #6533 body, scope 3 decision); other periods were not measured.
    private static readonly TimeSpan UpdateInterval = TimeSpan.FromMilliseconds(2);

    // The client ABI permits one call at a time, including disposal.
    private readonly object _clientGate = new();
    private IZlinkUdpClient? _client = client;
    private ExceptionDispatchInfo? _updateError;
    private TaskCompletionSource<bool>? _nextUpdate;

    // Set under _clientGate when the reader takes the native Disconnected event. The native
    // client can keep reporting a busy send after it disconnects, so writers stop on this flag.
    private bool _disconnected;

    public static async ValueTask<IZlinkStreamConnection> ConnectAsync(
        IZlinkUdpClient client,
        byte[] token,
        CancellationToken cancellationToken
    )
    {
        var connection = new UdpStreamConnection(client);
        try
        {
            cancellationToken.ThrowIfCancellationRequested();
            client.Connect(token);
            _ = Task.Run(connection.UpdateLoopAsync);
            while (true)
            {
                var entry = await connection
                    .ReadEventAsync(cancellationToken)
                    .ConfigureAwait(false);
                if (entry.Type == ZlinkUdpEventType.Connected)
                    return connection;

                if (entry.Type == ZlinkUdpEventType.Disconnected)
                {
                    if (entry.ConnectionDenied)
                        throw ZlinkStreamConnector.Error(
                            ZlinkStreamErrorCode.Disconnected,
                            $"UDP connection denied ({entry.DisconnectReason})."
                        );

                    throw new IOException($"UDP connection failed ({entry.DisconnectReason}).");
                }
            }
        }
        catch
        {
            await connection.CloseAsync(CancellationToken.None).ConfigureAwait(false);
            throw;
        }
    }

    private async Task UpdateLoopAsync()
    {
        while (true)
        {
            lock (_clientGate)
            {
                if (_client is null)
                    return;

                try
                {
                    _client.Update();
                }
                catch (Exception e)
                {
                    _updateError = ExceptionDispatchInfo.Capture(e);
                }

                SignalUpdate();
                if (_updateError is not null)
                    return;
            }

            await Task.Delay(UpdateInterval).ConfigureAwait(false);
        }
    }

    private async ValueTask<ZlinkUdpEvent> ReadEventAsync(CancellationToken cancellationToken)
    {
        while (true)
        {
            Task updated;
            lock (_clientGate)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var entry = GetClient().Poll();
                if (entry.Type == ZlinkUdpEventType.Disconnected)
                    _disconnected = true;
                if (entry.Type != ZlinkUdpEventType.None)
                    return entry;
                updated = NextUpdate();
            }

            await updated.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    public async ValueTask<ZlinkStreamFrame> ReadFrameAsync(
        CancellationToken cancellationToken
    )
    {
        while (true)
        {
            var entry = await ReadEventAsync(cancellationToken).ConfigureAwait(false);
            if (entry.Type == ZlinkUdpEventType.Disconnected)
                throw ZlinkStreamConnector.Error(
                    ZlinkStreamErrorCode.Disconnected,
                    "Remote stream closed."
                );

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
            Task updated;
            lock (_clientGate)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (GetSendClient().TrySendReliable(buffer))
                    return;
                // The native client releases its send budget while processing ACKs.
                updated = NextUpdate();
            }

            await updated.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    public ValueTask CloseAsync(CancellationToken cancellationToken)
    {
        lock (_clientGate)
        {
            _client?.Dispose();
            _client = null;
            SignalUpdate();
        }

        return default;
    }

    private IZlinkUdpClient GetSendClient() =>
        _disconnected ? throw new IOException("The UDP connection was disconnected.") : GetClient();

    private IZlinkUdpClient GetClient()
    {
        _updateError?.Throw();
        return _client ?? throw new IOException("The UDP connection is closed.");
    }

    private Task NextUpdate() =>
        (_nextUpdate ??= new(TaskCreationOptions.RunContinuationsAsynchronously)).Task;

    private void SignalUpdate()
    {
        _nextUpdate?.TrySetResult(true);
        _nextUpdate = null;
    }
}
