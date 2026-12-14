using System.Buffers;

namespace Systems.Zlink.Stream.Connector.Runtime.Transport;

internal sealed class UdpStreamConnection(IZlinkUdpClient client) : IZlinkStreamConnection
{
    private readonly object _clientGate = new();
    private readonly SemaphoreSlim _reader = new(1, 1);
    private readonly Queue<ZlinkUdpEvent> _received = new();
    private IZlinkUdpClient? _client = client;
    private TaskCompletionSource<ZlinkUdpEvent>? _read;
    private PendingWrite? _write;
    private Exception? _waitFailure;
    private bool _waiting;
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
                using var entry = await connection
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
            Task<ZlinkUdpEvent> read;
            lock (_clientGate)
            {
                cancellationToken.ThrowIfCancellationRequested();
                _ = GetClient();
                if (_received.Count != 0)
                    return _received.Dequeue();
                if (_waitFailure is { } failure)
                    throw failure;
                if (_disconnected)
                    throw new IOException("The UDP connection was disconnected.");

                _read = new(TaskCreationOptions.RunContinuationsAsynchronously);
                read = _read.Task;
                StartWaiting();
            }

            try
            {
                return await read.ConfigureAwait(false);
            }
            catch (IOException) when (cancellationToken.IsCancellationRequested)
            {
                throw new OperationCanceledException(cancellationToken);
            }
        }
        finally
        {
            _reader.Release();
        }
    }

    // Read and write requests start the same worker while holding _clientGate.
    private void StartWaiting()
    {
        if (_waiting)
            return;
        _waiting = true;
        _ = Task.Run(WaitAndPoll);
    }

    private void WaitAndPoll()
    {
        try
        {
            while (true)
            {
                IZlinkUdpClient reader;
                lock (_clientGate)
                {
                    if (_read is null && _write is null)
                    {
                        _waiting = false;
                        return;
                    }

                    reader = GetClient();
                }

                var ready = reader.WaitForEvent();
                lock (_clientGate)
                {
                    var current = GetClient();
                    if (ready)
                        DeliverEvent(current.Poll());

                    RetryWrite();
                }
            }
        }
        catch (Exception failure)
        {
            lock (_clientGate)
            {
                _waiting = false;
                if (_client is null)
                    FailPending(new IOException("The UDP connection is closed."));
                else
                {
                    _waitFailure = failure;
                    ReleaseReceivedEvents();
                    FailPending(failure);
                }
            }
        }
    }

    private void DeliverEvent(ZlinkUdpEvent entry)
    {
        if (entry.Type == ZlinkUdpEventType.None)
            return;
        if (entry.Type == ZlinkUdpEventType.Disconnected)
            _disconnected = true;

        if (_read is { } read)
        {
            _read = null;
            read.SetResult(entry);
        }
        else
        {
            // Dispatch can await a send before it asks for the next frame.
            _received.Enqueue(entry);
        }
    }

    public async ValueTask<ZlinkStreamFrame> ReadFrameAsync(CancellationToken cancellationToken)
    {
        while (true)
        {
            using var entry = await ReadEventAsync(cancellationToken).ConfigureAwait(false);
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
        var frame = entry.ReadData();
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
        PendingWrite write;
        lock (_clientGate)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var sender = GetSendClient();
            if (_waitFailure is { } failure)
                throw failure;
            // The frame sender holds its send gate until this write completes.
            if (_write is not null)
                throw new InvalidOperationException("A UDP write is already pending.");
            if (sender.TrySendReliable(buffer))
                return;

            _write = write = new PendingWrite(buffer, cancellationToken);
            StartWaiting();
        }

        using var stopWriting = cancellationToken.Register(() =>
        {
            lock (_clientGate)
            {
                if (_write == write)
                    CancelWrite(write);
            }
        });
        await write.Completion.Task.ConfigureAwait(false);
    }

    private void RetryWrite()
    {
        if (_write is not { } write)
            return;
        if (write.CancellationToken.IsCancellationRequested)
        {
            CancelWrite(write);
            return;
        }

        try
        {
            if (!GetSendClient().TrySendReliable(write.Buffer))
                return;
            _write = null;
            write.Completion.SetResult(true);
        }
        catch (Exception failure)
        {
            _write = null;
            write.Completion.SetException(failure);
        }
    }

    private void CancelWrite(PendingWrite write)
    {
        _write = null;
        write.Completion.TrySetCanceled(write.CancellationToken);
    }

    private void FailPending(Exception failure)
    {
        _read?.SetException(failure);
        _read = null;
        _write?.Completion.SetException(failure);
        _write = null;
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
            ReleaseReceivedEvents();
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

    private void ReleaseReceivedEvents()
    {
        while (_received.Count != 0)
            _received.Dequeue().Dispose();
    }

    private IZlinkUdpClient GetSendClient() =>
        _disconnected ? throw new IOException("The UDP connection was disconnected.") : GetClient();

    private IZlinkUdpClient GetClient() =>
        _client ?? throw new IOException("The UDP connection is closed.");

    private sealed class PendingWrite(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken)
    {
        public ReadOnlyMemory<byte> Buffer { get; } = buffer;
        public CancellationToken CancellationToken { get; } = cancellationToken;
        public TaskCompletionSource<bool> Completion { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }
}
