using System.Threading.Channels;

namespace Systems.Zlink.Stream.Connector.Runtime;

/// <summary>
///     Frame write queue shared by <c>Send</c> and <c>Request</c>. It writes frames one at a time and completes each
///     operation once its frame is written to the transport (stream-connector spec §5.2).
///     An operation that waits follows its own timeout or cancellation.
/// </summary>
internal sealed class ZlinkStreamOneWaySubmitQueue
{
    private const int Capacity = 4096;

    /// <summary>
    ///     Largest header plus payload of one unreliable message on every path (zlink
    ///     core/doc/spec/core/socket/08-stream.en.md §4.1, <c>ZLINK_STREAM_OPT_UDP_MAX_UNRELIABLE_BODY</c>;
    ///     stream-connector spec §4.7). On UDP the native client checks it; on a byte-stream
    ///     connection this queue is the one place that checks it.
    /// </summary>
    internal const int MaxUnreliableBody = 890;

    private readonly Task _completion;
    private readonly Channel<SubmitItem> _queue;
    private readonly Func<IZlinkStreamConnection?> _connectionProvider;
    private readonly Func<
        IZlinkStreamConnection,
        ZlinkStreamOutboundFrame,
        CancellationToken,
        ValueTask
    > _sendAsync;
    private readonly object _gate = new();
    private bool _accepting = true;

    // Byte-stream unreliable queue: only the latest frame per channel is kept until the writer
    // takes it. The writer takes reliable and unreliable frames alternately. It doesn't count
    // toward Capacity, and frames left for an ended connection are dropped, not resent.
    private readonly object _unreliableGate = new();
    private readonly UnreliableItem?[] _unreliable = new UnreliableItem?[byte.MaxValue + 1];
    private int _unreliableCount;
    private int _nextUnreliableChannel;
    private TaskCompletionSource<bool> _unreliableReady = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );

    public ZlinkStreamOneWaySubmitQueue(
        ZlinkStreamTaskRunner taskRunner,
        Func<IZlinkStreamConnection?> connectionProvider,
        Func<
            IZlinkStreamConnection,
            ZlinkStreamOutboundFrame,
            CancellationToken,
            ValueTask
        > sendAsync
    )
    {
        _connectionProvider = connectionProvider;
        _sendAsync = sendAsync;
        _queue = Channel.CreateBounded<SubmitItem>(
            new BoundedChannelOptions(Capacity)
            {
                FullMode = BoundedChannelFullMode.Wait,
                SingleReader = true,
                SingleWriter = false,
                AllowSynchronousContinuations = false,
            }
        );
        _completion = taskRunner.Run(DrainAsync);
    }

    /// <summary>Completes when the reliable frame is written to the transport.</summary>
    public ValueTask SendAsync(ZlinkStreamOutboundFrame frame, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return SendAcceptedAsync(GetConnection(), frame, cancellationToken);
    }

    /// <summary>
    ///     The connection an unreliable send is decided on. The caller reads its route once and
    ///     builds the frame for that route, then submits it on the same connection.
    /// </summary>
    internal IZlinkStreamConnection CurrentConnection() => GetConnection();

    /// <summary>
    ///     Accepts an <c>Unreliable</c> (kind 6) frame into this connection's latest-per-channel
    ///     queue. The frame was built as kind 6; this queue doesn't re-encode it.
    /// </summary>
    internal void EnqueueUnreliable(
        IZlinkStreamConnection connection,
        ZlinkStreamOutboundFrame frame,
        byte channel
    )
    {
        if (frame.HeaderBytes.Length + frame.PayloadBytes.Length > MaxUnreliableBody)
            throw ZlinkStreamConnector.Error(
                ZlinkStreamErrorCode.ValidationFailed,
                $"An unreliable message exceeds {MaxUnreliableBody} bytes of header and payload."
            );

        // The send completes on acceptance, so the queue keeps its own copy of the payload.
        var item = new UnreliableItem(
            connection,
            new ZlinkStreamOutboundFrame(frame.HeaderBytes, frame.PayloadBytes.ToArray())
        );
        lock (_unreliableGate)
        {
            if (!_accepting)
                throw ZlinkStreamConnector.Error(
                    ZlinkStreamErrorCode.Disconnected,
                    "Connector is not connected."
                );
            if (_unreliable[channel] is null)
                _unreliableCount++;
            _unreliable[channel] = item;
            _unreliableReady.TrySetResult(true);
        }
    }

    private bool TryTakeUnreliable(out UnreliableItem item)
    {
        lock (_unreliableGate)
        {
            if (_unreliableCount > 0)
            {
                for (var step = 0; step <= byte.MaxValue; step++)
                {
                    var channel = (_nextUnreliableChannel + step) & byte.MaxValue;
                    if (_unreliable[channel] is not { } taken)
                        continue;
                    _unreliable[channel] = null;
                    _unreliableCount--;
                    _nextUnreliableChannel = (channel + 1) & byte.MaxValue;
                    item = taken;
                    return true;
                }
            }
        }
        item = default;
        return false;
    }

    private Task UnreliableReadyTask()
    {
        lock (_unreliableGate)
        {
            if (_unreliableCount > 0)
                return Task.CompletedTask;
            if (_unreliableReady.Task.IsCompleted)
                _unreliableReady = new TaskCompletionSource<bool>(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
            return _unreliableReady.Task;
        }
    }

    private async ValueTask SendAcceptedAsync(
        IZlinkStreamConnection connection,
        ZlinkStreamOutboundFrame frame,
        CancellationToken cancellationToken
    )
    {
        var written = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        try
        {
            await _queue
                .Writer.WriteAsync(
                    new SubmitItem(connection, frame, written, cancellationToken),
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        catch (ChannelClosedException)
        {
            throw ZlinkStreamConnector.Error(
                ZlinkStreamErrorCode.Disconnected,
                "Connector is closed."
            );
        }
        await written.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    // The returned task tracks the queue's last access to the frame, even if the caller
    // cancels its wait for the write.
    public Task SubmitRequestAsync(
        IZlinkStreamConnection connection,
        ZlinkStreamOutboundFrame frame,
        CancellationToken cancellationToken,
        Action? beforePublish
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        var written = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        lock (_gate)
        {
            // The writer can consume the request as soon as TryWrite publishes it.
            beforePublish?.Invoke();
            if (
                !_queue.Writer.TryWrite(
                    new SubmitItem(connection, frame, written, cancellationToken)
                )
            )
                throw _accepting
                    ? ZlinkStreamConnector.Error(
                        ZlinkStreamErrorCode.SendFailed,
                        "Connector outbound frame queue is full."
                    )
                    : ZlinkStreamConnector.Error(
                        ZlinkStreamErrorCode.Disconnected,
                        "Connector is not connected."
                    );
        }
        return written.Task;
    }

    /// <summary>
    ///     Stops accepting. Operations accepted before this call still reach a terminal: a
    ///     frame whose connection has ended fails without being written.
    /// </summary>
    public void Complete()
    {
        lock (_gate)
        {
            lock (_unreliableGate)
            {
                _accepting = false;
                Array.Clear(_unreliable, 0, _unreliable.Length);
                _unreliableCount = 0;
                _unreliableReady.TrySetResult(true);
            }
            _queue.Writer.TryComplete();
        }
    }

    public ValueTask WaitForCompletionAsync() => new(_completion);

    private async ValueTask DrainAsync(CancellationToken cancellationToken)
    {
        Task<bool>? readable = null;
        var unreliableTurn = false;
        while (true)
        {
            // Reliable and unreliable frames take turns when both are waiting.
            if (unreliableTurn && TryTakeUnreliable(out var turn))
            {
                unreliableTurn = false;
                if (!await WriteUnreliableAsync(turn, cancellationToken).ConfigureAwait(false))
                    return;
                continue;
            }

            if (_queue.Reader.TryRead(out var item))
            {
                unreliableTurn = true;
                if (!await WriteReliableAsync(item, cancellationToken).ConfigureAwait(false))
                    return;
                continue;
            }

            if (TryTakeUnreliable(out var unreliable))
            {
                if (
                    !await WriteUnreliableAsync(unreliable, cancellationToken).ConfigureAwait(false)
                )
                    return;
                continue;
            }

            // One WaitToReadAsync stays pending across unreliable wakes so waiters don't pile up.
            readable ??= _queue.Reader.WaitToReadAsync(cancellationToken).AsTask();
            var ready = UnreliableReadyTask();
            await Task.WhenAny(readable, ready).ConfigureAwait(false);
            if (!readable.IsCompleted)
                continue;
            var more = await readable.ConfigureAwait(false);
            readable = null;
            if (!more)
                return;
        }
    }

    private async ValueTask<bool> WriteUnreliableAsync(
        UnreliableItem item,
        CancellationToken cancellationToken
    )
    {
        // A new connection starts with an empty queue: what was left for an ended one is dropped.
        if (!ReferenceEquals(item.Connection, _connectionProvider()))
            return true;
        try
        {
            await _sendAsync(item.Connection, item.Frame, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return false;
        }
        catch (Exception)
        {
            // No caller waits for an unreliable write; the send path already classified the
            // transport failure and ended the connection when needed.
        }
        return true;
    }

    private async ValueTask<bool> WriteReliableAsync(
        SubmitItem item,
        CancellationToken cancellationToken
    )
    {
        try
        {
            if (item.CancellationToken.IsCancellationRequested)
            {
                item.Written.TrySetCanceled(item.CancellationToken);
                return true;
            }

            // A frame is written only to the connection that accepted it. Once that
            // connection has ended (a transport loss or Close) the frame is not written
            // and its operation fails (stream-connector spec §7).
            if (!ReferenceEquals(item.Connection, _connectionProvider()))
            {
                item.Written.TrySetException(
                    ZlinkStreamConnector.Error(
                        ZlinkStreamErrorCode.Disconnected,
                        "The accepted connection ended before this frame was written."
                    )
                );
                return true;
            }

            // Once a frame starts writing, connector lifetime owns the write.
            // Caller cancellation must not interrupt a partially written frame.
            await _sendAsync(item.Connection, item.Frame, cancellationToken).ConfigureAwait(false);
            item.Written.TrySetResult(true);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            item.Written.TrySetCanceled(cancellationToken);
            return false;
        }
        catch (OperationCanceledException) when (item.CancellationToken.IsCancellationRequested)
        {
            item.Written.TrySetCanceled(item.CancellationToken);
        }
        catch (ZlinkStreamException exception)
        {
            // The send path owns transport failure classification and lifecycle changes.
            // A request deadline can also fail before reaching that path.
            item.Written.TrySetException(exception);
        }
        catch (Exception exception)
        {
            item.Written.TrySetException(
                ZlinkStreamConnector.Error(
                    ZlinkStreamErrorCode.SendFailed,
                    "Stream frame write failed.",
                    exception
                )
            );
        }

        return true;
    }

    private IZlinkStreamConnection GetConnection()
    {
        return (_accepting ? _connectionProvider() : null)
            ?? throw ZlinkStreamConnector.Error(
                ZlinkStreamErrorCode.Disconnected,
                "Connector is not connected."
            );
    }

    private readonly record struct UnreliableItem(
        IZlinkStreamConnection Connection,
        ZlinkStreamOutboundFrame Frame
    );

    private sealed record SubmitItem(
        IZlinkStreamConnection Connection,
        ZlinkStreamOutboundFrame Frame,
        TaskCompletionSource<bool> Written,
        CancellationToken CancellationToken
    );
}
