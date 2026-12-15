using System.Buffers;
using System.Diagnostics;
using System.Text;

namespace Systems.Zlink.Stream.Connector.Runtime;

internal sealed class ZlinkStreamConnector : IZlinkStreamConnectorInternal
{
    internal const string ReservedPacketNamePrefix = "$zlink.";
    internal const string HeartbeatPingName = ZlinkStreamControlProtocol.HeartbeatPingName;
    internal const string HeartbeatPongName = ZlinkStreamControlProtocol.HeartbeatPongName;
    private readonly ZlinkStreamConnectorCallbacks _callbacks;
    private readonly ZlinkStreamAdmissionQueue _admissionQueue;
    private readonly ZlinkStreamActors _actors;
    private readonly IZlinkStreamCompressionCodec? _compressionCodec;
    private readonly ZlinkStreamFrameSender _frameSender;
    private readonly ZlinkStreamHeaderCodec _headerCodec;
    private readonly ZlinkStreamConnectorLifecycle _lifecycle;
    private readonly ZlinkStreamOneWaySubmitQueue _oneWaySubmits;
    private readonly CancellationTokenSource _lifetimeCts = new();
    private readonly IZlinkStreamPacketNameResolver _nameResolver;

    private readonly ZlinkStreamPendingRequests _pending = new();
    private readonly ZlinkStreamRequestClock _requestClock;
    private readonly ZlinkStreamReceiveDispatcher _receiveDispatcher;
    private readonly ZlinkStreamReceivedMessages _receivedMessages;
    private readonly ZlinkStreamReceiveLoop _receiveLoop;
    private readonly object _disposeGate = new();
    private readonly SemaphoreSlim _sendGate = new(1, 1);
    private readonly ZlinkStreamTaskRunner _taskRunner;
    private readonly ZlinkStreamTypedHandlerRegistry _typedHandlers = new();
    private Task? _finalizationTask;
    private int _disposed;

    internal ZlinkStreamConnector(ZlinkStreamConnectorOptions options)
        : this(options, token => ZlinkStreamTransportFactory.ConnectAsync(options, token)) { }

    internal ZlinkStreamConnector(
        ZlinkStreamConnectorOptions options,
        Func<CancellationToken, ValueTask<IZlinkStreamConnection>> connectTransport,
        ZlinkStreamRequestClock? requestClock = null
    )
    {
        _requestClock = requestClock ?? ZlinkStreamRequestClock.System;
        Options = options ?? throw new ArgumentNullException(nameof(options));
        ZlinkStreamConnectorOptionsValidator.Validate(options);
        _taskRunner = new ZlinkStreamTaskRunner(_lifetimeCts.Token);
        _receivedMessages = new ZlinkStreamReceivedMessages();
        _callbacks = new ZlinkStreamConnectorCallbacks(
            _taskRunner,
            options.DispatchMode,
            _receivedMessages
        );
        _admissionQueue = new ZlinkStreamAdmissionQueue(_callbacks);
        _actors = new ZlinkStreamActors(this, _callbacks);
        _headerCodec = new ZlinkStreamHeaderCodec();
        _compressionCodec = CreateCompressionCodec(options);

        _nameResolver = options.NameResolver;
        _lifecycle = new ZlinkStreamConnectorLifecycle(
            options,
            _pending,
            _taskRunner,
            _callbacks,
            connectTransport,
            _receivedMessages.ResetForConnection,
            async () =>
            {
                _admissionQueue.Reset();
                await _actors.ConnectionEndedAsync().ConfigureAwait(false);
                _receivedMessages.ConnectionEnded();
            },
            async () =>
            {
                _oneWaySubmits.Complete();
                await _oneWaySubmits.WaitForCompletionAsync().ConfigureAwait(false);
            }
        );
        _frameSender = new ZlinkStreamFrameSender(
            options,
            _headerCodec,
            _compressionCodec,
            _sendGate,
            () => _lifecycle.Connection
        );
        _oneWaySubmits = new ZlinkStreamOneWaySubmitQueue(
            _taskRunner,
            () => _lifecycle.Connection,
            SendFrameAsync
        );
        _receiveDispatcher = new ZlinkStreamReceiveDispatcher(
            _headerCodec,
            _pending,
            _typedHandlers,
            _receivedMessages,
            _frameSender,
            _callbacks,
            _actors,
            _lifecycle.HandleServerCloseAsync,
            _requestClock,
            _admissionQueue
        );
        _receiveLoop = new ZlinkStreamReceiveLoop(
            _receiveDispatcher,
            () => _lifecycle.Connection,
            _lifecycle.RecordInbound
        );
        Connect = new ZlinkStreamLifecycleCall(ConnectCoreAsync);
        Close = new ZlinkStreamLifecycleCall(CloseCoreAsync);
        Dispatch = new ZlinkStreamLifecycleCall(DispatchCoreAsync);
    }

    public IDisposable OnErrorReceived(Func<ZlinkStreamError, CancellationToken, ValueTask> handler)
    {
        if (handler is null)
            throw new ArgumentNullException(nameof(handler));
        ThrowIfDisposed();
        return _callbacks.AddErrorReceived(handler);
    }

    public IDisposable OnDisconnected(
        Func<ZlinkStreamDisconnected, CancellationToken, ValueTask> handler
    )
    {
        if (handler is null)
            throw new ArgumentNullException(nameof(handler));
        ThrowIfDisposed();
        return _callbacks.AddDisconnected(handler);
    }

    public IDisposable OnConnectionStateChanged(
        Func<ZlinkStreamConnectionStateChanged, CancellationToken, ValueTask> handler
    )
    {
        if (handler is null)
            throw new ArgumentNullException(nameof(handler));
        ThrowIfDisposed();
        return _callbacks.AddConnectionStateChanged(handler);
    }

    public IDisposable OnAdmissionQueued(Func<CancellationToken, ValueTask> handler)
    {
        if (handler is null)
            throw new ArgumentNullException(nameof(handler));

        ThrowIfDisposed();
        return _callbacks.AddAdmissionQueued(handler);
    }

    public IDisposable OnAdmissionPosition(
        Func<ZlinkStreamAdmissionPosition, CancellationToken, ValueTask> handler
    )
    {
        if (handler is null)
            throw new ArgumentNullException(nameof(handler));

        ThrowIfDisposed();
        return _callbacks.AddAdmissionPosition(handler);
    }

    public IDisposable OnAdmissionWaiting(
        Func<ZlinkStreamAdmissionWaiting, CancellationToken, ValueTask> handler
    )
    {
        if (handler is null)
            throw new ArgumentNullException(nameof(handler));
        ThrowIfDisposed();
        return _callbacks.AddAdmissionWaiting(handler);
    }

    public IDisposable OnRequestSending(Action<ZlinkStreamRequestSendingContext> handler)
    {
        ThrowIfDisposed();
        return _callbacks.AddRequestSending(handler);
    }

    public IDisposable OnReplyReceived(
        Func<ZlinkStreamReplyReceivedContext, CancellationToken, ValueTask> handler
    )
    {
        ThrowIfDisposed();
        return _callbacks.AddReplyReceived(handler);
    }

    public bool IsConnected => _lifecycle.IsConnected;

    public ZlinkStreamConnectionState State => _lifecycle.State;

    public ZlinkStreamCloseReason? CloseReason => _lifecycle.LastCloseReason;

    public ZlinkStreamConnectorOptions Options { get; }

    public int PendingDispatchCount => _callbacks.PendingDispatchCount;

    internal ZlinkStreamUnreliableDrops GetUnreliableDropCounts() =>
        _receiveDispatcher.GetUnreliableDropCounts(
            _lifecycle.Connection?.GetReceiveDrops() ?? default
        );

    public IReadOnlyList<IZlinkStreamActor> Actors => _actors.Snapshot();

    public IZlinkStreamActor? Actor(string actorId)
    {
        ThrowIfDisposed();
        return _actors.Find(actorId);
    }

    public IDisposable OnActorBound(Func<IZlinkStreamActor, CancellationToken, ValueTask> handler)
    {
        if (handler is null)
            throw new ArgumentNullException(nameof(handler));
        ThrowIfDisposed();
        return _actors.OnBound(handler);
    }

    public IDisposable OnActorUnbound(Func<IZlinkStreamActor, CancellationToken, ValueTask> handler)
    {
        if (handler is null)
            throw new ArgumentNullException(nameof(handler));
        ThrowIfDisposed();
        return _actors.OnUnbound(handler);
    }

    public IZlinkStreamLifecycleCall Connect { get; }

    public IZlinkStreamLifecycleCall Close { get; }

    public IZlinkStreamLifecycleCall Dispatch { get; }

    public int ReceivedCount(string name)
    {
        ThrowIfDisposed();
        ValidateName(name);
        return _receivedMessages.Count(name);
    }

    public IZlinkStreamSendCall Send(ZlinkStreamEncodedPayload payload)
    {
        return new ZlinkStreamSendBuilder(this, ResolveNameOrDefault(payload), payload);
    }

    public IZlinkStreamRequestCall Request(ZlinkStreamEncodedPayload payload)
    {
        return new ZlinkStreamRequestBuilder(this, ResolveNameOrDefault(payload), payload);
    }

    public IDisposable On(
        string name,
        Func<ZlinkStreamMessage<ZlinkStreamEncodedPayload>, CancellationToken, ValueTask> handler
    )
    {
        if (handler is null)
            throw new ArgumentNullException(nameof(handler));
        ThrowIfDisposed();
        ValidateName(name);

        var registration = _typedHandlers.Add(name, handler);
        // Packets already queued for this name now have a handler (stream-connector spec §10).
        _callbacks.HandlerRegistered();
        return registration;
    }

    public IZlinkStreamWaitCall WaitFor(string name)
    {
        ThrowIfDisposed();
        ValidateName(name);
        return new ZlinkStreamWaitBuilder(this, name);
    }

    public IZlinkStreamExpectNoneCall ExpectNone(string name)
    {
        ThrowIfDisposed();
        ValidateName(name);
        return new ZlinkStreamExpectNoneBuilder(this, name);
    }

    public IZlinkStreamSequenceCall WaitForSequence(string name)
    {
        ThrowIfDisposed();
        ValidateName(name);
        return new ZlinkStreamSequenceBuilder(this, name);
    }

    public ValueTask<ZlinkStreamMessage<ZlinkStreamEncodedPayload>?> WaitForEncodedAsync(
        string name,
        Func<ZlinkStreamMessage<ZlinkStreamEncodedPayload>, bool>? predicate,
        TimeSpan timeout,
        CancellationToken cancellationToken
    )
    {
        ThrowIfClosed();
        ValidateName(name);
        return _receivedMessages.WaitForAsync(name, predicate, timeout, cancellationToken);
    }

    ZlinkStreamOutboundFrame IZlinkStreamConnectorInternal.BuildSendFrame(
        ZlinkStreamMessageKind kind,
        string name,
        ZlinkStreamEncodedPayload payload,
        ZlinkStreamMetadata metadata,
        bool compress,
        ushort? actorSlot
    )
    {
        var frame = _frameSender.BuildOutboundFrame(
            kind,
            name,
            payload,
            metadata,
            compress,
            null,
            actorSlot
        );
        _frameSender.ValidateSendReady(frame.HeaderBytes, frame.PayloadBytes);
        return frame;
    }

    private async ValueTask SendFrameAsync(
        IZlinkStreamConnection connection,
        ZlinkStreamOutboundFrame frame,
        CancellationToken cancellationToken
    )
    {
        try
        {
            await _frameSender
                .SendPacketAsync(
                    connection,
                    frame.HeaderBytes,
                    frame.PayloadBytes,
                    cancellationToken,
                    frame.EncodedBytes,
                    frame.ValidateWrite
                )
                .ConfigureAwait(false);
        }
        catch (ZlinkStreamException ex) when (ex.Error.Code != ZlinkStreamErrorCode.RequestTimeout)
        {
            if (
                !await _lifecycle
                    .HandleTransportErrorAsync(ex.Error, cancellationToken, connection)
                    .ConfigureAwait(false)
            )
                throw Error(
                    ZlinkStreamErrorCode.Disconnected,
                    "The connection ended while this frame was being written.",
                    ex
                );
            throw;
        }
    }

    ValueTask IZlinkStreamConnectorInternal.SubmitFrameAsync(
        ZlinkStreamOutboundFrame frame,
        CancellationToken cancellationToken
    )
    {
        ThrowIfDisposed();
        return _oneWaySubmits.SendAsync(frame, cancellationToken);
    }

    void IZlinkStreamConnectorInternal.SubmitUnreliable(
        string name,
        ZlinkStreamEncodedPayload payload,
        ZlinkStreamMetadata metadata,
        bool compress,
        ZlinkStreamActor? actor,
        byte channel,
        CancellationToken cancellationToken
    )
    {
        ThrowIfDisposed();
        cancellationToken.ThrowIfCancellationRequested();
        if (compress)
            throw Error(
                ZlinkStreamErrorCode.ValidationFailed,
                "Unreliable packet must not be compressed."
            );
        // One connection decides the route; the frame is built once for that route.
        var connection = _oneWaySubmits.CurrentConnection();
        var actorSlot = actor?.CurrentSlot();
        if (connection.HasDatagramUnreliablePath)
        {
            var datagram = BuildUnreliableRouteFrame(
                ZlinkStreamMessageKind.Send,
                name,
                payload,
                metadata,
                compress,
                actorSlot,
                0,
                0
            );
            connection.SubmitDatagramUnreliable(datagram, channel, actor, cancellationToken);
            return;
        }

        // The connector has no Core under TCP, TLS or WS, so it keeps Core's latest-per-channel
        // rule and 890-byte check itself (stream-connector spec §5.1).
        var frame = BuildUnreliableRouteFrame(
            ZlinkStreamMessageKind.Unreliable,
            name,
            payload,
            metadata,
            compress,
            actorSlot,
            channel,
            actor?.GetUnreliableBindingGeneration() ?? 0
        );
        _oneWaySubmits.EnqueueUnreliable(connection, frame, channel);
    }

    private ZlinkStreamOutboundFrame BuildUnreliableRouteFrame(
        ZlinkStreamMessageKind kind,
        string name,
        ZlinkStreamEncodedPayload payload,
        ZlinkStreamMetadata metadata,
        bool compress,
        ushort? actorSlot,
        byte channel,
        ushort bindingGeneration
    )
    {
        var frame = _frameSender.BuildOutboundFrame(
            kind,
            name,
            payload,
            metadata,
            compress,
            null,
            actorSlot,
            channel,
            bindingGeneration
        );
        _frameSender.ValidateSendReady(frame.HeaderBytes, frame.PayloadBytes);
        return frame;
    }

    async ValueTask<ZlinkStreamEncodedPayload> IZlinkStreamConnectorInternal.RequestEncodedAsync(
        string name,
        ZlinkStreamEncodedPayload payload,
        ZlinkStreamMetadata metadata,
        bool compress,
        TimeSpan timeout,
        ushort? actorSlot,
        string? actorId,
        CancellationToken cancellationToken
    )
    {
        var started = Stopwatch.GetTimestamp();
        var requestMetadata = PrepareRequest(name, actorId, metadata);
        var completion = await RequestEncodedCoreAsync(
                name,
                payload,
                requestMetadata,
                actorId,
                started,
                compress,
                timeout,
                actorSlot,
                cancellationToken
            )
            .ConfigureAwait(false);
        if (completion.Error is { } error)
            throw new ZlinkStreamException(error);
        return completion.Payload!;
    }

    void IZlinkStreamConnectorInternal.RequestEncoded(
        string name,
        ZlinkStreamEncodedPayload payload,
        ZlinkStreamMetadata metadata,
        bool compress,
        TimeSpan timeout,
        ushort? actorSlot,
        string? actorId,
        Action<ZlinkStreamResult> callback
    )
    {
        ThrowIfDisposed();
        var started = Stopwatch.GetTimestamp();
        var requestMetadata = PrepareRequest(name, actorId, metadata);
        _callbacks.QueueRequestCallback(
            () =>
                RequestEncodedCoreAsync(
                    name,
                    payload,
                    requestMetadata,
                    actorId,
                    started,
                    compress,
                    timeout,
                    actorSlot,
                    CancellationToken.None
                ),
            reply => ZlinkStreamResult.Success(),
            ZlinkStreamResult.Failure,
            callback
        );
    }

    void IZlinkStreamConnectorInternal.RequestEncoded(
        string name,
        ZlinkStreamEncodedPayload payload,
        ZlinkStreamMetadata metadata,
        bool compress,
        TimeSpan timeout,
        ushort? actorSlot,
        string? actorId,
        Action<ZlinkStreamResult<ZlinkStreamEncodedPayload>> callback
    )
    {
        ThrowIfDisposed();
        var started = Stopwatch.GetTimestamp();
        var requestMetadata = PrepareRequest(name, actorId, metadata);
        _callbacks.QueueRequestCallback(
            () =>
                RequestEncodedCoreAsync(
                    name,
                    payload,
                    requestMetadata,
                    actorId,
                    started,
                    compress,
                    timeout,
                    actorSlot,
                    CancellationToken.None
                ),
            ZlinkStreamResult<ZlinkStreamEncodedPayload>.Success,
            ZlinkStreamResult<ZlinkStreamEncodedPayload>.Failure,
            callback
        );
    }

    public ValueTask DisposeAsync()
    {
        if (_callbacks.IsCurrentCallback)
            throw new InvalidOperationException(
                "DisposeAsync cannot run inside a connector callback. Use Close.Async in the callback and dispose the connector externally after the callback returns."
            );

        Task finalizationTask;
        TaskCompletionSource<bool>? startFinalization = null;
        lock (_disposeGate)
        {
            if (_finalizationTask is null)
            {
                Volatile.Write(ref _disposed, 1);
                startFinalization = new TaskCompletionSource<bool>(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                _finalizationTask = FinalizeAfterStartAsync(startFinalization.Task);
            }

            finalizationTask = _finalizationTask;
        }

        startFinalization?.TrySetResult(true);
        return new ValueTask(finalizationTask);
    }

    private async Task FinalizeAfterStartAsync(Task started)
    {
        await started.ConfigureAwait(false);
        try
        {
            await CloseCoreAsync(CancellationToken.None).ConfigureAwait(false);
        }
        finally
        {
            _lifetimeCts.Cancel();
            await _taskRunner.StopAndDrainAsync().ConfigureAwait(false);
            _callbacks.Complete();
            _sendGate.Dispose();
            _lifecycle.Dispose();
            _lifetimeCts.Dispose();
        }
    }

    private async ValueTask ConnectCoreAsync(CancellationToken cancellationToken = default)
    {
        await _lifecycle
            .ConnectAsync(
                _receiveLoop.RunAsync,
                SendHeartbeatPingAsync,
                ThrowIfDisposed,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    private async ValueTask CloseCoreAsync(CancellationToken cancellationToken = default)
    {
        await _lifecycle.CloseAsync(cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask DispatchCoreAsync(CancellationToken cancellationToken = default)
    {
        // Dispatch does not fail after close (stream-connector spec §12): Manual mode runs
        // the callbacks of the close here, and a disposed connector has none left to run.
        await _callbacks.DispatchAsync(cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask<ZlinkStreamRequestCompletion> RequestEncodedCoreAsync(
        string name,
        ZlinkStreamEncodedPayload payload,
        ZlinkStreamMetadata metadata,
        string? actorId,
        long started,
        bool compress,
        TimeSpan timeout,
        ushort? actorSlot,
        CancellationToken cancellationToken
    )
    {
        ZlinkStreamRequestCompletion result;
        try
        {
            result = await SendRequestCoreAsync(
                    name,
                    payload,
                    metadata,
                    compress,
                    timeout,
                    actorSlot,
                    actorId,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        catch (ZlinkStreamException ex)
        {
            // A caller cancellation is not caught here, so it does not run this hook (§5.7).
            await _callbacks
                .NotifyReplyReceivedAsync(
                    new ZlinkStreamReplyReceivedContext(
                        name,
                        actorId,
                        false,
                        null,
                        ex.Error,
                        TimeSpan.FromSeconds(
                            (Stopwatch.GetTimestamp() - started) / (double)Stopwatch.Frequency
                        )
                    ),
                    CancellationToken.None
                )
                .ConfigureAwait(false);
            throw;
        }
        await _callbacks
            .NotifyReplyReceivedAsync(
                new ZlinkStreamReplyReceivedContext(
                    name,
                    actorId,
                    result.Error is null,
                    result.Error is null
                        ? new ZlinkStreamMessage<ZlinkStreamEncodedPayload>(
                            name,
                            result.Metadata,
                            result.Payload!,
                            actorId
                        )
                        : null,
                    result.Error,
                    TimeSpan.FromSeconds(
                        (Stopwatch.GetTimestamp() - started) / (double)Stopwatch.Frequency
                    )
                ),
                CancellationToken.None
            )
            .ConfigureAwait(false);
        return result;
    }

    private ZlinkStreamMetadata PrepareRequest(
        string name,
        string? actorId,
        ZlinkStreamMetadata metadata
    )
    {
        ThrowIfDisposed();
        var sending = new ZlinkStreamRequestSendingContext(name, actorId, metadata);
        _callbacks.NotifyRequestSending(sending);
        return sending.Metadata;
    }

    private async ValueTask<ZlinkStreamRequestCompletion> SendRequestCoreAsync(
        string name,
        ZlinkStreamEncodedPayload payload,
        ZlinkStreamMetadata metadata,
        bool compress,
        TimeSpan timeout,
        ushort? actorSlot,
        string? actorId,
        CancellationToken cancellationToken
    )
    {
        var connection = default((IZlinkStreamConnection Transport, Task<ZlinkStreamError> Ended));
        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var requestToken = timeoutCts.Token;
        byte[]? requestBuffer = null;
        Task? written = null;
        try
        {
            TimeSpan deadline = default;
            TimeSpan? admissionDeadline = null;
            var originalFrame = default(ZlinkStreamOutboundFrame);
            string? admissionTicket = null;
            var initial = true;
            while (true)
            {
                var frame = originalFrame;
                var attempt = _pending.Create(name);
                ZlinkStreamUdpFallback.Authentication? authentication = null;
                ZlinkStreamPendingCompletion completion;
                long sentTicketVersion;
                try
                {
                    if (initial)
                    {
                        frame = _frameSender.BuildOutboundFrame(
                            ZlinkStreamMessageKind.Request,
                            name,
                            payload,
                            metadata,
                            compress,
                            attempt.RequestSeq,
                            actorSlot
                        );
                        var encoded = ZlinkStreamFrameSender.RentEncodedFrame(
                            frame.HeaderBytes,
                            frame.PayloadBytes,
                            out requestBuffer
                        );
                        originalFrame = frame = frame with
                        {
                            EncodedBytes = encoded,
                            PayloadBytes = encoded[
                                (ZlinkStreamFrameCodec.PrefixSize + frame.HeaderBytes.Length)..
                            ],
                        };
                    }
                    else
                    {
                        frame = _frameSender.WithRequestSequence(
                            originalFrame,
                            attempt.RequestSeq,
                            admissionTicket
                        ) with
                        {
                            ValidateWrite = ValidateAdmissionWrite,
                        };
                    }
                    requestToken.ThrowIfCancellationRequested();
                    connection = _lifecycle.RegisterRequest(attempt, connection.Ended);
                    if (
                        initial
                        && ZlinkStreamUdpFallback.AuthenticationFor(connection.Transport)
                            is { } fallback
                    )
                        frame = frame with
                        {
                            ValidateWrite = () =>
                            {
                                if (fallback.TryClaim())
                                    authentication = fallback;
                            },
                        };
                    sentTicketVersion = _admissionQueue.TicketVersion;
                    written = _oneWaySubmits.SubmitRequestAsync(
                        connection.Transport,
                        frame,
                        requestToken,
                        initial
                            ? () =>
                            {
                                deadline = _requestClock.Now + timeout;
                                timeoutCts.CancelAfter(timeout);
                            }
                            : null
                    );
                    await written.WaitAsync(requestToken).ConfigureAwait(false);
                    completion = await _pending
                        .WaitAsync(attempt, requestToken)
                        .ConfigureAwait(false);
                }
                finally
                {
                    _pending.Remove(attempt.RequestSeq);
                }

                if (admissionDeadline is { } limit)
                    EnsureBeforeDeadline(completion.ReceivedAt, limit);

                if (!completion.QueueRequired && completion.RetryAfterMs is null)
                {
                    var replyHeader = completion.Header;
                    if (
                        completion.Error is null
                        && replyHeader.Kind == ZlinkStreamMessageKind.Response
                    )
                        authentication?.RecordSuccess();
                    return completion.Error is { } error
                        ? new ZlinkStreamRequestCompletion(null, error, replyHeader.Metadata)
                        : new ZlinkStreamRequestCompletion(
                            new ZlinkStreamEncodedPayload(
                                replyHeader.Codec,
                                completion.Frame.Payload
                            ),
                            null,
                            replyHeader.Metadata
                        );
                }

                if (admissionDeadline is null)
                {
                    var maximumWait = Options.MaxAdmissionWait ?? timeout;
                    admissionDeadline =
                        deadline - completion.ReceivedAt <= maximumWait
                            ? deadline
                            : completion.ReceivedAt + maximumWait;
                    var remaining = admissionDeadline.Value - _requestClock.Now;
                    if (admissionDeadline < deadline && remaining > TimeSpan.Zero)
                        timeoutCts.CancelAfter(remaining);
                }

                initial = false;
                if (completion.QueueRequired)
                {
                    admissionTicket = await WaitForAdmissionTicketAsync(
                            sentTicketVersion,
                            admissionTicket,
                            connection,
                            admissionDeadline.Value,
                            requestToken,
                            ValidateAdmissionWrite
                        )
                        .ConfigureAwait(false);
                    continue;
                }

                var retryAfter = TimeSpan.FromMilliseconds(completion.RetryAfterMs!.Value);
                var retryAt =
                    completion.ReceivedAt
                    + retryAfter
                    + TimeSpan.FromMilliseconds(_requestClock.NextJitterMs());
                await _callbacks
                    .NotifyAdmissionWaitingAsync(
                        new ZlinkStreamAdmissionWaiting(name, actorId, retryAfter)
                    )
                    .ConfigureAwait(false);
                await WaitForAdmissionRetryAsync(
                        retryAt,
                        admissionDeadline.Value,
                        connection.Ended,
                        requestToken
                    )
                    .ConfigureAwait(false);
            }

            void ValidateAdmissionWrite()
            {
                requestToken.ThrowIfCancellationRequested();
                if (connection.Ended.IsCompleted)
                    throw new ZlinkStreamException(connection.Ended.GetAwaiter().GetResult());
                EnsureBeforeDeadline(_requestClock.Now, admissionDeadline!.Value);
            }
        }
        catch (OperationCanceledException ex) when (!cancellationToken.IsCancellationRequested)
        {
            throw Error(ZlinkStreamErrorCode.RequestTimeout, "Request timed out.", ex);
        }
        finally
        {
            if (requestBuffer is not null)
                _ = ReturnRequestBufferAsync(requestBuffer, written);
        }

        static async ValueTask ReturnRequestBufferAsync(byte[] buffer, Task? written)
        {
            // Cancellation or timeout can complete the request while the queue still
            // holds the frame. Keep the buffer until that attempt reaches write completion.
            if (written is { IsCompleted: false })
                await Task.WhenAny(written).ConfigureAwait(false);
            _ = written?.Exception;
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    private async Task<string> WaitForAdmissionTicketAsync(
        long sentTicketVersion,
        string? rejectedTicket,
        (IZlinkStreamConnection Transport, Task<ZlinkStreamError> Ended) connection,
        TimeSpan deadline,
        CancellationToken cancellationToken,
        Action validateWrite
    )
    {
        var waiter = _admissionQueue.Join(
            connection.Ended,
            sentTicketVersion,
            rejectedTicket,
            _requestClock.Now
        );
        try
        {
            while (true)
            {
                var work = _admissionQueue.Next(waiter, _requestClock.Now, out var register);
                validateWrite();
                if (work.Ticket is { } ticket)
                    return ticket;

                if (register)
                {
                    if (work.NotifyQueued)
                        await _callbacks.NotifyAdmissionQueuedAsync().ConfigureAwait(false);

                    var enqueue = _pending.Create(
                        ZlinkStreamAdmissionQueue.EnqueueName,
                        (registration, reply) =>
                            _admissionQueue.OnResponseAsync(registration, waiter, reply)
                    );
                    var frame = _frameSender.BuildOutboundFrame(
                        ZlinkStreamMessageKind.Request,
                        ZlinkStreamAdmissionQueue.EnqueueName,
                        new ZlinkStreamEncodedPayload(
                            ZlinkStreamCodec.Json,
                            new byte[] { (byte)'{', (byte)'}' }
                        ),
                        ZlinkStreamMetadata.Empty,
                        compress: false,
                        enqueue.RequestSeq,
                        actorSlot: null
                    ) with
                    {
                        ValidateWrite = validateWrite,
                    };
                    var transport = _lifecycle.RegisterRequest(enqueue, connection.Ended).Transport;
                    if (
                        !_admissionQueue.TryRegister(
                            waiter,
                            enqueue,
                            _requestClock.Now,
                            out var previous
                        )
                    )
                    {
                        _pending.Remove(enqueue.RequestSeq);
                        continue;
                    }
                    RemoveRegistration(previous);
                    try
                    {
                        await _oneWaySubmits
                            .SubmitRequestAsync(transport, frame, cancellationToken, null)
                            .WaitAsync(cancellationToken)
                            .ConfigureAwait(false);
                    }
                    catch
                    {
                        _admissionQueue.Abandon(enqueue, _requestClock.Now);
                        _pending.Remove(enqueue.RequestSeq);
                        throw;
                    }
                    continue;
                }

                var wakeAt =
                    work.RegisterAt is { } registerAt && registerAt < deadline
                        ? registerAt
                        : deadline;
                await WaitForAdmissionWakeAsync(
                        wakeAt,
                        connection.Ended,
                        cancellationToken,
                        work.Changed
                    )
                    .ConfigureAwait(false);
            }
        }
        finally
        {
            RemoveRegistration(_admissionQueue.Leave(waiter));
        }

        void RemoveRegistration(ZlinkStreamPendingRequests.PendingRequest? registration)
        {
            if (registration is not null)
                _pending.Remove(registration.RequestSeq);
        }
    }

    private async Task WaitForAdmissionRetryAsync(
        TimeSpan retryAt,
        TimeSpan deadline,
        Task<ZlinkStreamError> connectionEnded,
        CancellationToken cancellationToken
    )
    {
        var wakeAt = retryAt < deadline ? retryAt : deadline;
        while (!connectionEnded.IsCompleted && _requestClock.Now < wakeAt)
            await WaitForAdmissionWakeAsync(wakeAt, connectionEnded, cancellationToken)
                .ConfigureAwait(false);
        cancellationToken.ThrowIfCancellationRequested();
        if (connectionEnded.IsCompleted)
            throw new ZlinkStreamException(await connectionEnded.ConfigureAwait(false));
        EnsureBeforeDeadline(_requestClock.Now, deadline);
    }

    private async Task WaitForAdmissionWakeAsync(
        TimeSpan wakeAt,
        Task<ZlinkStreamError> connectionEnded,
        CancellationToken cancellationToken,
        Task? queueProgress = null
    )
    {
        var remaining = wakeAt - _requestClock.Now;
        if (remaining <= TimeSpan.Zero)
            return;

        using var wait = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var delay = _requestClock.DelayAsync(remaining, wait.Token);
        var completed = queueProgress is null
            ? await Task.WhenAny(delay, connectionEnded).ConfigureAwait(false)
            : await Task.WhenAny(delay, connectionEnded, queueProgress).ConfigureAwait(false);
        if (completed == delay)
            await delay.ConfigureAwait(false);
        else
            wait.Cancel();
    }

    private static void EnsureBeforeDeadline(TimeSpan now, TimeSpan deadline)
    {
        if (now >= deadline)
            throw Error(ZlinkStreamErrorCode.RequestTimeout, "Request timed out.");
    }

    private string ResolveName(Type payloadType)
    {
        var name = _nameResolver.Resolve(payloadType);
        return name;
    }

    private string? ResolveNameOrDefault(ZlinkStreamEncodedPayload payload)
    {
        if (payload.MessageType is null)
            return null;

        return ResolveName(payload.MessageType);
    }

    internal static void ValidateName(
        string name,
        bool allowReserved = false,
        ZlinkStreamErrorCode errorCode = ZlinkStreamErrorCode.ValidationFailed
    )
    {
        if (string.IsNullOrWhiteSpace(name))
            throw Error(errorCode, "Message name must not be empty.");

        if (!allowReserved && name.StartsWith(ReservedPacketNamePrefix, StringComparison.Ordinal))
            throw Error(errorCode, "Message name uses a reserved zlink prefix.");

        if (Encoding.UTF8.GetByteCount(name) > byte.MaxValue)
            throw Error(errorCode, $"Message name must not exceed {byte.MaxValue} UTF-8 bytes.");
    }

    private void ThrowIfDisposed()
    {
        if (_disposed != 0)
            throw new ObjectDisposedException(nameof(ZlinkStreamConnector));
    }

    private void ThrowIfClosed()
    {
        ThrowIfDisposed();
        if (_lifecycle.State == ZlinkStreamConnectionState.Closed)
            throw new ObjectDisposedException(nameof(ZlinkStreamConnector), "Connector is closed.");
    }

    private async ValueTask SendHeartbeatPingAsync(CancellationToken cancellationToken)
    {
        await _frameSender.SendHeartbeatAsync(pong: false, cancellationToken).ConfigureAwait(false);
    }

    private static IZlinkStreamCompressionCodec? CreateCompressionCodec(
        ZlinkStreamConnectorOptions options
    )
    {
        if (options.Compression == ZlinkStreamCompression.None)
        {
            if (options.CompressionCodec is not null)
                throw Error(
                    ZlinkStreamErrorCode.ConfigurationError,
                    "CompressionCodec cannot be set when Compression is None."
                );

            return null;
        }

        if (options.CompressionCodec is not null)
            return options.CompressionCodec;

        return options.Compression switch
        {
            ZlinkStreamCompression.Lz4 => new ZlinkStreamLz4CompressionCodec(),
            _ => throw Error(
                ZlinkStreamErrorCode.ConfigurationError,
                "Compression option is not supported."
            ),
        };
    }

    internal static ZlinkStreamException Error(
        ZlinkStreamErrorCode code,
        string message,
        Exception? exception = null
    )
    {
        return new ZlinkStreamException(new ZlinkStreamError(code, message, exception));
    }
}

internal sealed record ZlinkStreamRequestCompletion(
    ZlinkStreamEncodedPayload? Payload,
    ZlinkStreamError? Error,
    ZlinkStreamMetadata Metadata
);
