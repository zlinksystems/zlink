namespace Zlink.Framework.Runtime.Streams;

internal sealed class ZLinkManagedStream : IZLinkStream
{
    private readonly ZLinkCodecRegistryBuilder _codecs;
    private readonly IZLinkRuntimeFailureReporter _errorSink;
    private readonly RoutingId _routingId;
    private readonly IZLinkBackendStreamSocket _socket;
    private int _route;

    public ZLinkManagedStream(
        IZLinkBackendStreamSocket socket,
        RoutingId routingId,
        ZLinkCodecRegistryBuilder codecs,
        IZLinkRuntimeFailureReporter? errorSink = null
    )
    {
        _socket = socket;
        _routingId = routingId;
        _codecs = codecs;
        _errorSink = errorSink ?? new ZLinkRuntimeErrorSink();
        SessionId = _routingId.ToHex();
    }

    public string SessionId { get; }

    public RoutingId? RoutingId => _routingId;

    public string? LocalAddr { get; private set; }

    public string? RemoteAddr { get; private set; }

    public bool Write(ZLinkMessage payload, SendFlags flags = SendFlags.None)
    {
        ArgumentNullException.ThrowIfNull(payload);
        if (flags is not (SendFlags.None or SendFlags.DontWait))
            throw new ArgumentOutOfRangeException(nameof(flags));
        var raw = payload.ToRawMessage(_codecs);
        var task = _socket.SendAsync(_routingId, raw);
        if (task.IsCompleted)
        {
            task.GetAwaiter().GetResult();
            return true;
        }

        ZLinkUnawaitedSubmit.Observe(new ValueTask(task), "stream-direct-write", _errorSink);
        return true;
    }

    public ValueTask CloseAsync()
    {
        _socket.DisconnectPeer(_routingId);
        return ValueTask.CompletedTask;
    }

    internal void WriteControlRaw(Message payload, string operationName)
    {
        try
        {
            var task = _socket.SendAsync(_routingId, payload);
            ZLinkUnawaitedSubmit.Observe(new ValueTask(task), operationName, _errorSink);
        }
        catch (OperationCanceledException) { }
        catch (Exception exception)
        {
            _errorSink.ReportRuntimeTaskException(operationName, exception);
        }
    }

    internal SubmitResult TryWriteRaw(Message payload, string operationName)
    {
        try
        {
            var task = _socket.SendAsync(_routingId, payload);
            if (task.IsCompletedSuccessfully)
                return SubmitResult.Ok;
            if (task.IsFaulted)
                return ObserveFaultedSubmit(task, operationName);
            if (task.IsCanceled)
                return SubmitResult.Terminated;

            ZLinkUnawaitedSubmit.Observe(new ValueTask(task), operationName, _errorSink);
            return SubmitResult.Ok;
        }
        catch (ZlinkSubmitException failure)
        {
            return (SubmitResult)(int)failure.Result;
        }
        catch (OperationCanceledException)
        {
            return SubmitResult.Terminated;
        }
        catch (Exception exception)
        {
            _errorSink.ReportRuntimeTaskException(operationName, exception);
            return SubmitResult.InternalError;
        }
    }

    private SubmitResult ObserveFaultedSubmit(Task task, string operationName)
    {
        var exception = task.Exception?.InnerException ?? task.Exception;
        if (exception is ZlinkSubmitException submitFailure)
            return (SubmitResult)(int)submitFailure.Result;
        if (exception is not null)
            _errorSink.ReportRuntimeTaskException(operationName, exception);
        return SubmitResult.InternalError;
    }

    /// <summary>
    ///     How this connection carries unreliable sends. Core reports the connection's transport
    ///     in its ConnectionReady event, and <see cref="UpdateAddresses" /> sets the route from it
    ///     once. A send before that is a bug, not a case with a default route (stream-connector
    ///     spec §5.1: there is no send whose path is unknown).
    /// </summary>
    internal ZLinkStreamRoute Route =>
        (ZLinkStreamRoute)Volatile.Read(ref _route) is var route && route != 0
            ? route
            : throw new InvalidOperationException(
                "STREAM unreliable send before Core reported the connection; its route is not known."
            );

    /// <summary>The route once Core has reported the connection; null before that.</summary>
    internal ZLinkStreamRoute? KnownRoute =>
        Volatile.Read(ref _route) is var route and not 0 ? (ZLinkStreamRoute)route : null;

    /// <summary>
    ///     The header an unreliable send encodes on this connection, built once: the <c>Send</c>
    ///     header on a datagram route (the Core prefix carries channel and generation), or the
    ///     <c>Unreliable</c> (kind 6) header on a byte-stream route.
    /// </summary>
    internal ZlinkStreamHeader UnreliableHeader(
        ZlinkStreamHeader send,
        byte channel,
        ushort bindingGeneration
    ) =>
        Route == ZLinkStreamRoute.ByteStream
            ? ZlinkStreamHeaderCodec.AsUnreliable(send, channel, bindingGeneration)
            : send;

    /// <summary>An unreliable header the codec rejects is the caller's invalid operation.</summary>
    internal static ZLinkFrameworkException InvalidUnreliable(ZlinkStreamException error) =>
        new(ZLinkFrameworkErrorKind.InvalidOperation, error.Message, innerException: error);

    internal Task SubmitRawAsync(
        Message payload,
        CancellationToken cancellationToken,
        byte? unreliableChannel,
        ushort bindingGeneration
    )
    {
        if (unreliableChannel is not { } channel)
            return SubmitRawAsync(payload, cancellationToken);

        using (payload)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var frame = payload.AsReadOnlySpan();
            if (!ZLinkStreamFrameCodec.TryDecode(frame, out var header, out _))
                throw new InvalidOperationException("Unreliable STREAM frame is invalid.");
            // The caller built the header for this route (UnreliableHeader); nothing re-encodes it.
            if (
                ZlinkStreamHeaderCodec.IsUnreliableKind(header)
                != (Route == ZLinkStreamRoute.ByteStream)
            )
                throw new InvalidOperationException(
                    "Unreliable STREAM frame was not built for this connection's route."
                );

            var accepted = _socket.TrySendUnreliable(
                _routingId,
                channel,
                bindingGeneration,
                checked((ushort)header.Length),
                frame[ZLinkStreamFrameCodec.PrefixSize..]
            );

            // Core accepts unreliable sends on every STREAM route; there is no reliable fallback.
            if (!accepted)
                throw new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotSupported);
            return Task.CompletedTask;
        }
    }

    internal Task SubmitRawAsync(Message payload, CancellationToken cancellationToken) =>
        _socket.SendAsync(_routingId, payload, cancellationToken);

    /// <summary>
    ///     Records the addresses Core reports when the connection is ready and sets
    ///     <see cref="Route" /> from the local endpoint's transport, once. An endpoint without a
    ///     known transport, or a later report with another transport, throws here.
    /// </summary>
    public void UpdateAddresses(string? localAddr, string? remoteAddr)
    {
        var route = (int)ZLinkStreamRoutes.FromLocalEndpoint(localAddr);
        var previous = Interlocked.CompareExchange(ref _route, route, 0);
        if (previous != 0 && previous != route)
            throw new InvalidOperationException(
                $"STREAM connection {SessionId} reported a different transport in '{localAddr}'."
            );
        LocalAddr = localAddr;
        RemoteAddr = remoteAddr;
    }

    internal async ValueTask BindActorAsync(
        ZLinkBackendActorRef actor,
        TimeSpan timeout,
        CancellationToken cancellationToken
    )
    {
        await _socket
            .BindActorAsync(_routingId, actor, timeout, cancellationToken)
            .ConfigureAwait(false);
    }

    internal async ValueTask UnbindActorAsync(
        string actorId,
        TimeSpan timeout,
        CancellationToken cancellationToken
    )
    {
        await _socket
            .UnbindActorAsync(_routingId, actorId, timeout, cancellationToken)
            .ConfigureAwait(false);
    }

    internal bool SendBoundActor(
        string actorId,
        IReadOnlyList<Message> parts,
        SendFlags flags = SendFlags.None
    )
    {
        return _socket.SendBoundActor(_routingId, actorId, parts, flags);
    }
}

/// <summary>How a STREAM connection carries unreliable sends (stream-connector spec §5.1).</summary>
internal enum ZLinkStreamRoute
{
    /// <summary>UDP or QUIC: a <c>Send</c> header and the Core unreliable prefix.</summary>
    Datagram = 1,

    /// <summary>
    ///     TCP, TLS, WS, WSS, IPC or INPROC: an <c>Unreliable</c> (kind 6) header in Core's queue.
    /// </summary>
    ByteStream = 2,
}

internal static class ZLinkStreamRoutes
{
    /// <summary>
    ///     The route of a connection from the local endpoint Core reports in ConnectionReady. Core
    ///     names every STREAM transport by that scheme (udp, tcp, tls, ws, wss, ipc, inproc) and has no
    ///     other per-connection transport field. Any other value is an error, not a default.
    /// </summary>
    internal static ZLinkStreamRoute FromLocalEndpoint(string? localEndpoint)
    {
        var separator = localEndpoint?.IndexOf("://", StringComparison.Ordinal) ?? -1;
        return (separator > 0 ? localEndpoint![..separator] : null) switch
        {
            "udp" or "quic" => ZLinkStreamRoute.Datagram,
            "tcp" or "tls" or "ws" or "wss" or "ipc" or "inproc" => ZLinkStreamRoute.ByteStream,
            _ => throw new InvalidOperationException(
                $"STREAM connection local endpoint '{localEndpoint}' names no known transport."
            ),
        };
    }
}
