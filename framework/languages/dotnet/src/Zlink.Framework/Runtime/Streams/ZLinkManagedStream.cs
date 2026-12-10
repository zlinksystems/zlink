namespace Zlink.Framework.Runtime.Streams;

internal sealed class ZLinkManagedStream : IZLinkStream
{
    private readonly ZLinkCodecRegistryBuilder _codecs;
    private readonly RoutingId _routingId;
    private readonly IZLinkBackendStreamSocket _socket;

    public ZLinkManagedStream(
        IZLinkBackendStreamSocket socket,
        RoutingId routingId,
        ZLinkCodecRegistryBuilder codecs
    )
    {
        _socket = socket;
        _routingId = routingId;
        _codecs = codecs;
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
        return WriteRaw(raw);
    }

    public ValueTask CloseAsync()
    {
        _socket.DisconnectPeer(_routingId);
        return ValueTask.CompletedTask;
    }

    internal bool WriteRaw(Message payload)
    {
        _ = _socket.SendAsync(_routingId, payload);
        return true;
    }

    internal Task SubmitRawAsync(
        Message payload,
        CancellationToken cancellationToken,
        byte? unreliableChannel,
        ushort bindingGeneration
    )
    {
        if (unreliableChannel is { } channel)
        {
            try
            {
                cancellationToken.ThrowIfCancellationRequested();
                var frame = payload.AsReadOnlySpan();
                if (!ZLinkStreamFrameCodec.TryDecode(frame, out var header, out _))
                    throw new InvalidOperationException("Unreliable STREAM frame is invalid.");

                if (
                    _socket.TrySendUnreliable(
                        _routingId,
                        channel,
                        bindingGeneration,
                        checked((ushort)header.Length),
                        frame[ZLinkStreamFrameCodec.PrefixSize..]
                    )
                )
                {
                    payload.Dispose();
                    return Task.CompletedTask;
                }
            }
            catch
            {
                payload.Dispose();
                throw;
            }
        }
        return SubmitRawAsync(payload, cancellationToken);
    }

    internal Task SubmitRawAsync(Message payload, CancellationToken cancellationToken) =>
        _socket.SendAsync(_routingId, payload, cancellationToken);

    public void UpdateAddresses(string? localAddr, string? remoteAddr)
    {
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
