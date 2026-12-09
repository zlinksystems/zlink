namespace Zlink.Framework.Runtime.Streams;

internal sealed class ZLinkManagedStream : IZLinkStream
{
    private static readonly ZlinkStreamHeaderCodec UnreliableHeaderCodec = new();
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

    /// <summary>
    ///     True when this route is a datagram (UDP or QUIC) connection. Its unreliable sends keep
    ///     the <c>Send</c> header and the Core unreliable prefix carries the channel and binding
    ///     generation. Every other route sends an <c>Unreliable</c> (kind 6) header through Core's
    ///     per-connection unreliable queue (stream-connector spec §5.1). A route whose local
    ///     address is not known yet uses kind 6, which receivers accept on either path.
    /// </summary>
    internal bool IsDatagramRoute =>
        LocalAddr is { } local
        && (
            local.StartsWith("udp://", StringComparison.OrdinalIgnoreCase)
            || local.StartsWith("quic://", StringComparison.OrdinalIgnoreCase)
        );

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
            if (!ZLinkStreamFrameCodec.TryDecode(frame, out var header, out var body))
                throw new InvalidOperationException("Unreliable STREAM frame is invalid.");

            bool accepted;
            if (IsDatagramRoute)
            {
                accepted = _socket.TrySendUnreliable(
                    _routingId,
                    channel,
                    bindingGeneration,
                    checked((ushort)header.Length),
                    frame[ZLinkStreamFrameCodec.PrefixSize..]
                );
            }
            else
            {
                ReadOnlyMemory<byte> unreliableHeader;
                try
                {
                    unreliableHeader = UnreliableHeaderCodec.EncodeUnreliable(
                        header,
                        channel,
                        bindingGeneration
                    );
                }
                catch (ZlinkStreamException error)
                    when (error.Error.Code == ZlinkStreamErrorCode.ValidationFailed)
                {
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.InvalidOperation,
                        error.Message,
                        innerException: error
                    );
                }

                var unreliableBody = new byte[unreliableHeader.Length + body.Length];
                unreliableHeader.Span.CopyTo(unreliableBody);
                body.CopyTo(unreliableBody.AsSpan(unreliableHeader.Length));
                accepted = _socket.TrySendUnreliable(
                    _routingId,
                    channel,
                    bindingGeneration,
                    checked((ushort)unreliableHeader.Length),
                    unreliableBody
                );
            }

            // Core accepts unreliable sends on every STREAM route; there is no reliable fallback.
            if (!accepted)
                throw new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotSupported);
            return Task.CompletedTask;
        }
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
