using Zlink.Framework.Runtime.Streams;

namespace Zlink.Framework.Runtime.Backend.Contracts;

// STREAM keeps a semantic adapter because Framework coordinates actor binding,
// packet receive ownership, and mesh completions through one lifecycle boundary.
// Ordinary DEALER, ROUTER, PUB, and SUB channels use the binding interfaces
// directly; duplicating those interfaces here would add no domain meaning.
internal interface IZLinkBackendStreamSocket : IAsyncDisposable
{
    void Bind(string endpoint);

    void ConfigureUdp(ZLinkConnectTokenVerificationOptions options) =>
        throw new NotSupportedException("The backend does not support STREAM UDP.");

    void SendUnreliable(
        RoutingId routingId,
        byte channel,
        ushort bindingGeneration,
        ushort headerLength,
        ReadOnlySpan<byte> body
    ) => throw new NotSupportedException("The backend does not implement STREAM unreliable send.");

    IZLinkBackendSocketPoller CreateReceivePoller() =>
        throw new NotSupportedException(
            "The backend stream socket does not provide a receive poller."
        );

    void ApplySocketConfig(IZLinkSocketConfig config) { }

    string GetLastEndpoint() => string.Empty;

    void SetTlsServer(string certPath, string keyPath, bool requireClientCert);

    bool RecvPacket(out ZLinkBackendStreamReceive? received, RecvFlags flags = RecvFlags.None);

    Task SendAsync(
        RoutingId routingId,
        Message payload,
        CancellationToken cancellationToken = default
    );

    void DisconnectPeer(RoutingId routingId);

    ValueTask BindActorAsync(
        RoutingId sessionRid,
        ZLinkBackendActorRef actor,
        TimeSpan timeout,
        CancellationToken cancellationToken
    );

    ValueTask UnbindActorAsync(
        RoutingId sessionRid,
        string actorId,
        TimeSpan timeout,
        CancellationToken cancellationToken
    );

    bool SendBoundActor(
        RoutingId sessionRid,
        string actorId,
        IReadOnlyList<Message> parts,
        SendFlags flags
    );
}

internal sealed class ZLinkBackendStreamReceive(
    RoutingId? sourceRoutingId,
    Message? header,
    Message? payload,
    ZLinkStreamUnreliableMetadata? unreliable = null
) : IDisposable
{
    private Message? _header = header;
    private Message? _payload = payload;

    internal RoutingId? SourceRoutingId { get; } = sourceRoutingId;

    internal ZLinkStreamUnreliableMetadata? Unreliable { get; } = unreliable;

    internal bool HasPacket => _header is not null && _payload is not null;

    internal long ByteLength => checked((long)(_header?.Size ?? 0) + (_payload?.Size ?? 0));

    internal (Message Header, Message Payload) TakePacket()
    {
        if (_header is null || _payload is null)
            throw new InvalidDataException(
                "A Core STREAM packet must contain one header and one payload."
            );
        var packet = (_header, _payload);
        _header = null;
        _payload = null;
        return packet;
    }

    public void Dispose()
    {
        Interlocked.Exchange(ref _header, null)?.Dispose();
        Interlocked.Exchange(ref _payload, null)?.Dispose();
    }
}

internal interface IZLinkBackendSocketMonitor : IAsyncDisposable
{
    IZLinkBackendSocketPoller CreateReceivePoller();

    bool TryRecv(out ZLinkBackendSocketMonitorEvent monitorEvent);
}
