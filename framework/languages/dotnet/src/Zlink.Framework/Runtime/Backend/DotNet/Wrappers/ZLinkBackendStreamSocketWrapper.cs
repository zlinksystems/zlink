using Zlink.Framework.Runtime.Backend.DotNet.Mappings;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Streams;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;

namespace Zlink.Framework.Runtime.Backend.DotNet.Wrappers;

// RouteMesh 10.0.0 STREAM seam. Raw framed I/O stays on IStreamSocket; the
// bound-actor plane (bind/unbind/relay) moved onto IStreamSessionService, created
// from the owning MeshNode. Actor identity is resolved to a full ActorRef via the
// session bindings table so the framework seam can keep its actor-id-keyed shape.
internal sealed class ZLinkBackendStreamSocketWrapper : IZLinkBackendStreamSocket
{
    private readonly IStreamSocket _socket;
    private readonly IMeshNode _node;
    private readonly ZLinkMeshCompletionTable _completions;
    private readonly ZLinkMeshDispatchPump? _ownedCompletionPump;
    private readonly bool _ownsNode;
    private readonly ZLinkStateLane _lane = new();
    private IStreamSessionService? _session;
    private bool _sessionStarted;

    // The shared Framework MeshNode supplies its completion table and owns its
    // pump. A standalone StreamNode supplies a private table and pump owned by
    // this wrapper, so bind/unbind use the same terminal-completion contract.
    public ZLinkBackendStreamSocketWrapper(
        IStreamSocket socket,
        IMeshNode node,
        ZLinkMeshCompletionTable completions,
        bool ownsNode,
        ZLinkMeshDispatchPump? ownedCompletionPump = null
    )
    {
        _socket = socket;
        _node = node;
        _completions = completions ?? throw new ArgumentNullException(nameof(completions));
        _ownsNode = ownsNode;
        _ownedCompletionPump = ownedCompletionPump;
    }

    internal IStreamSocket NativeSocket => _socket;

    public IZLinkBackendSocketPoller CreateReceivePoller() =>
        ZLinkBackendSocketPoller.Create(_socket);

    public void LimitLinger(TimeSpan remaining)
    {
        if (remaining <= TimeSpan.Zero)
            _socket.Options.Linger = TimeSpan.Zero;
        else if (_socket.Options.Linger > remaining)
            _socket.Options.Linger = remaining;
    }

    public void ApplySocketConfig(IZLinkSocketConfig config)
    {
        ZLinkBackendSocketOptionsMapper.Apply(_socket.Options, config);
        // Core uses -1 as the explicit unlimited value. The Framework's
        // StreamNode value 0 must not leave a binding-specific default in use.
        if (config.MaxMessageSize == 0)
            _socket.Options.MaxMessageSize = -1;
    }

    public string GetLastEndpoint() => _socket.Options.LastEndpoint;

    private IStreamSessionService Session()
    {
        return AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (_session is null)
                {
                    _session = _node.CreateStreamSessionService(_socket);
                    _session.Start();
                    _sessionStarted = true;
                }

                return _session;
            })
        );
    }

    public void Bind(string endpoint)
    {
        // Core fixes the receive mode on the first successful bind.
        if (_socket.Options.ReceiveMode != StreamReceiveMode.Packet)
            _socket.Options.ReceiveMode = StreamReceiveMode.Packet;
        _socket.Bind(endpoint);
    }

    public void ConfigureUdp(ZLinkConnectTokenVerificationOptions options) =>
        _socket.Options.ConfigureUdp(
            options.Key!,
            options.PreviousKey,
            options.ProtocolId!.Value,
            options.SpotAddress
        );

    public bool TrySendUnreliable(
        RoutingId routingId,
        byte channel,
        ushort bindingGeneration,
        ushort headerLength,
        ReadOnlySpan<byte> body
    ) => _socket.TrySendUnreliable(routingId, channel, bindingGeneration, headerLength, body);

    public void SetTlsServer(string certPath, string keyPath, bool requireClientCert)
    {
        _socket.SetTlsServer(certPath, keyPath, requireClientCert);
    }

    public bool RecvPacket(
        out ZLinkBackendStreamReceive? received,
        RecvFlags flags = RecvFlags.None
    )
    {
        var packet = StreamPacket.Create();
        try
        {
            if (!_socket.RecvPacket(packet, flags))
            {
                packet.Dispose();
                received = null;
                return false;
            }

            var routingId = packet.RoutingId;
            ZLinkStreamUnreliableMetadata? unreliable = packet.UdpInfo is { } udp
                ? new ZLinkStreamUnreliableMetadata(udp.Channel, udp.BindingGeneration)
                : null;
            var header = packet.Header is { } receivedHeader
                ? Message.From(receivedHeader.AsReadOnlySpan())
                : null;
            Message? body = null;
            try
            {
                body = packet.Body is { } receivedBody
                    ? Message.From(receivedBody.AsReadOnlySpan())
                    : null;
            }
            catch
            {
                header?.Dispose();
                throw;
            }
            packet.Dispose();
            received = new ZLinkBackendStreamReceive(routingId, header, body, unreliable);
            return true;
        }
        catch
        {
            packet.Dispose();
            throw;
        }
    }

    public async Task SendAsync(
        RoutingId routingId,
        Message payload,
        CancellationToken cancellationToken = default
    )
    {
        try
        {
            await _socket
                .Send(routingId)
                .Message(payload)
                .Async(cancellationToken)
                .EnsureAcceptedAsync()
                .ConfigureAwait(false);
        }
        finally
        {
            ZLinkMessageParts.Dispose(payload);
        }
    }

    public void DisconnectPeer(RoutingId routingId)
    {
        try
        {
            _socket.DisconnectRid(routingId);
        }
        catch (ZlinkConnectException exception)
            when (exception.Result == ZlinkConnectException.ErrorCode.NotFound)
        {
            // The physical close is already complete. The session lifecycle
            // still owns local cleanup and binding removal.
        }
    }

    public async ValueTask BindActorAsync(
        RoutingId sessionRid,
        ZLinkBackendActorRef actor,
        TimeSpan timeout,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        var submit = await SubmitAndAwaitOperationAsync(
                id => Session().BindActor(sessionRid, ToNativeActor(actor), id, timeout),
                cancellationToken
            )
            .ConfigureAwait(false);
        ThrowIfSubmitFailed(submit);
    }

    private ActorRef ToNativeActor(ZLinkBackendActorRef actor)
    {
        if (_node is not ZLinkManagedMeshNode managed)
            throw new InvalidOperationException(
                "Actor binding requires the Framework managed MeshNode."
            );
        return actor.ToNative(managed.MeshName);
    }

    public ValueTask UnbindActorAsync(
        RoutingId sessionRid,
        string actorId,
        TimeSpan timeout,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        var session = Session();
        foreach (var binding in session.Bindings(sessionRid))
            if (string.Equals(binding.Actor.ActorId, actorId, StringComparison.Ordinal))
            {
                return UnbindAndAwaitAsync(
                    session,
                    sessionRid,
                    binding,
                    timeout,
                    cancellationToken
                );
            }

        return ValueTask.CompletedTask;
    }

    // Awaits a MeshNode operation (StreamBind/StreamUnbind) to terminal
    // completion so bind/unbind are observably complete (spec 31 §7 — binding
    // update runs on the infrastructure claim).
    private async ValueTask UnbindAndAwaitAsync(
        IStreamSessionService session,
        RoutingId sessionRid,
        StreamSessionBinding binding,
        TimeSpan timeout,
        CancellationToken cancellationToken
    )
    {
        var submit = await SubmitAndAwaitOperationAsync(
                id =>
                    session.UnbindActor(
                        sessionRid,
                        binding.Actor,
                        binding.BindingGeneration,
                        id,
                        timeout
                    ),
                cancellationToken
            )
            .ConfigureAwait(false);
        ThrowIfSubmitFailed(submit);
    }

    private async ValueTask<SubmitResult> SubmitAndAwaitOperationAsync(
        Func<MeshOperationId, SubmitResult> submitOperation,
        CancellationToken cancellationToken
    )
    {
        var correlationId = _node.AllocateOperationId();
        var completion = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var submit = _completions.RegisterBeforeSubmit(
            correlationId,
            (record, parts) =>
            {
                ZLinkMessageParts.DisposeAll(parts);
                var result = ZLinkMeshCompletionTable.MapResult(
                    record.TerminalResult,
                    record.FailureErrno
                );
                if (result == RequestResult.Ok)
                    completion.TrySetResult();
                else
                    completion.TrySetException(
                        new ZlinkRequestException((ZlinkRequestException.ErrorCode)(int)result)
                    );
            },
            submitOperation
        );
        if (submit != SubmitResult.Ok)
            return submit;
        await using (
            _completions
                .RegisterCancellation(
                    correlationId,
                    cancellationToken,
                    () => completion.TrySetCanceled(cancellationToken)
                )
                .ConfigureAwait(false)
        )
            await completion.Task.ConfigureAwait(false);
        return SubmitResult.Ok;
    }

    private static void ThrowIfSubmitFailed(SubmitResult submit)
    {
        if (submit != SubmitResult.Ok)
            throw new ZlinkSubmitException((ZlinkSubmitException.ErrorCode)(int)submit);
    }

    public bool SendBoundActor(
        RoutingId sessionRid,
        string actorId,
        IReadOnlyList<Message> parts,
        SendFlags flags
    )
    {
        var session = Session();
        foreach (var binding in session.Bindings(sessionRid))
            if (string.Equals(binding.Actor.ActorId, actorId, StringComparison.Ordinal))
                return AwaitStateLane(
                    _lane.RunAsync(() =>
                    {
                        ThrowIfSubmitFailed(
                            session.SendToActor(sessionRid, binding.Actor, parts, flags)
                        );
                        return true;
                    })
                );

        return false;
    }

    public async ValueTask DisposeAsync()
    {
        var session = await _lane
            .RunAsync(() =>
            {
                var started = _sessionStarted ? _session : null;
                return started;
            })
            .ConfigureAwait(false);

        if (session is not null)
            await session.DisposeAsync().ConfigureAwait(false);
        await _lane.RunAsync(() => _session = null).ConfigureAwait(false);
        await _socket.DisposeAsync().ConfigureAwait(false);

        // The shared framework MeshNode is owned by its spot node runtime; only a
        // standalone minted node is disposed here.
        if (_ownsNode)
        {
            if (_ownedCompletionPump is not null)
                await _ownedCompletionPump.DisposeAsync().ConfigureAwait(false);
            await _node.DisposeAsync().ConfigureAwait(false);
        }
        await _lane.DisposeAsync().ConfigureAwait(false);
    }
}
