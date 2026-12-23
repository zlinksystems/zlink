using System.Collections.Immutable;

namespace Zlink.Framework.Runtime.Streams;

internal sealed class ZLinkSessionContext : IZLinkSessionContext
{
    private readonly ZLinkSessionActorsContext _actorSurface;
    private readonly ZLinkSessionClientContext _client;
    private readonly ZLinkSessionConnectTokens _connectTokens;
    private readonly Func<ValueTask> _closeAsync;
    private readonly Func<CancellationToken, ValueTask> _closeByProxyAsync;
    private readonly IZLinkStream _stream;
    private ImmutableDictionary<ushort, ZLinkSessionBindingEntry> _actorSlots = ImmutableDictionary<
        ushort,
        ZLinkSessionBindingEntry
    >.Empty;
    private ZLinkSessionDispatchContext? _currentDispatch;
    private ZLinkSessionStreamTransport? _transport;

    public ZLinkSessionContext(
        ZLinkFrameworkRuntime runtime,
        IZLinkStream stream,
        IZLinkSessionHandlerRegistry handlers,
        Func<ValueTask> closeAsync,
        Func<CancellationToken, ValueTask> closeByProxyAsync,
        bool actorDispatchEnabled = true,
        ZLinkConnectTokenVerificationRuntime? connectTokenVerification = null,
        string? streamNodeName = null
    )
    {
        Runtime = runtime;
        _stream = stream;
        Handlers = handlers;
        _closeAsync = closeAsync;
        _closeByProxyAsync = closeByProxyAsync;
        ActorCoordinator = new ZLinkSessionActorCoordinator(runtime, stream, actorDispatchEnabled);
        _client = new ZLinkSessionClientContext(this);
        _actorSurface = new ZLinkSessionActorsContext(this, ActorCoordinator);
        _connectTokens = new ZLinkSessionConnectTokens(this, connectTokenVerification);
        StreamNodeName = streamNodeName;
    }

    private ZLinkSessionStreamTransport Transport =>
        _transport ??= new ZLinkSessionStreamTransport(this, _stream, TraceWritten);

    internal ZLinkFrameworkRuntime Runtime { get; }

    internal ZLinkSessionActorCoordinator ActorCoordinator { get; }

    internal ZLinkStreamSessionRuntime? SessionRuntime { get; set; }
    internal string? StreamNodeName { get; }
    internal bool IsAuthenticationDispatch => _authenticationAdmission is not null;
    internal ZLinkSessionConnectTokens TokenLifecycle => _connectTokens;

    internal ZLinkCodecRegistryBuilder Codecs => Runtime.Registration.Codecs;
    internal IZlinkStreamCompressionCodec? CompressionCodec =>
        Runtime.Registration.StreamCompressionCodec;
    internal ZLinkSessionDispatchContext? CurrentDispatchContext => _currentDispatch;

    public string SessionId => _stream.SessionId;

    public RoutingId? RoutingId => _stream.RoutingId;

    public string? LocalAddr => _stream.LocalAddr;

    /// <summary>The Core-backed stream, which knows its unreliable route; null for other streams.</summary>
    internal ZLinkManagedStream? ManagedStream => _stream as ZLinkManagedStream;

    public string? RemoteAddr => _stream.RemoteAddr;

    public IZLinkSessionClient Client => _client;

    public IZLinkSessionActors Actors => _actorSurface;

    public IZLinkSessionHandlerRegistry Handlers { get; }

    public IZLinkConnectTokens ConnectTokens => _connectTokens;

    public ValueTask CloseAsync()
    {
        _connectTokens.MarkClosed();
        return _closeAsync();
    }

    internal ValueTask CloseByProxyAsync(CancellationToken cancellationToken = default)
    {
        _connectTokens.MarkClosed();
        return _closeByProxyAsync(cancellationToken);
    }

    internal async ValueTask<ZLinkOneWaySubmitResult> RelayActorRefAsync(
        ZLinkSessionActor actor,
        Message payload,
        CancellationToken cancellationToken
    )
    {
        var dispatch =
            _currentDispatch
            ?? throw new InvalidOperationException(
                "Session actor relay requires an active stream dispatch."
            );
        var header =
            dispatch.RuntimeState as ZlinkStreamHeader
            ?? throw new InvalidOperationException(
                "Session actor relay requires runtime dispatch state."
            );

        try
        {
            await ActorCoordinator
                .RelayToActorAsync(actor, header, payload, ReplyActorRawAsync, cancellationToken)
                .ConfigureAwait(false);
            return new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Submitted);
        }
        catch (ZLinkFrameworkException failure)
            when (ZLinkMeshCallSupport.TryMapSubmitFailure(failure, out var failed))
        {
            return failed;
        }
        finally
        {
            payload.Dispose();
        }
    }

    internal async ValueTask NotifyActorRefDisconnectedAsync(
        ZLinkSessionActor actor,
        CancellationToken cancellationToken
    )
    {
        await ActorCoordinator
            .NotifyActorDisconnectedAsync(actor, cancellationToken)
            .ConfigureAwait(false);
    }

    internal async ValueTask CleanupAsync(CancellationToken cancellationToken)
    {
        try
        {
            await ActorCoordinator.CleanupAsync(this, cancellationToken).ConfigureAwait(false);
            if (_stream.RoutingId is { } sessionRid)
                Runtime.CleanupActorSessionsForSession(sessionRid);
        }
        finally
        {
            _connectTokens.Release();
        }
    }

    /// <summary>
    ///     Settles the token of an authentication dispatch. A failed one leaves the connection open
    ///     and unauthenticated: only this authentication could bind on it, so every bind goes.
    /// </summary>
    internal async ValueTask FinishAuthenticationAsync(bool handlerSucceeded)
    {
        if (!_connectTokens.FinishAuthentication(handlerSucceeded))
            return;
        try
        {
            await ActorCoordinator
                .CleanupAsync(this, CancellationToken.None)
                .ConfigureAwait(false);
        }
        finally
        {
            _connectTokens.Release();
        }
    }

    private ZLinkAuthenticationAdmission.Lease? _authenticationAdmission;

    internal ZLinkAuthenticationAdmission.Lease? AuthenticationAdmissionForReply(
        ZlinkStreamHeader reply
    ) =>
        _currentDispatch?.RuntimeState is ZlinkStreamHeader request
        && request.RequestSeq == reply.RequestSeq
            ? _authenticationAdmission
            : null;

    internal ZLinkSessionDispatchContext? EnterDispatch(
        ZlinkStreamHeader header,
        ZLinkAuthenticationAdmission.Lease? authentication = null,
        ZLinkStreamUnreliableMetadata? unreliable = null
    )
    {
        if (unreliable is not null && _connectTokens.AwaitingBind)
            return null;

        IZLinkSessionActor? actor = null;
        if (header.ActorSlot is { } slot)
        {
            var binding = FindActor(slot);
            if (
                binding is null
                || (
                    unreliable is { } packet
                    && packet.BindingGeneration != binding.WireBindingGeneration
                )
            )
                return null;
            actor = binding.ActorRef;
        }
        else if (unreliable is { BindingGeneration: not 0 })
            return null;

        var metadata =
            header.Metadata.Count == 0
                ? ZLinkMessageMetadata.Empty
                : new ZLinkMessageMetadata(
                    header
                        .Metadata.Values.Where(entry =>
                            !ZLinkReservedMetadataKey.IsReserved(entry.Key)
                        )
                        .ToDictionary(
                            entry => entry.Key,
                            entry => entry.Value,
                            StringComparer.Ordinal
                        )
                );
        _currentDispatch = new ZLinkSessionDispatchContext(
            header.Name,
            metadata,
            header.RequestSeq.HasValue,
            actor,
            header
        );
        _authenticationAdmission = authentication;
        return _currentDispatch;
    }

    internal void ExitDispatch()
    {
        _currentDispatch = null;
        _authenticationAdmission = null;
    }

    internal bool Write(Message payload)
    {
        return Transport.Write(payload);
    }

    private ZLinkSessionBindingEntry? FindActor(ushort slot) =>
        Volatile.Read(ref _actorSlots).GetValueOrDefault(slot);

    // The binding table serializes writes. Dispatch reads the published session slots.
    internal void PublishActorSlot(ZLinkSessionBindingEntry binding) =>
        Volatile.Write(ref _actorSlots, _actorSlots.SetItem(binding.ActorRef.Slot, binding));

    internal void RetireActorSlot(ZLinkSessionBindingEntry binding)
    {
        var slot = binding.ActorRef.Slot;
        if (
            _actorSlots.TryGetValue(slot, out var active)
            && ReferenceEquals(active.ActorRef, binding.ActorRef)
        )
            Volatile.Write(ref _actorSlots, _actorSlots.Remove(slot));
    }

    internal ValueTask SendActorBoundAsync(ZLinkSessionBindingEntry binding) =>
        ZLinkStreamControlFrames.SendActorBoundAsync(
            _stream,
            binding.ActorRef.Slot,
            binding.ActorRef.ActorId,
            binding.WireBindingGeneration
        );

    internal ValueTask SendActorUnboundAsync(ushort slot) =>
        ZLinkStreamControlFrames.SendActorUnboundAsync(_stream, slot, CancellationToken.None);

    internal async ValueTask<bool> SubmitOutboundAsync(
        Message payload,
        byte? unreliableChannel,
        ushort bindingGeneration
    )
    {
        if (_stream is not ZLinkManagedStream)
        {
            if (unreliableChannel is not null)
            {
                payload.Dispose();
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.InvalidOperation,
                    "The current Session binding has no unreliable route."
                );
            }
            return Write(payload);
        }
        await SubmitAsync(payload, header: null, unreliableChannel, bindingGeneration)
            .ConfigureAwait(false);
        return true;
    }

    /// <summary>
    ///     Every unreliable send of this session passes here: the session's own and the pushes of
    ///     its bound Actors, whose binding is published before the bind has finished. A push has no
    ///     <paramref name="header" />, and its own path traces it.
    /// </summary>
    internal async ValueTask<ZLinkOneWaySubmitResult> SubmitAsync(
        Message payload,
        ZlinkStreamHeader? header,
        byte? unreliableChannel,
        ushort bindingGeneration
    )
    {
        if (unreliableChannel is not null && _connectTokens.AwaitingBind)
        {
            payload.Dispose();
            ZLinkRuntimeMetrics.RecordUnreliableStreamDrop("stale_binding");
            return new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Submitted);
        }
        try
        {
            await Transport
                .SubmitAsync(
                    header,
                    payload,
                    CancellationToken.None,
                    unreliableChannel,
                    bindingGeneration
                )
                .ConfigureAwait(false);
        }
        catch (ZlinkSubmitException error)
        {
            throw ZLinkSubmitFailureMapper.CreateException(error, "Session send");
        }
        catch (ObjectDisposedException error)
        {
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.ShuttingDown,
                "Session socket was closed.",
                innerException: error
            );
        }
        if (header is not null)
            TraceWritten(header);
        return new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Submitted);
    }

    internal void TraceWritten(ZlinkStreamHeader header)
    {
        var outcome = header.Kind is ZlinkStreamMessageKind.Response or ZlinkStreamMessageKind.Error
            ? ZLinkMessageFlowOutcome.Replied
            : ZLinkMessageFlowOutcome.Sent;
        var flow = Runtime.Flow;
        if (!flow.Enabled(outcome))
            return;

        var messageKind = header.Kind switch
        {
            ZlinkStreamMessageKind.Response => ZLinkDispatchMessageKind.Response,
            ZlinkStreamMessageKind.Error => ZLinkDispatchMessageKind.Error,
            _ => ZLinkDispatchMessageKind.Send,
        };
        flow.Trace(
            new ZLinkMessageFlowEvent(
                outcome,
                ZLinkDispatchErrorSurface.StreamSession,
                messageKind,
                header.Name,
                CorrelationId: header.CorrelationId,
                SourceRid: RoutingId?.ToString()
            )
            {
                StreamSessionId = SessionId,
            }
        );
    }

    internal ValueTask ReplyActorRawAsync(
        ZlinkStreamHeader requestHeader,
        ZLinkActorReply reply,
        CancellationToken cancellationToken
    )
    {
        if (!TryClaimReply(requestHeader))
            throw new InvalidOperationException("The reply token has already been used.");
        return Transport.ReplyRawAsync(requestHeader, reply, cancellationToken);
    }

    internal ValueTask ReplyErrorAsync(
        ZlinkStreamHeader requestHeader,
        Exception exception,
        CancellationToken cancellationToken
    )
    {
        return Transport.ReplyErrorAsync(requestHeader, exception, cancellationToken);
    }

    private bool TryClaimReply(ZlinkStreamHeader requestHeader)
    {
        return _currentDispatch is { } dispatch
            && ReferenceEquals(dispatch.RuntimeState, requestHeader)
            && dispatch.TryClaimReply();
    }
}

internal sealed class ZLinkSessionClientContext(ZLinkSessionContext context) : IZLinkSessionClient
{
    public IZLinkSessionSendCall Send<TMessage>(TMessage message)
    {
        return new ZLinkSessionSendCall<TMessage>(context, message);
    }

    public IZLinkSessionReplyCall Reply<TMessage>(TMessage message)
    {
        return new ZLinkSessionReplyCall<TMessage>(context, message);
    }
}

internal sealed class ZLinkSessionActorsContext(
    ZLinkSessionContext context,
    ZLinkSessionActorCoordinator actors
) : IZLinkSessionActors
{
    public IReadOnlyCollection<IZLinkSessionActor> Bound => actors.BoundActors;

    public ValueTask<IZLinkSessionActor> BindAsync(
        ActorRef actor,
        CancellationToken cancellationToken = default
    )
    {
        return context.TokenLifecycle.Enabled
            ? BindCoreAsync(actor, cancellationToken)
            : actors.BindActorAsync(context, actor, cancellationToken);
    }

    public ValueTask<IZLinkSessionActor> BindOrGetAsync(
        ActorRef actor,
        CancellationToken cancellationToken = default
    )
    {
        return context.TokenLifecycle.Enabled
            ? BindCoreAsync(actor, cancellationToken)
            : actors.BindOrGetActorAsync(context, actor, cancellationToken);
    }

    private async ValueTask<IZLinkSessionActor> BindCoreAsync(
        ActorRef actor,
        CancellationToken cancellationToken
    )
    {
        if (!context.TokenLifecycle.TryAuthorizeBind(out var reservation))
            throw AuthenticationFailed();
        var bound = await actors
            .BindActorAsync(context, actor, cancellationToken)
            .ConfigureAwait(false);
        if (context.TokenLifecycle.TryBound(reservation))
            return bound;
        await actors.UnbindActorAsync(context, bound).ConfigureAwait(false);
        throw AuthenticationFailed();
    }

    private static ZLinkFrameworkException AuthenticationFailed() =>
        new(ZLinkFrameworkErrorKind.InvalidOperation, "Authentication failed.");

    public IZLinkSessionActor? Find(string actorId)
    {
        return actors.FindActor(actorId);
    }
}
