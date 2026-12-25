namespace Zlink.Framework.Runtime.Streams;

internal sealed class ZLinkSessionActor : IZLinkSessionActor
{
    private readonly Lazy<Task> _disconnectTask;
    private int _slot;

    internal ZLinkSessionContext Context { get; }

    internal RoutingId SessionRid { get; }

    internal string BindingToken { get; }
    internal ushort Slot => checked((ushort)Volatile.Read(ref _slot));
    public string ActorId { get; }

    internal ZLinkSessionActor(
        ZLinkSessionContext context,
        string actorId,
        RoutingId sessionRid,
        string bindingToken,
        ushort slot = 1
    )
    {
        Context = context;
        ActorId = actorId;
        SessionRid = sessionRid;
        BindingToken = bindingToken;
        _slot = slot;
        _disconnectTask = new Lazy<Task>(
            () => Context.NotifyActorRefDisconnectedAsync(this, CancellationToken.None).AsTask(),
            LazyThreadSafetyMode.ExecutionAndPublication
        );
    }

    internal void AssignSlot(ushort slot)
    {
        if (slot == 0 || Interlocked.CompareExchange(ref _slot, slot, 0) != 0)
            throw new InvalidOperationException("Session Actor slot is already assigned.");
    }

    public ActorRef Ref => Route.Ref;

    internal ZLinkSessionBindingRoute Route => ZLinkStateLaneWait.AwaitStateLane(GetRouteAsync());

    internal async ValueTask<ZLinkSessionBindingRoute> GetRouteAsync()
    {
        var route = await Context.Runtime.GetSessionActorRouteAsync(this).ConfigureAwait(false);
        return route
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                $"Actor '{ActorId}' session binding is stale.",
                ZLinkRetryAdvice.RetryAfterBackoff
            );
    }

    public ValueTask RelayAsync(ZLinkMessage payload)
    {
        ArgumentNullException.ThrowIfNull(payload);
        var dispatched = Context.CurrentDispatchContext?.RuntimeState as ZlinkStreamHeader;
        var raw = ZLinkOutboundEncoding.Encode(
            Context.Runtime.Flow,
            new ZLinkOutboundMessage(
                ZLinkDispatchErrorSurface.StreamSession,
                dispatched?.RequestSeq is null
                    ? ZLinkDispatchMessageKind.Send
                    : ZLinkDispatchMessageKind.Request,
                // The Actor receives the packet under the name it arrived with.
                dispatched?.Name,
                ActorId: ActorId,
                SessionRid: SessionRid,
                CorrelationId: dispatched?.CorrelationId,
                MessageType: payload.DeclaredType
            ),
            (payload, Context.Runtime.Registration.Codecs),
            static state => state.payload.ToRawMessage(state.Codecs)
        );
        return Context
            .RelayActorRefAsync(this, raw, Context.Runtime.ShutdownToken)
            .EnsureAcceptedAsync("Session Actor relay", ZLinkFrameworkErrorKind.NotFound);
    }

    public ValueTask NotifyDisconnectedAsync(CancellationToken cancellationToken = default)
    {
        var notification = _disconnectTask.Value;

        return cancellationToken.CanBeCanceled
            ? new ValueTask(notification.WaitAsync(cancellationToken))
            : new ValueTask(notification);
    }
}
