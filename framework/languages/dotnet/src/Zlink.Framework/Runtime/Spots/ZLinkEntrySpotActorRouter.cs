namespace Zlink.Framework.Runtime.Spots;

internal sealed class ZLinkEntrySpotActorRouter(ZLinkFrameworkRuntime runtime)
{
    private readonly ZLinkDispatchErrorReporter _dispatchErrors = new(
        runtime.Registration.DispatchOptions,
        runtime: runtime
    );

    public async ValueTask<bool> TryAsync(
        ZLinkFrameworkComponentState state,
        IZLinkActor actor,
        ZlinkStreamHeader header,
        Message body,
        CancellationToken cancellationToken,
        RoutingId? sourceSessionRid
    )
    {
        foreach (var node in state.SpotNodes.Values)
        {
            var activation = node.EntrySpotActivation;
            if (
                activation is null
                || !activation.TryResolveActorPacket(actor.GetType(), header, out var descriptor)
                || descriptor is null
            )
                continue;

            // The only caller (the dispatch router's send path) already
            // holds this actor's dispatch turn; re-entering the mailbox
            // here deadlocks the actor permanently.
            try
            {
                await activation
                    .InvokeActorPacketAsync(descriptor, actor, header, body, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (ZLinkStreamPayloadDecodeException ex)
            {
                CreateActorFlow(actor, header, ZLinkDispatchMessageKind.ActorSend, sourceSessionRid)
                    .PayloadDecodeFailed(
                        _dispatchErrors,
                        ZLinkDispatchErrorAction.Drop,
                        ex.DecodeException
                    );
            }
            catch (Exception ex)
                when (header.Kind == ZlinkStreamMessageKind.Send
                    && (
                        ex is not OperationCanceledException
                        || !cancellationToken.IsCancellationRequested
                    )
                )
            {
                // A SEND reports its handler failure after relay admission or seal hold.
                if (_dispatchErrors.Enabled)
                    CreateActorFlow(
                            actor,
                            header,
                            ZLinkDispatchMessageKind.ActorSend,
                            sourceSessionRid
                        )
                        .HandlerException(_dispatchErrors, ZLinkDispatchErrorAction.Drop, ex);
            }

            return true;
        }

        return false;
    }

    public async ValueTask<EntrySpotActorReplyDispatchResult> TrySubmitForReplyAsync(
        ZLinkFrameworkComponentState state,
        IZLinkActor actor,
        ZLinkActorRuntimeState runtimeState,
        ZlinkStreamHeader header,
        Message body,
        bool callerOwnsDispatchTurn,
        bool relocationReplay,
        CancellationToken cancellationToken,
        RoutingId? sourceSessionRid,
        TimeSpan? requestDeadline = null
    )
    {
        foreach (var node in state.SpotNodes.Values)
        {
            var activation = node.EntrySpotActivation;
            if (
                activation is null
                || !activation.TryResolveActorPacket(actor.GetType(), header, out var descriptor)
                || descriptor is null
            )
                continue;

            var flow = CreateActorFlow(
                actor,
                header,
                ZLinkDispatchMessageKind.ActorRequest,
                sourceSessionRid
            );
            flow.Trace(_dispatchErrors, ZLinkMessageFlowOutcome.Received);

            // A caller inside the actor's dispatch turn (the dispatch
            // router) must not re-enter the mailbox — that deadlocks the
            // actor. Turnless callers (the entry pump) still serialize
            // through it.
            try
            {
                var reply = callerOwnsDispatchTurn
                    ? await activation
                        .InvokeActorPacketForReplyAsync(
                            descriptor,
                            actor,
                            header,
                            body,
                            cancellationToken: cancellationToken
                        )
                        .ConfigureAwait(false)
                    : await runtimeState
                        .ExecuteDispatchAsync(
                            ct =>
                                requestDeadline is { } due && runtime.ExpiredAtReopening(due)
                                    ? ValueTask.FromResult<ZLinkActorReply>(
                                        ZLinkActorReply.FromError(
                                            ZLinkRequestFailureMapper.CreateTimedOutRequestException(
                                                "Actor request"
                                            )
                                        )
                                    )
                                    : activation.InvokeActorPacketForReplyAsync(
                                        descriptor,
                                        actor,
                                        header,
                                        body,
                                        ct
                                    ),
                            countAsPendingRequest: true,
                            cancellationToken: cancellationToken,
                            allowRelocationReplay: relocationReplay
                        )
                        .ConfigureAwait(false);
                flow.Trace(_dispatchErrors, ZLinkMessageFlowOutcome.Replied);
                return new EntrySpotActorReplyDispatchResult(true, reply);
            }
            catch (ZLinkStreamPayloadDecodeException ex)
            {
                flow.PayloadDecodeFailed(
                    _dispatchErrors,
                    ZLinkDispatchErrorAction.ReplyError,
                    ex.DecodeException
                );
                return new EntrySpotActorReplyDispatchResult(
                    true,
                    ZLinkActorReply.FromError(ex.DecodeException)
                );
            }
            catch (Exception ex)
            {
                if (_dispatchErrors.Enabled)
                    _dispatchErrors.Report(
                        new ZLinkDispatchFailure(
                            ZLinkDispatchErrorSurface.SpotActor,
                            ZLinkDispatchMessageKind.ActorRequest,
                            ZLinkDispatchErrorReason.HandlerException,
                            ZLinkDispatchErrorAction.ReplyError,
                            header.Name,
                            ActorId: actor.Context.ActorId,
                            CorrelationId: header.CorrelationId,
                            Exception: ex,
                            StreamSessionId: _dispatchErrors.Enabled
                            && sourceSessionRid is { IsEmpty: false } sessionRid
                                ? sessionRid.ToHex()
                                : null
                        )
                    );
                return new EntrySpotActorReplyDispatchResult(true, ZLinkActorReply.FromError(ex));
            }
        }

        return new EntrySpotActorReplyDispatchResult(false, null);
    }

    private ZLinkDispatchFlowScope CreateActorFlow(
        IZLinkActor actor,
        ZlinkStreamHeader header,
        ZLinkDispatchMessageKind messageKind,
        RoutingId? sourceSessionRid
    )
    {
        return new ZLinkDispatchFlowScope(
            ZLinkDispatchErrorSurface.SpotActor,
            _dispatchErrors.Flow.CaptureEnabled,
            messageKind,
            header.Name,
            correlationId: header.CorrelationId,
            actorId: actor.Context.ActorId,
            streamSessionId: _dispatchErrors.Flow.CaptureEnabled
            && sourceSessionRid is { IsEmpty: false } sessionRid
                ? sessionRid.ToHex()
                : null
        );
    }

    public async ValueTask NotifyJoinedAsync(
        ZLinkFrameworkComponentState state,
        IZLinkActor actor,
        RoutingId targetNodeRid,
        ZLinkDispatchErrorSurface surface,
        CancellationToken? stopToken = null
    )
    {
        foreach (var node in state.SpotNodes.Values)
        {
            if (
                node.Node.RoutingId != targetNodeRid
                || node.EntrySpotActivation is not { } activation
                || !activation.TryResolveActorJoined(actor.GetType(), out var descriptor)
                || descriptor is null
            )
                continue;

            await activation
                .InvokeActorJoinedAsync(
                    descriptor,
                    actor,
                    surface,
                    stopToken ?? runtime.ShutdownToken
                )
                .ConfigureAwait(false);
        }
    }

    public async ValueTask<ZLinkActorCreateResponse> NotifyCreatedAsync(
        ZLinkFrameworkComponentState state,
        IZLinkActor actor,
        ZLinkMessage createRequest,
        RoutingId? targetNodeRid,
        CancellationToken cancellationToken,
        bool durableCreation
    )
    {
        foreach (var node in state.SpotNodes.Values)
        {
            if (targetNodeRid is not null && node.Node.RoutingId != targetNodeRid)
                continue;
            if (
                node.EntrySpotActivation is not { } activation
                || !activation.TryResolveActorCreated(actor.GetType(), out var descriptor)
                || descriptor is null
            )
                continue;

            return await activation
                .InvokeActorCreateAsync(
                    descriptor,
                    actor,
                    createRequest,
                    cancellationToken,
                    durableCreation
                )
                .ConfigureAwait(false);
        }

        return ZLinkActorCreateResponse.Accept();
    }

    public async ValueTask<bool> TryNotifyDisconnectedAsync(
        ZLinkFrameworkComponentState state,
        IZLinkActor actor,
        RoutingId? targetNodeRid,
        CancellationToken cancellationToken
    )
    {
        var handled = false;
        foreach (var node in state.SpotNodes.Values)
        {
            if (targetNodeRid is not null && node.Node.RoutingId != targetNodeRid)
                continue;

            var activation = node.EntrySpotActivation;
            if (
                activation is null
                || !activation.TryResolveActorDisconnected(actor.GetType(), out var descriptor)
                || descriptor is null
            )
                continue;

            await activation
                .InvokeActorDisconnectedAsync(descriptor, actor, cancellationToken)
                .ConfigureAwait(false);
            handled = true;
        }

        return handled;
    }
}
