using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Identifiers;

namespace Zlink.Framework.Runtime.Actors;

/// <summary>The execution turns the caller of an Actor dispatch already owns.</summary>
internal enum ZLinkActorTurnClaim
{
    None,

    /// <summary>The Actor FIFO turn. The joined Spot still orders its own handlers.</summary>
    Actor,

    /// <summary>The Actor FIFO turn and the joined Spot's turn (relocation replay).</summary>
    ActorAndSpot,

    /// <summary>
    /// The FIFO ended the frame without a turn. No handler may run it: a new turn would come
    /// behind frames that were accepted later.
    /// </summary>
    Lost,
}

internal sealed class ZLinkActorDispatchRouter(
    ZLinkFrameworkRuntime runtime,
    ZLinkActorSessionRegistry actorSessions,
    Func<IZLinkActor, ZLinkActorRuntimeState, ZLinkActorContext> ensureActorContext
)
{
    private readonly ZLinkDispatchErrorReporter _dispatchErrors = new(
        runtime.Registration.DispatchOptions,
        runtime.Services.GetService<ILoggerFactory>()?.CreateLogger<ZLinkActorDispatchRouter>(),
        runtime
    );

    public async ValueTask SubmitByIdAsync(
        string actorId,
        ZlinkStreamHeader header,
        Message payload,
        CancellationToken cancellationToken,
        Action? releaseIngress
    )
    {
        var state = await actorSessions
            .GetOrCreateAsync(ZLinkActorId.FromBoundary(actorId, nameof(actorId)))
            .ConfigureAwait(false);
        var actor =
            state.Actor
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"Actor '{actorId}' is not active."
            );

        if (releaseIngress is null)
        {
            await Async(actor, state, header, payload, false, cancellationToken, null)
                .ConfigureAwait(false);
            return;
        }

        ensureActorContext(actor, state);
        // The Actor FIFO owns the payload after the session relay returns.
        var ownedPayload = new Message();
        try
        {
            payload.Move(ownedPayload);
            await state
                .AdmitDispatchAsync(
                    async _ =>
                    {
                        using var flow = EnterFlow(header);
                        var shouldPrune = await SubmitByCurrentLocationAsync(
                                actor,
                                state,
                                header,
                                ownedPayload,
                                relocationReplay: false,
                                replayAdmission: null,
                                runtime.ShutdownToken,
                                sourceSessionRid: null,
                                mailboxTurn: ZLinkSerialTurn.Current
                            )
                            .ConfigureAwait(false);
                        if (shouldPrune)
                            runtime.RunDetached("prune-session-actor", _ => PruneAsync(state));
                    },
                    failure =>
                    {
                        try
                        {
                            ownedPayload.Dispose();
                            releaseIngress();
                        }
                        finally
                        {
                            if (failure is not null)
                                ReportFailure(failure);
                        }
                    },
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        catch
        {
            ownedPayload.Dispose();
            throw;
        }

        void ReportFailure(Exception exception)
        {
            if (!_dispatchErrors.Enabled)
                return;

            using var flow = EnterFlow(header);
            new ZLinkDispatchFlowScope(
                ZLinkDispatchErrorSurface.SpotActor,
                _dispatchErrors.Flow.CaptureEnabled,
                ZLinkDispatchMessageKind.ActorSend,
                header.Name,
                correlationId: header.CorrelationId,
                actorId: actorId
            ).DispatchFailure(_dispatchErrors, ZLinkDispatchErrorAction.Drop, exception);
        }
    }

    public async ValueTask<ZLinkActorReply> SubmitForReplyAsync(
        string actorId,
        ZlinkStreamHeader header,
        Message payload,
        bool relocationReplay,
        CancellationToken cancellationToken = default,
        Action<ZLinkActorReply>? registerReply = null
    )
    {
        var state = await actorSessions
            .GetOrCreateAsync(ZLinkActorId.FromBoundary(actorId, nameof(actorId)))
            .ConfigureAwait(false);
        var actor =
            state.Actor
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"Actor '{actorId}' is not active."
            );

        return await SubmitForReplyCoreAsync(
                actor,
                state,
                header,
                payload,
                relocationReplay,
                cancellationToken,
                null,
                registerReply
            )
            .ConfigureAwait(false);
    }

    public async ValueTask Async(
        IZLinkActor actor,
        ZlinkStreamHeader header,
        Message payload,
        bool relocationReplay,
        CancellationToken cancellationToken = default
    )
    {
        var state = await actorSessions
            .GetOrCreateAsync(ZLinkActorId.FromBoundary(actor.Context.ActorId, nameof(actor)))
            .ConfigureAwait(false);

        await Async(actor, state, header, payload, relocationReplay, cancellationToken, null)
            .ConfigureAwait(false);
    }

    public async ValueTask Async(
        IZLinkActor actor,
        ZLinkActorRuntimeState state,
        ZlinkStreamHeader header,
        Message payload,
        bool relocationReplay,
        CancellationToken cancellationToken,
        RoutingId? sourceSessionRid
    )
    {
        using var flow = EnterFlow(header);
        var shouldPrune = false;
        var replayAdmission = relocationReplay ? ZLinkSpotRelocationReplayScope.Current : null;
        ensureActorContext(actor, state);

        try
        {
            shouldPrune = await state
                .ExecuteDispatchAsync(
                    ct =>
                        SubmitByCurrentLocationAsync(
                            actor,
                            state,
                            header,
                            payload,
                            relocationReplay,
                            replayAdmission,
                            ct,
                            sourceSessionRid
                        ),
                    countAsPendingRequest: false,
                    allowRelocationReplay: relocationReplay,
                    replayReservation: replayAdmission?.QueueReservation,
                    cancellationToken: cancellationToken
                )
                .ConfigureAwait(false);
        }
        finally
        {
            if (shouldPrune)
                await PruneAsync(state).ConfigureAwait(false);
        }
    }

    // The caller owns this Actor's FIFO turn; only the placement and the handler remain.
    internal async ValueTask SubmitInTurnAsync(
        IZLinkActor actor,
        ZLinkActorRuntimeState state,
        ZLinkSpotActorFrame frame,
        CancellationToken cancellationToken
    )
    {
        ensureActorContext(actor, state);
        state.EnterFrameTurn(frame);
        try
        {
            var shouldPrune = await SubmitByCurrentLocationAsync(
                    actor,
                    state,
                    frame.Header,
                    frame.Body,
                    relocationReplay: false,
                    replayAdmission: null,
                    cancellationToken,
                    frame.SourceSessionRid
                )
                .ConfigureAwait(false);
            // Pruning waits for this turn to end.
            if (shouldPrune)
                runtime.RunDetached("prune-session-actor", _ => PruneAsync(state));
        }
        finally
        {
            state.LeaveFrameTurn();
        }
    }

    internal async ValueTask<ZLinkActorReply> SubmitInTurnForReplyAsync(
        IZLinkActor actor,
        ZLinkActorRuntimeState state,
        ZLinkSpotActorFrame frame,
        CancellationToken cancellationToken
    )
    {
        state.EnterFrameTurn(frame);
        try
        {
            return await SubmitByCurrentLocationForReplyAsync(
                    actor,
                    state,
                    frame.Header,
                    frame.Body,
                    relocationReplay: false,
                    replayAdmission: null,
                    cancellationToken,
                    frame.SourceSessionRid,
                    registerReply: null
                )
                .ConfigureAwait(false);
        }
        finally
        {
            state.LeaveFrameTurn();
        }
    }

    private ValueTask PruneAsync(ZLinkActorRuntimeState state) =>
        actorSessions.TryRemove(state.RuntimeActorId, state)
            ? state.InvalidateRuntimeGenerationAfterDispatchesAsync()
            : ValueTask.CompletedTask;

    private ZLinkFlowContext.Scope EnterFlow(ZlinkStreamHeader header) =>
        ZLinkFlowContext.Enter(
            header.FlowId,
            header.FlowOrigin is { } streamOrigin
                ? ZLinkStreamHeaderCodec.ToFrameworkOrigin(streamOrigin)
                : null,
            _dispatchErrors.Flow.CaptureEnabled,
            ZLinkFlowOrigin.Inbound
        );

    public async ValueTask NotifyDisconnectedByIdAsync(
        string actorId,
        CancellationToken cancellationToken = default,
        ZLinkActorTurnClaim claim = ZLinkActorTurnClaim.None
    )
    {
        using var flow = ZLinkFlowContext.Enter(
            null,
            null,
            _dispatchErrors.Flow.CaptureEnabled,
            ZLinkFlowOrigin.Lifecycle
        );
        var state = await actorSessions
            .GetOrCreateAsync(ZLinkActorId.FromBoundary(actorId, nameof(actorId)))
            .ConfigureAwait(false);
        var actor =
            state.Actor
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"Actor '{actorId}' is not active."
            );

        if (claim != ZLinkActorTurnClaim.None)
        {
            await NotifyDisconnectedByCurrentLocationAsync(
                    actor,
                    state,
                    cancellationToken,
                    callerOwnsDispatchTurn: claim == ZLinkActorTurnClaim.ActorAndSpot
                )
                .ConfigureAwait(false);
            return;
        }
        await state
            .ExecuteSessionDisconnectAsync(
                ct => NotifyDisconnectedByCurrentLocationAsync(actor, state, ct),
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    private async ValueTask<ZLinkActorReply> SubmitForReplyCoreAsync(
        IZLinkActor actor,
        ZLinkActorRuntimeState state,
        ZlinkStreamHeader header,
        Message payload,
        bool relocationReplay,
        CancellationToken cancellationToken,
        RoutingId? sourceSessionRid,
        Action<ZLinkActorReply>? registerReply = null
    )
    {
        using var flow = ZLinkFlowContext.Enter(
            header.FlowId,
            header.FlowOrigin is { } streamOrigin
                ? ZLinkStreamHeaderCodec.ToFrameworkOrigin(streamOrigin)
                : null,
            _dispatchErrors.Flow.CaptureEnabled,
            ZLinkFlowOrigin.Inbound
        );
        var replayAdmission = relocationReplay ? ZLinkSpotRelocationReplayScope.Current : null;
        return await state
            .ExecuteDispatchAsync(
                ct =>
                    SubmitByCurrentLocationForReplyAsync(
                        actor,
                        state,
                        header,
                        payload,
                        relocationReplay,
                        replayAdmission,
                        ct,
                        sourceSessionRid,
                        registerReply
                    ),
                countAsPendingRequest: true,
                allowRelocationReplay: relocationReplay,
                replayReservation: replayAdmission?.QueueReservation,
                cancellationToken: cancellationToken
            )
            .ConfigureAwait(false);
    }

    public ValueTask<ZLinkActorReply> SubmitForReplyAsync(
        IZLinkActor actor,
        ZLinkActorRuntimeState state,
        ZlinkStreamHeader header,
        Message payload,
        bool relocationReplay,
        CancellationToken cancellationToken,
        RoutingId? sourceSessionRid
    ) =>
        SubmitForReplyCoreAsync(
            actor,
            state,
            header,
            payload,
            relocationReplay,
            cancellationToken,
            sourceSessionRid
        );

    private async ValueTask<bool> SubmitByCurrentLocationAsync(
        IZLinkActor actor,
        ZLinkActorRuntimeState state,
        ZlinkStreamHeader header,
        Message payload,
        bool relocationReplay,
        ZLinkSpotRelocationReplayAdmission? replayAdmission,
        CancellationToken cancellationToken,
        RoutingId? sourceSessionRid,
        ZLinkSerialTurn? mailboxTurn = null
    )
    {
        var placement = await state
            .ExecuteLockedAsync(() => state.SelectPlacementLocked(true), cancellationToken)
            .ConfigureAwait(false);

        if (placement.Activation is null)
        {
            state.StartFrame();
            var handled = await runtime
                .TrySubmitEntrySpotActorAsync(
                    actor,
                    state,
                    header,
                    payload,
                    cancellationToken,
                    sourceSessionRid
                )
                .ConfigureAwait(false);
            if (!handled)
                ZLinkSpotActorPacketDispatcher.ReportMissingSendHandler(
                    _dispatchErrors,
                    actor,
                    header,
                    sourceSessionRid
                );
            return placement.Prune;
        }

        if (
            relocationReplay
            && replayAdmission is null
            && placement.Activation.ExecutionMode != ZLinkUserSpotExecutionMode.PerActor
        )
            throw new InvalidOperationException(
                "SPOT Actor relocation replay has no target admission."
            );
        ValueTask SubmitAsync(CancellationToken ct) =>
            placement.Activation.SubmitActorAsync(
                actor,
                state,
                header,
                payload,
                replayAdmission,
                ct,
                sourceSessionRid
            );

        // In SpotWide mode the Actor FIFO and the placement share a gate.
        // Yield that gate while the placement runs its handler turn.
        state.SetDispatchSpot(placement.Activation);
        try
        {
            if (
                mailboxTurn?.ExecutionGate is { } gate
                && ReferenceEquals(gate, placement.Activation._serial.ActorIngressOwner)
            )
                await mailboxTurn
                    .YieldFrameworkCallAsync(SubmitAsync, cancellationToken)
                    .ConfigureAwait(false);
            else
                await SubmitAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            state.SetDispatchSpot(null);
        }
        return placement.Prune;
    }

    private async ValueTask<ZLinkActorReply> SubmitByCurrentLocationForReplyAsync(
        IZLinkActor actor,
        ZLinkActorRuntimeState state,
        ZlinkStreamHeader header,
        Message payload,
        bool relocationReplay,
        ZLinkSpotRelocationReplayAdmission? replayAdmission,
        CancellationToken cancellationToken,
        RoutingId? sourceSessionRid,
        Action<ZLinkActorReply>? registerReply
    )
    {
        var placement = await state
            .ExecuteLockedAsync(() => state.SelectPlacementLocked(false), cancellationToken)
            .ConfigureAwait(false);
        ZLinkFrameworkDebugLog.SpotDiscovery(
            $"actor_dispatch_placement actor={actor.Context.ActorId} correlation_id={header.CorrelationId} activation={placement.Activation?.SpotId ?? ZLinkFrameworkDebugLog.EntryPlaceholder} node={placement.Activation?.NodeRid.ToString() ?? ZLinkFrameworkDebugLog.EntryPlaceholder}"
        );

        ZLinkActorReply reply;
        if (placement.Activation is not null)
        {
            if (
                relocationReplay
                && replayAdmission is null
                && placement.Activation.ExecutionMode != ZLinkUserSpotExecutionMode.PerActor
            )
                throw new InvalidOperationException(
                    "SPOT Actor relocation replay has no target admission."
                );
            ZLinkActorReply? spotReply;
            state.SetDispatchSpot(placement.Activation);
            try
            {
                spotReply = await placement
                    .Activation.SubmitActorForReplyAsync(
                        actor,
                        state,
                        header,
                        payload,
                        replayAdmission,
                        cancellationToken,
                        sourceSessionRid
                    )
                    .ConfigureAwait(false);
            }
            finally
            {
                state.SetDispatchSpot(null);
            }
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"actor_dispatch_placement_completed actor={actor.Context.ActorId} correlation_id={header.CorrelationId} reply={spotReply is not null}"
            );
            reply =
                spotReply
                ?? throw new InvalidOperationException(
                    $"Actor request handler for '{header.Name}' returned no reply."
                );
        }
        else
        {
            state.StartFrame();
            var entryResult = await runtime
                .TrySubmitEntrySpotActorForReplyAsync(
                    actor,
                    state,
                    header,
                    payload,
                    callerOwnsDispatchTurn: true,
                    relocationReplay: false,
                    cancellationToken,
                    sourceSessionRid
                )
                .ConfigureAwait(false);
            if (!entryResult.Handled)
                reply = ZLinkSpotActorPacketDispatcher.MissingHandlerReply(
                    _dispatchErrors,
                    actor,
                    header,
                    sourceSessionRid
                );
            else if (entryResult.Reply is { } entryReply)
                reply = entryReply;
            else
            {
                var replyPathError = new InvalidOperationException(
                    $"Entry Spot actor request handler for '{header.Name}' returned no reply."
                );
                ReportReplyPathMissing(actor, header, replyPathError, sourceSessionRid);
                reply = ZLinkActorReply.FromError(replyPathError);
            }
        }

        // Register egress before releasing the Actor turn; observe admission outside it.
        registerReply?.Invoke(reply);
        return reply;
    }

    private async ValueTask NotifyDisconnectedByCurrentLocationAsync(
        IZLinkActor actor,
        ZLinkActorRuntimeState state,
        CancellationToken cancellationToken,
        bool callerOwnsDispatchTurn = false
    )
    {
        var placement = await state
            .ExecuteLockedAsync(() => state.SelectPlacementLocked(false), cancellationToken)
            .ConfigureAwait(false);

        if (placement.Activation is not null)
        {
            await placement
                .Activation.NotifyActorDisconnectedAsync(
                    actor,
                    cancellationToken,
                    callerOwnsDispatchTurn
                )
                .ConfigureAwait(false);
            return;
        }

        await runtime
            .TryNotifyEntrySpotActorDisconnectedAsync(actor, null, cancellationToken)
            .ConfigureAwait(false);
    }

    private void ReportReplyPathMissing(
        IZLinkActor actor,
        ZlinkStreamHeader header,
        Exception exception,
        RoutingId? sourceSessionRid
    )
    {
        var scope = new ZLinkDispatchFlowScope(
            ZLinkDispatchErrorSurface.SpotActor,
            _dispatchErrors.Flow.CaptureEnabled,
            ZLinkDispatchMessageKind.ActorRequest,
            header.Name,
            correlationId: header.CorrelationId,
            actorId: actor.Context.ActorId,
            streamSessionId: _dispatchErrors.Enabled
            && sourceSessionRid is { IsEmpty: false } sessionRid
                ? sessionRid.ToHex()
                : null
        );

        scope.ReplyPathMissing(_dispatchErrors, exception);
    }
}
