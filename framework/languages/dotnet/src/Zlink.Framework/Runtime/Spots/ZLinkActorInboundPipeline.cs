using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.Runtime.Spots;

internal interface IZLinkActorInboundEndpoint
{
    IZLinkActor? ResolveActor(ZLinkActorRuntimeState state);

    ValueTask DispatchAsync(
        IZLinkActor actor,
        ZLinkActorRuntimeState state,
        ZlinkStreamHeader header,
        Message body,
        RoutingId sourceSessionRid,
        bool relocationReplay,
        CancellationToken cancellationToken,
        bool callerOwnsDispatchTurn = false
    );

    ValueTask<ZLinkActorReply?> DispatchForReplyAsync(
        IZLinkActor actor,
        ZLinkActorRuntimeState state,
        ZlinkStreamHeader header,
        Message body,
        RoutingId sourceSessionRid,
        bool relocationReplay,
        CancellationToken cancellationToken,
        bool callerOwnsDispatchTurn = false,
        Action<ZLinkActorReply>? registerReply = null,
        TimeSpan? requestDeadline = null
    );
}

internal sealed class ZLinkActorInboundPipeline(
    ZLinkFrameworkRuntime runtime,
    IZLinkActorInboundEndpoint endpoint,
    string receiverMeshName
)
{
    public async ValueTask DispatchAsync(
        ZLinkSpotActorFrameBatch frames,
        CancellationToken cancellationToken
    )
    {
        using var applicationAdmission = frames.ApplicationJobAdmission is { } admission
            ? ZLinkApplicationJobQueueInvocation.Enter(admission)
            : null;
        Exception? dispatchFailure = null;
        try
        {
            for (var i = 0; i < frames.Count; i++)
            {
                using var frame = frames[i];
                try
                {
                    await DispatchFrameAsync(frame, cancellationToken, allowCapture: true)
                        .ConfigureAwait(false);
                }
                catch (Exception exception)
                {
                    dispatchFailure = dispatchFailure is null
                        ? exception
                        : new AggregateException(dispatchFailure, exception);
                }
            }

            if (dispatchFailure is not null)
                throw dispatchFailure;
        }
        finally
        {
            frames.Dispose();
        }
    }

    internal void AdmitInbound(
        ZLinkSpotActorFrameBatch frames,
        Func<ZLinkSpotActorFrameBatch, ZLinkInboundOperationAdmission, bool> enqueue
    )
    {
        if (frames.Count == 0)
        {
            frames.Dispose();
            return;
        }

        // Preserve the decode-time monotonic deadline for all Actor requests, except
        // session_disconnected control frames which must not be dropped on held expiry.
        for (var index = 0; index < frames.Count; index++)
        {
            var frame = frames[index];
            if (
                frame.Header.Kind != ZlinkStreamMessageKind.Request
                || ZLinkActorBoundSessionRelay.IsSessionDisconnectedPacket(frame.Header)
            )
                continue;

            var clock = runtime.Registration.TimeProvider;
            if (frame.RouteContext.HasResolvedRequestDeadline)
            {
                frame.RequestDeadline = frame.RouteContext.RequestDeadline?.ToExecutionDeadline(
                    clock
                );
            }
            else if (frame.RouteContext.DeadlineUnixMs is > 0 and <= long.MaxValue)
            {
                // Mesh operation deadlines use system UTC. Only the remaining budget
                // crosses into the execution clock, which can advance independently
                // or run on a different UTC epoch.
                frame.RequestDeadline = ZLinkServiceWireCodec
                    .CaptureWireRequestDeadline(
                        frame.RouteContext.DeadlineUnixMs,
                        TimeProvider.System
                    )
                    ?.ToExecutionDeadline(clock);
            }
        }

        var admission = runtime.TryEnterInboundOperation(countAsRequest: false);
        if (admission.Accepted)
        {
            if (enqueue(frames, admission))
                return;
            admission.Lease.Dispose();
            ScheduleReject(frames, CreateShuttingDownError());
            return;
        }

        // Host relocation §15 and Session-Actor binding §7: while Draining
        // (sealed for shutdown while the runtime is still running),
        // session_disconnected control frames proceed in the Actor turn and
        // non-control frames end immediately with ShuttingDown.
        if (runtime.DrainAdmission.IsTerminallySealed)
        {
            if (runtime.IsStarted)
            {
                var (controlFrames, rejectedFrames) = frames.Partition(static frame =>
                    ZLinkActorBoundSessionRelay.IsSessionDisconnectedPacket(frame.Header)
                );
                if (controlFrames is not null)
                {
                    var controlAdmission = new ZLinkInboundOperationAdmission(
                        true,
                        ZLinkFrameworkRuntime.ZLinkRuntimeOperationLease.None
                    );
                    if (!enqueue(controlFrames, controlAdmission))
                        ScheduleReject(controlFrames, CreateShuttingDownError());
                }
                if (rejectedFrames is not null)
                    ScheduleReject(rejectedFrames, CreateShuttingDownError());
                return;
            }

            ScheduleReject(frames, CreateShuttingDownError());
            return;
        }

        ScheduleReject(frames, CreateShuttingDownError());
    }

    private void ScheduleReject(ZLinkSpotActorFrameBatch frames, ZLinkFrameworkException error)
    {
        if (
            !runtime.TryRunDetached(
                "actor-inbound-reject",
                cancellationToken => RejectAsync(frames, error, cancellationToken)
            )
        )
            frames.Dispose();
    }

    private static ZLinkFrameworkException CreateShuttingDownError() =>
        new(ZLinkFrameworkErrorKind.ShuttingDown, "Actor dispatch is shutting down.")
        {
            Origin = ZLinkErrorOrigin.Framework,
        };

    internal async ValueTask RejectAsync(
        ZLinkSpotActorFrameBatch frames,
        ZLinkFrameworkException error,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(error);
        try
        {
            for (var index = 0; index < frames.Count; index++)
            {
                var frame = frames[index];
                await ZLinkActorBoundSessionRelay
                    .ReplyStaleActorAsync(
                        runtime,
                        frame.Actor,
                        frame.SourceNodeRid,
                        frame.SourceSessionRid,
                        frame.RequestId,
                        frame.Flags,
                        frame.RouteContext.ReplyCapability,
                        frame.Header,
                        error,
                        cancellationToken,
                        frame.DirectReply
                    )
                    .ConfigureAwait(false);
            }
        }
        finally
        {
            frames.Dispose();
        }
    }

    public async ValueTask DispatchAsync(
        ZLinkSpotActorFrameBatch frames,
        ZLinkSpotSerialExecutor executor,
        CancellationToken cancellationToken
    )
    {
        using var applicationAdmission = frames.ApplicationJobAdmission is { } admission
            ? ZLinkApplicationJobQueueInvocation.Enter(admission)
            : null;
        ArgumentNullException.ThrowIfNull(executor);
        var dispatches = new Task[frames.Count];
        var settled = 0;
        try
        {
            for (var i = 0; i < frames.Count; i++)
            {
                var frame = frames[i];
                var scheduled = new ScheduledFrame(this, frame);
                var transferred = i == 0 && frames.ApplicationJobAdmission is not null;
                try
                {
                    var queued = scheduled.TrySubmit(executor, transferred, cancellationToken);
                    if (queued is { } admitted)
                    {
                        dispatches[i] = admitted.AsTask();
                        continue;
                    }

                    // A suffix can lose admission while the prefix still owns turns. Publish
                    // their handoffs in order even if a prefix handler failed.
                    for (; settled < i; settled++)
                        await dispatches[settled]
                            .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                    dispatches[i] = DispatchFrameAsync(
                            frame,
                            cancellationToken,
                            allowCapture: true,
                            unclaimed: executor
                        )
                        .AsTask();
                    await dispatches[i].ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                    settled = i + 1;
                }
                catch (Exception failure)
                {
                    dispatches[i] = Task.FromException(failure);
                }
            }

            await Task.WhenAll(dispatches).ConfigureAwait(false);
        }
        finally
        {
            frames.Dispose();
        }
    }

    public async ValueTask DispatchReplayAsync(
        ZLinkSpotActorFrameBatch frames,
        Action<long> acknowledgeFrame,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(acknowledgeFrame);
        try
        {
            for (var i = 0; i < frames.Count; i++)
            {
                using var frame = frames[i];
                var arrivalIndex =
                    frame.HandoffArrivalIndex
                    ?? throw new InvalidOperationException(
                        "Actor replay frame is missing its handoff arrival identity."
                    );
                // The queue position is already reserved. Authority I/O can finish
                // here before the reservation is filled and the handler can run.
                if (
                    frame.TargetAdmission is { } admission
                    && !await admission.ConfigureAwait(false)
                )
                {
                    acknowledgeFrame(arrivalIndex);
                    continue;
                }
                ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"actor_replay_frame_begin actor={frame.Actor.ActorId} request_id={frame.RequestId} arrival={arrivalIndex}"
                );
                await DispatchFrameAsync(
                        frame,
                        cancellationToken,
                        allowCapture: false,
                        acknowledgeHandledFrame: () => acknowledgeFrame(arrivalIndex)
                    )
                    .ConfigureAwait(false);
            }
        }
        finally
        {
            frames.Dispose();
        }
    }

    // Called only by the FIFO record operation, which already owns its turn.
    internal async Task DispatchOwnedFrameAsync(
        ZLinkSpotActorFrameBatch frames,
        Func<ZLinkSpotActorFrame, ZLinkActorReply?, CancellationToken, ValueTask>? completeFrame,
        CancellationToken cancellationToken
    )
    {
        using (frames)
        {
            if (frames.Count != 1)
                throw new ArgumentException(
                    "An owned Actor record contains one frame.",
                    nameof(frames)
                );
            using var frame = frames[0];
            await DispatchFrameAsync(
                    frame,
                    cancellationToken,
                    allowCapture: false,
                    acknowledgeHandledFrame: completeFrame is null ? static () => { } : null,
                    completeCanonicalReplay: completeFrame,
                    callerOwnsDispatchTurn: true
                )
                .ConfigureAwait(false);
        }
    }

    private async ValueTask DispatchFrameAsync(
        ZLinkSpotActorFrame frame,
        CancellationToken cancellationToken,
        bool allowCapture,
        Action? acknowledgeHandledFrame = null,
        Func<
            ZLinkSpotActorFrame,
            ZLinkActorReply?,
            CancellationToken,
            ValueTask
        >? completeCanonicalReplay = null,
        bool? relocationReplay = null,
        bool callerOwnsDispatchTurn = false,
        ZLinkSpotSerialExecutor? unclaimed = null
    )
    {
        using var flow = ZLinkFlowContext.Enter(
            frame.Header.FlowId,
            frame.Header.FlowOrigin is { } streamOrigin
                ? ZLinkStreamHeaderCodec.ToFrameworkOrigin(streamOrigin)
                : null,
            runtime.Flow.CaptureEnabled,
            ZLinkFlowOrigin.Inbound
        );
        // Location runtime §9.3: the dispatch pump recorded the source owner values when this
        // owner accepted the frame. A frame without them ends Unavailable (binding §4).
        if (
            allowCapture
            && !frame.RouteContext.IsDisconnectNotification
            && ZLinkRequestSourceFenceResolver.LacksRecordedSource(runtime, frame.RequestSource)
        )
        {
            await ZLinkActorBoundSessionRelay
                .ReplyStaleActorAsync(
                    runtime,
                    frame.Actor,
                    frame.SourceNodeRid,
                    frame.SourceSessionRid,
                    frame.RequestId,
                    frame.Flags,
                    frame.RouteContext.ReplyCapability,
                    frame.Header,
                    ZLinkRequestSourceFenceResolver.Unavailable(frame.SourceNodeRid),
                    cancellationToken,
                    frame.DirectReply
                )
                .ConfigureAwait(false);
            return;
        }
        var state = frame.AcceptedState ?? runtime.GetOrCreateActorState(frame.Actor.ActorId);
        ZLinkActorHandoffIngressStateSnapshot ingress;
        ZLinkActorHandoffCaptureResult capture;
        try
        {
            ingress = state.Handoff.ProjectDispatchIngress(
                state.NativeActorRef,
                frame,
                allowCapture,
                (runtime, receiverMeshName),
                static (ctx, fr) =>
                    EnsureRelocationReplyRoute(ctx.runtime, ctx.receiverMeshName, fr)
            );
            capture = ingress.Capture;
        }
        catch (ZLinkActorHandoffRejectedException)
        {
            // A frame lacking its exact fence cannot be made durable while
            // capture is sealed. The request was never accepted, so it stays
            // on the pre-Captured deadline contract: the caller receives the
            // observable moving retry terminal — like the Full boundary —
            // and its own deadline owns the DeadlineExceeded decision.
            await CompleteMovingBoundaryAsync(frame, acknowledgeHandledFrame, cancellationToken)
                .ConfigureAwait(false);
            return;
        }
        if (capture == ZLinkActorHandoffCaptureResult.Captured)
            return;
        if (capture == ZLinkActorHandoffCaptureResult.Full)
        {
            await CompleteMovingBoundaryAsync(frame, acknowledgeHandledFrame, cancellationToken)
                .ConfigureAwait(false);
            return;
        }
        if (
            allowCapture
            && ingress.BlocksLocalDispatch
            && !frame.RouteContext.IsDirectRoute
            && ingress.Route.Route != ZLinkActorFrameRoute.MessageFollow
        )
        {
            await CompleteMovingBoundaryAsync(frame, acknowledgeHandledFrame, cancellationToken)
                .ConfigureAwait(false);
            return;
        }
        if (state.DispatchBlockFailure(frame.Actor.Generation) is { } dispatchFailure)
        {
            await ZLinkActorBoundSessionRelay
                .ReplyStaleActorAsync(
                    runtime,
                    frame.Actor,
                    frame.SourceNodeRid,
                    frame.SourceSessionRid,
                    frame.RequestId,
                    frame.Flags,
                    frame.RouteContext.ReplyCapability,
                    frame.Header,
                    dispatchFailure,
                    cancellationToken,
                    frame.DirectReply
                )
                .ConfigureAwait(false);
            acknowledgeHandledFrame?.Invoke();
            return;
        }
        if (
            await RouteAwayFromCurrentActorAsync(state, ingress.Route, frame, cancellationToken)
                .ConfigureAwait(false)
        )
        {
            acknowledgeHandledFrame?.Invoke();
            return;
        }

        if (unclaimed is not null)
        {
            // Capture was cancelled while this frame waited. Only the original owner queue
            // can start the handler, and only after admission has reopened.
            var retry = new ScheduledFrame(this, frame).TrySubmit(
                unclaimed,
                false,
                cancellationToken
            );
            if (retry is { } admitted)
                await admitted.ConfigureAwait(false);
            else
                await CompleteMovingBoundaryAsync(frame, null, cancellationToken)
                    .ConfigureAwait(false);
            return;
        }

        var actor = endpoint.ResolveActor(state);
        Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
            $"inbound_resolve actor={frame.Actor.ActorId} resolved={actor is not null} request_id={frame.RequestId}"
        );
        if (actor is null)
        {
            //  Spec 15 §4.2: this ActorId may be the target of an in-flight
            //  cross-node Actor Join — Accepted but not yet Restored/
            //  PREPAREd locally, so no local Actor exists yet even though
            //  the object is not really "not found". Park the arrival
            //  instead of treating it as NotFound; PREPARE migrates it
            //  atomically once the real import installs. Returns false
            //  (falls through unchanged) both when no such admission
            //  exists and once PREPARE already migrated it, since the
            //  real Actor then resolves normally above.
            if (runtime.TryParkActorJoinPrewarmIngress(frame))
                return;

            if (frame.Header.Kind == ZlinkStreamMessageKind.Send)
            {
                if (runtime.Flow.DispatchErrorsEnabled)
                    runtime.Flow.TraceDispatchError(
                        new ZLinkDispatchFailure(
                            ZLinkDispatchErrorSurface.SpotActor,
                            ZLinkDispatchMessageKind.ActorSend,
                            ZLinkDispatchErrorReason.StaleTarget,
                            ZLinkDispatchErrorAction.Drop,
                            frame.Header.Name,
                            ActorId: frame.Actor.ActorId,
                            CorrelationId: frame.Header.CorrelationId,
                            SourceRid: frame.SourceNodeRid.ToHex(),
                            MeshName: receiverMeshName,
                            TargetRid: frame.Actor.NodeRid.ToHex()
                        )
                    );
                Diagnostics.ZLinkRuntimeMetrics.RecordMessageDropped(
                    receiverMeshName,
                    "actor",
                    "send",
                    Diagnostics.ZLinkTraceFormat.DispatchReasonKey(
                        ZLinkDispatchErrorReason.StaleTarget
                    )
                );
            }

            //  A bound request whose incarnation is gone used to get no reply at
            //  all: the helper below answers no-bind requests only, and the frame
            //  was then acknowledged and dropped, leaving the caller to time out.
            //  Spec 07-stream-session names this case ActorGenerationStale.
            if (
                !await ZLinkActorBoundSessionRelay
                    .TryReplyMissingNoBindActorAsync(
                        runtime,
                        frame.Actor,
                        frame.SourceNodeRid,
                        frame.SourceSessionRid,
                        frame.RequestId,
                        frame.Flags,
                        frame.RouteContext.ReplyCapability,
                        frame.Header,
                        frame.DirectReply,
                        cancellationToken
                    )
                    .ConfigureAwait(false)
            )
                await ZLinkActorBoundSessionRelay
                    .ReplyStaleActorAsync(
                        runtime,
                        frame.Actor,
                        frame.SourceNodeRid,
                        frame.SourceSessionRid,
                        frame.RequestId,
                        frame.Flags,
                        frame.RouteContext.ReplyCapability,
                        frame.Header,
                        new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.InvalidOperation,
                            $"Actor '{frame.Actor.ActorId}' session binding names an incarnation that no longer exists."
                        ),
                        cancellationToken,
                        frame.DirectReply
                    )
                    .ConfigureAwait(false);
            acknowledgeHandledFrame?.Invoke();
            return;
        }

        //  Spec 25는 `zlink.mesh_node.requests.inflight`를 surface별로 요구하고,
        //  가이드 07-actor-spot은 actor가 처리 중인 request 수를 `surface=actor`로
        //  관측한다고 정한다. Channel·spot surface만 계측돼 있어 actor request는
        //  어느 값에도 잡히지 않았다.
        var requestMetric =
            frame.RequestId != 0
                ? Diagnostics.ZLinkRuntimeMetrics.StartRequest(actor.Context.MeshName, "actor")
                : null;
        var requestOutcome = Diagnostics.ZLinkRuntimeMetrics.RequestCompleted;
        try
        {
            await DispatchCurrentActorAsync(
                    actor,
                    state,
                    frame,
                    acknowledgeHandledFrame,
                    completeCanonicalReplay,
                    relocationReplay,
                    cancellationToken,
                    callerOwnsDispatchTurn
                )
                .ConfigureAwait(false);
        }
        catch (ZLinkFrameworkException exception)
            when (ZLinkActorRuntimeState.IsJoinCompletionRefusal(exception))
        {
            requestOutcome = Diagnostics.ZLinkRuntimeMetrics.RequestFailureOutcome(
                exception,
                cancellationToken,
                runtime.ShutdownToken
            );
            await RejectSealedActorFrameAsync(
                    frame,
                    exception,
                    acknowledgeHandledFrame,
                    completeCanonicalReplay,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        catch (ZLinkFrameworkException exception)
            when (allowCapture
                && exception.InnerException is ZLinkActorRuntimeState.RelocationAdmissionRefusal
            )
        {
            // The inner Actor mailbox can also lose the owner after the first projection.
            try
            {
                var retry = state.Handoff.ProjectArrivalIngress(
                    state.NativeActorRef,
                    frame,
                    (runtime, receiverMeshName),
                    static (ctx, fr) =>
                        EnsureRelocationReplyRoute(ctx.runtime, ctx.receiverMeshName, fr)
                );
                if (
                    retry.Capture == ZLinkActorHandoffCaptureResult.Captured
                    || await RouteAwayFromCurrentActorAsync(
                            state,
                            retry.Route,
                            frame,
                            cancellationToken
                        )
                        .ConfigureAwait(false)
                )
                    return;
            }
            catch (ZLinkActorHandoffRejectedException)
            {
                // An incomplete fence cannot be retained.
            }

            await CompleteMovingBoundaryAsync(frame, acknowledgeHandledFrame, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (Exception error)
        {
            requestOutcome = Diagnostics.ZLinkRuntimeMetrics.RequestFailureOutcome(
                error,
                cancellationToken,
                runtime.ShutdownToken
            );
            throw;
        }
        finally
        {
            requestMetric?.Complete(requestOutcome);
        }
    }

    private async ValueTask RejectSealedActorFrameAsync(
        ZLinkSpotActorFrame frame,
        ZLinkFrameworkException error,
        Action? acknowledgeHandledFrame,
        Func<ZLinkSpotActorFrame, ZLinkActorReply?, CancellationToken, ValueTask>? completeReplay,
        CancellationToken cancellationToken
    )
    {
        var isRequest = frame.Header.Kind == ZlinkStreamMessageKind.Request;
        const ZLinkDispatchErrorReason reason = ZLinkDispatchErrorReason.StaleTarget;
        if (runtime.Flow.DispatchErrorsEnabled)
            runtime.Flow.TraceDispatchError(
                new ZLinkDispatchFailure(
                    ZLinkDispatchErrorSurface.SpotActor,
                    isRequest
                        ? ZLinkDispatchMessageKind.ActorRequest
                        : ZLinkDispatchMessageKind.ActorSend,
                    reason,
                    isRequest ? ZLinkDispatchErrorAction.ReplyError : ZLinkDispatchErrorAction.Drop,
                    frame.Header.Name,
                    Exception: error,
                    ActorId: frame.Actor.ActorId,
                    CorrelationId: frame.Header.CorrelationId,
                    SourceRid: frame.SourceNodeRid.ToHex(),
                    MeshName: receiverMeshName,
                    TargetRid: frame.Actor.NodeRid.ToHex()
                )
            );
        if (!isRequest)
            Diagnostics.ZLinkRuntimeMetrics.RecordMessageDropped(
                receiverMeshName,
                "actor",
                "send",
                Diagnostics.ZLinkTraceFormat.DispatchReasonKey(reason)
            );

        if (completeReplay is not null)
        {
            await completeReplay(
                    frame,
                    isRequest ? ZLinkActorReply.FromError(error) : null,
                    cancellationToken
                )
                .ConfigureAwait(false);
            return;
        }

        await ZLinkActorBoundSessionRelay
            .ReplyStaleActorAsync(
                runtime,
                frame.Actor,
                frame.SourceNodeRid,
                frame.SourceSessionRid,
                frame.RequestId,
                frame.Flags,
                frame.RouteContext.ReplyCapability,
                frame.Header,
                error,
                cancellationToken,
                frame.DirectReply
            )
            .ConfigureAwait(false);
        acknowledgeHandledFrame?.Invoke();
    }

    internal static void EnsureRelocationReplyRoute(ZLinkSpotActorFrame frame)
    {
        if (
            frame.RelocationReplyRouteId != 0
            || !frame.RouteContext.IsDirectRoute
            || frame.Header.Kind != ZlinkStreamMessageKind.Request
        )
            return;
        var routeId = frame.RouteContext.ReplyRequestId;
        if (
            routeId == 0
            || frame.RouteContext.OperationId.Low == 0
            || frame.RouteContext.OperationId.High == 0
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Rejected,
                "A direct Actor request has no source-owned relocation reply route."
            );
        frame.BindRelocationReplyRoute(routeId);
    }

    internal static void EnsureRelocationReplyRoute(
        ZLinkFrameworkRuntime runtime,
        string receiverMeshName,
        ZLinkSpotActorFrame frame
    )
    {
        if (frame.RouteContext.IsDisconnectNotification && frame.RequestSource is null)
            frame.BindDisconnectRelay(
                runtime.LocalRelaySource(receiverMeshName, frame.Actor.NodeRid)
            );
        EnsureRelocationReplyRoute(frame);
        if (
            frame.Header.Kind != ZlinkStreamMessageKind.Request
            || frame.RouteContext.ReplyCapability is not null
        )
            return;
        var directReply = frame.DirectReply;
        if (directReply is null)
        {
            if (frame.RouteContext.IsDirectRoute)
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Rejected,
                    "A direct Actor request has no reply route to preserve for relocation."
                );
            return;
        }
        var preserved = runtime.ActorMessageFollower.PreserveDirectReply(
            frame.Actor.NodeRid,
            frame.Actor.ActorId,
            frame.RequestId,
            frame.RouteContext.DeadlineUnixMs,
            directReply
        );
        frame.BindRelocationReplyCapability(preserved.Capability, preserved.Reply);
    }

    private async ValueTask CompleteMovingBoundaryAsync(
        ZLinkSpotActorFrame frame,
        Action? acknowledgeHandledFrame,
        CancellationToken cancellationToken
    )
    {
        if (frame.Header.Kind == ZlinkStreamMessageKind.Request)
            await ReplyMovingAsync(frame, cancellationToken).ConfigureAwait(false);
        acknowledgeHandledFrame?.Invoke();
    }

    private ValueTask ReplyMovingAsync(
        ZLinkSpotActorFrame frame,
        CancellationToken cancellationToken
    ) =>
        ZLinkActorBoundSessionRelay.ReplyStaleActorAsync(
            runtime,
            frame.Actor,
            frame.SourceNodeRid,
            frame.SourceSessionRid,
            frame.RequestId,
            frame.Flags,
            frame.RouteContext.ReplyCapability,
            frame.Header,
            new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Actor '{frame.Actor.ActorId}' is moving."
            ),
            cancellationToken,
            frame.DirectReply
        );

    private async ValueTask<bool> RouteAwayFromCurrentActorAsync(
        ZLinkActorRuntimeState state,
        ZLinkActorMessageFollowRouteResolution route,
        ZLinkSpotActorFrame frame,
        CancellationToken cancellationToken
    )
    {
        try
        {
            if (
                !ZLinkActorMessageFollowDispatcher.TryFollow(
                    runtime,
                    state,
                    route,
                    frame.Actor,
                    frame.SourceNodeRid,
                    frame.SourceSessionRid,
                    frame.RequestId,
                    frame.Flags,
                    frame.RouteContext,
                    frame.Header,
                    frame.Body,
                    frame.SourceNodeGeneration,
                    frame.RequestSource,
                    frame.DirectReply
                )
            )
                return false;
        }
        catch (ZLinkFrameworkException exception)
            when (exception.Kind == ZLinkFrameworkErrorKind.Unavailable)
        {
            await ZLinkActorBoundSessionRelay
                .ReplyStaleActorAsync(
                    runtime,
                    frame.Actor,
                    frame.SourceNodeRid,
                    frame.SourceSessionRid,
                    frame.RequestId,
                    frame.Flags,
                    frame.RouteContext.ReplyCapability,
                    frame.Header,
                    exception,
                    cancellationToken,
                    frame.DirectReply
                )
                .ConfigureAwait(false);
            return true;
        }

        return true;
    }

    private async ValueTask<ZLinkActorReply?> DispatchDisconnectedAsync(
        IZLinkActor actor,
        ZLinkActorRuntimeState state,
        ZLinkSpotActorFrame frame,
        CancellationToken cancellationToken,
        bool callerOwnsDispatchTurn
    )
    {
        Exception? failure = null;
        if (
            ZLinkActorBoundSessionRelay.TryValidateDisconnectedBinding(
                state,
                frame.Body,
                out var bindingToken,
                out var malformed
            )
        )
        {
            try
            {
                await runtime
                    .NotifyActorDisconnectedByIdAsync(
                        actor.Context.ActorId,
                        cancellationToken,
                        callerOwnsDispatchTurn
                    )
                    .ConfigureAwait(false);
            }
            catch (Exception exception) when (frame.Header.Kind == ZlinkStreamMessageKind.Request)
            {
                // While this host stops, its Spots refuse or cancel the notification. That is the
                // stop, not a handler failure.
                if (
                    runtime.DrainAdmission.IsSealedForShutdown
                    && exception
                        is OperationCanceledException
                            or ZLinkFrameworkException
                            {
                                Kind: ZLinkFrameworkErrorKind.Rejected
                                    or ZLinkFrameworkErrorKind.ShuttingDown,
                            }
                )
                    failure = CreateShuttingDownError();
                else
                {
                    runtime.ErrorSink.ReportHandlerException(exception);
                    failure = exception;
                }
            }
            finally
            {
                // Session-Actor binding §7: the Actor owner ends only its own binding here.
                // The Session owner removes its entry in its own cleanup after this reply,
                // also when both owners share one node.
                if (bindingToken.Length != 0)
                    runtime.UnbindActorSession(actor.Context.ActorId, bindingToken);
            }
        }
        else if (malformed && runtime.Flow.DispatchErrorsEnabled)
            runtime.Flow.TraceDispatchError(
                new ZLinkDispatchFailure(
                    ZLinkDispatchErrorSurface.StreamSession,
                    ZLinkDispatchMessageKind.Send,
                    ZLinkDispatchErrorReason.InvalidFrame,
                    ZLinkDispatchErrorAction.Drop,
                    frame.Header.Name,
                    Exception: new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.ProtocolError,
                        "ProtocolError: malformed Session disconnect identity."
                    ),
                    ActorId: actor.Context.ActorId,
                    StreamSessionId: frame.SourceSessionRid.IsEmpty
                        ? null
                        : frame.SourceSessionRid.ToHex()
                )
            );
        if (frame.Header.Kind != ZlinkStreamMessageKind.Request)
            return null;
        return failure is not null
            ? ZLinkActorReply.FromError(failure)
            : new ZLinkActorReply(
                ZlinkStreamMessageKind.Response,
                ZlinkStreamCodec.Raw,
                [],
                ZlinkStreamHeaderFlags.None,
                ZlinkStreamMetadata.Empty
            );
    }

    private async ValueTask DispatchCurrentActorAsync(
        IZLinkActor actor,
        ZLinkActorRuntimeState state,
        ZLinkSpotActorFrame frame,
        Action? acknowledgeHandledFrame,
        Func<
            ZLinkSpotActorFrame,
            ZLinkActorReply?,
            CancellationToken,
            ValueTask
        >? completeCanonicalReplay,
        bool? relocationReplay,
        CancellationToken cancellationToken,
        bool callerOwnsDispatchTurn
    )
    {
        var disconnected = ZLinkActorBoundSessionRelay.IsSessionDisconnectedPacket(frame.Header);
        if (callerOwnsDispatchTurn && !disconnected)
            state.EnsureJoinCompletionAvailable();
        if (disconnected && frame.Header.Kind != ZlinkStreamMessageKind.Request)
        {
            try
            {
                await DispatchDisconnectedAsync(
                        actor,
                        state,
                        frame,
                        cancellationToken,
                        callerOwnsDispatchTurn
                    )
                    .ConfigureAwait(false);
            }
            finally
            {
                if (completeCanonicalReplay is not null)
                    await completeCanonicalReplay(frame, null, cancellationToken)
                        .ConfigureAwait(false);
                else
                    acknowledgeHandledFrame?.Invoke();
            }
            return;
        }

        var boundSession = ZLinkActorBoundSessionRelay.EnterDispatch(
            runtime,
            actor.Context.ActorId,
            frame.SourceNodeRid,
            frame.SourceSessionRid,
            frame.RequestId,
            frame.Flags
        );

        try
        {
            if (
                frame.Header.Kind == ZlinkStreamMessageKind.Request
                && frame.Header.RequestSeq is not null
            )
            {
                Func<ZLinkActorReply, CancellationToken, ValueTask>? submitOrdered = null;
                if (
                    !disconnected
                    && frame.RouteContext.BoundSession is { } tail
                    && completeCanonicalReplay is null
                    && state.TryGetBoundSession(out var binding)
                    && binding.BindingGeneration == tail.SourceBindingGeneration
                )
                {
                    var mesh = runtime.GetMeshNodeRuntime(binding.MeshName.Value).Node;
                    var owner = binding.SessionNodeRid ?? frame.SourceNodeRid;
                    var finish = frame.DirectReply;
                    submitOrdered = async (result, token) =>
                    {
                        if (finish is null)
                            throw new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.ProtocolError,
                                "A bound Actor request has no preserved Core completion callback."
                            );
                        var accepted = await mesh
                            .RequestOperations.SubmitBoundReplyAsync(
                                owner,
                                binding.SessionOwnerNodeGeneration,
                                frame.Actor.ActorId,
                                frame.RouteContext.OperationId,
                                tail,
                                () => result.ToFrame(frame.Header),
                                finish,
                                token
                            )
                            .ConfigureAwait(false);
                        if (accepted != SubmitResult.Ok)
                            throw new ZlinkSubmitException(
                                (ZlinkSubmitException.ErrorCode)(int)accepted
                            );
                    };
                }
                ValueTask submission = default;
                ValueTask SendReplyAsync(ZLinkActorReply result, CancellationToken token)
                {
                    if (submitOrdered is { } ordered)
                        return ordered(result, token);
                    return ZLinkActorBoundSessionRelay.SendReplyAsync(
                        runtime,
                        actor.Context.ActorId,
                        frame.Actor,
                        frame.SourceNodeRid,
                        frame.SourceSessionRid,
                        frame.RequestId,
                        frame.Flags,
                        frame.RouteContext.ReplyCapability,
                        boundSession.IsNoBind,
                        frame.Header,
                        result,
                        token,
                        frame.DirectReply
                    );
                }

                var registerInTurn =
                    endpoint is ZLinkEntrySpotActorInboundEndpoint
                    && !callerOwnsDispatchTurn
                    && !disconnected
                    && boundSession.IsNoBind
                    && frame.DirectReply is not null
                    && acknowledgeHandledFrame is null
                    && completeCanonicalReplay is null
                    && relocationReplay is not true;
                var reply = disconnected
                    ? await DispatchDisconnectedAsync(
                            actor,
                            state,
                            frame,
                            cancellationToken,
                            callerOwnsDispatchTurn
                        )
                        .ConfigureAwait(false)
                    : await endpoint
                        .DispatchForReplyAsync(
                            actor,
                            state,
                            frame.Header,
                            frame.Body,
                            frame.SourceSessionRid,
                            relocationReplay: relocationReplay
                                ?? (
                                    acknowledgeHandledFrame is not null
                                    || completeCanonicalReplay is not null
                                ),
                            cancellationToken,
                            callerOwnsDispatchTurn,
                            registerInTurn
                                ? result => submission = SendReplyAsync(result, cancellationToken)
                                : null,
                            frame.RequestDeadline
                        )
                        .ConfigureAwait(false);
                ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"actor_dispatch_reply actor={actor.Context.ActorId} request_id={frame.RequestId} reply={reply is not null} activation={state.LiveActivation?.SpotId ?? ZLinkFrameworkDebugLog.EntryPlaceholder}"
                );
                if (completeCanonicalReplay is not null)
                {
                    ZLinkFrameworkDebugLog.SpotDiscovery(
                        $"actor_canonical_replay_begin actor={actor.Context.ActorId} request_id={frame.RequestId} reply={reply is not null}"
                    );
                    await DrainBoundSessionAsync(boundSession, cancellationToken)
                        .ConfigureAwait(false);
                    await completeCanonicalReplay(frame, reply, cancellationToken)
                        .ConfigureAwait(false);
                    ZLinkFrameworkDebugLog.SpotDiscovery(
                        $"actor_canonical_replay_completed actor={actor.Context.ActorId} request_id={frame.RequestId}"
                    );
                    return;
                }
                if (acknowledgeHandledFrame is not null)
                {
                    try
                    {
                        acknowledgeHandledFrame.Invoke();
                        ZLinkFrameworkDebugLog.SpotDiscovery(
                            $"actor_replay_frame_acknowledged actor={actor.Context.ActorId} request_id={frame.RequestId}"
                        );
                    }
                    catch (Exception exception)
                    {
                        ZLinkFrameworkDebugLog.SpotDiscovery(
                            $"actor_replay_frame_ack_failed actor={actor.Context.ActorId} request_id={frame.RequestId} error={exception.GetType().Name}:{exception.Message}"
                        );
                        throw;
                    }
                }
                if (reply is not null)
                {
                    ZLinkFrameworkDebugLog.SpotDiscovery(
                        $"actor_handoff_reply_begin actor={actor.Context.ActorId} request_id={frame.RequestId} source_node={frame.SourceNodeRid} no_bind={boundSession.IsNoBind}"
                    );
                    if (registerInTurn)
                        await submission.ConfigureAwait(false);
                    else if (acknowledgeHandledFrame is null)
                        await SendReplyAsync(reply, cancellationToken).ConfigureAwait(false);
                    else
                        await ReconcileReplayFinalizationAsync(
                                "actor handoff reply",
                                ct => SendReplyAsync(reply, ct)
                            )
                            .ConfigureAwait(false);
                }

                if (acknowledgeHandledFrame is null)
                    await DrainBoundSessionAsync(boundSession, cancellationToken)
                        .ConfigureAwait(false);
                else
                    await ReconcileReplayFinalizationAsync(
                            "actor handoff deferred operation",
                            ct => DrainBoundSessionAsync(boundSession, ct)
                        )
                        .ConfigureAwait(false);
                return;
            }

            await endpoint
                .DispatchAsync(
                    actor,
                    state,
                    frame.Header,
                    frame.Body,
                    frame.SourceSessionRid,
                    relocationReplay: relocationReplay
                        ?? (
                            acknowledgeHandledFrame is not null
                            || completeCanonicalReplay is not null
                        ),
                    cancellationToken,
                    callerOwnsDispatchTurn
                )
                .ConfigureAwait(false);
            if (completeCanonicalReplay is not null)
            {
                await DrainBoundSessionAsync(boundSession, cancellationToken).ConfigureAwait(false);
                await completeCanonicalReplay(frame, null, cancellationToken).ConfigureAwait(false);
                return;
            }
            acknowledgeHandledFrame?.Invoke();
            if (acknowledgeHandledFrame is not null)
                await ReconcileReplayFinalizationAsync(
                        "actor handoff deferred operation",
                        ct => DrainBoundSessionAsync(boundSession, ct)
                    )
                    .ConfigureAwait(false);
        }
        finally
        {
            await boundSession.DisposeAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    private async ValueTask ReconcileReplayFinalizationAsync(
        string operation,
        Func<CancellationToken, ValueTask> finalize
    )
    {
        ZLinkFrameworkDebugLog.SpotDiscovery($"actor_handoff_finalize_begin operation={operation}");
        await ZLinkReconciliationRunner
            .RunAsync(
                finalize,
                exception =>
                    ZLinkFrameworkDebugLog.SpotDiscovery($"{operation} retry: {exception.Message}"),
                runtime.ShutdownToken,
                exception =>
                    !ZLinkLocationStoreFailure.IsUnavailable(exception, runtime.ShutdownToken)
            )
            .ConfigureAwait(false);
    }

    private async ValueTask DrainBoundSessionAsync(
        ZLinkActorBoundSessionDispatch boundSession,
        CancellationToken cancellationToken
    )
    {
        try
        {
            await boundSession.DrainAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception exception)
            when (!ZLinkLocationStoreFailure.IsUnavailable(exception, runtime.ShutdownToken))
        {
            await boundSession.ReleaseDeferredAsync().ConfigureAwait(false);
            throw;
        }
    }

    private sealed record ScheduledFrame(
        ZLinkActorInboundPipeline Pipeline,
        ZLinkSpotActorFrame Frame
    )
    {
        public ValueTask? TrySubmit(
            ZLinkSpotSerialExecutor executor,
            bool transferred,
            CancellationToken cancellationToken
        ) =>
            executor.TryExecuteActorAsync(
                Frame.Actor.ActorId,
                static async (_, state, ct) =>
                {
                    using (state.Frame)
                        await state
                            .Pipeline.DispatchFrameAsync(state.Frame, ct, allowCapture: true)
                            .ConfigureAwait(false);
                },
                this,
                transferred,
                cancellationToken
            );
    }
}

internal sealed class ZLinkEntrySpotActorInboundEndpoint(
    ZLinkFrameworkRuntime runtime,
    ZLinkFrameworkException? refusal = null
) : IZLinkActorInboundEndpoint
{
    public IZLinkActor? ResolveActor(ZLinkActorRuntimeState state) => state.Actor;

    public ValueTask DispatchAsync(
        IZLinkActor actor,
        ZLinkActorRuntimeState state,
        ZlinkStreamHeader header,
        Message body,
        RoutingId sourceSessionRid,
        bool relocationReplay,
        CancellationToken cancellationToken,
        bool callerOwnsDispatchTurn = false
    )
    {
        if (callerOwnsDispatchTurn)
            return InvokeOwnedAsync(
                actor,
                state,
                header,
                body,
                sourceSessionRid,
                cancellationToken
            );
        return runtime.SubmitActorAsync(
            actor,
            state,
            header,
            body,
            relocationReplay,
            cancellationToken,
            sourceSessionRid
        );
    }

    private async ValueTask InvokeOwnedAsync(
        IZLinkActor actor,
        ZLinkActorRuntimeState state,
        ZlinkStreamHeader header,
        Message body,
        RoutingId sourceSessionRid,
        CancellationToken cancellationToken
    )
    {
        if (state.LiveActivation is { } activation)
            await activation
                .InvokeOwnedActorPacketAsync(
                    actor,
                    state,
                    header,
                    body,
                    sourceSessionRid,
                    cancellationToken
                )
                .ConfigureAwait(false);
        else
        {
            var handled = await runtime
                .TrySubmitEntrySpotActorAsync(
                    actor,
                    state,
                    header,
                    body,
                    cancellationToken,
                    sourceSessionRid
                )
                .ConfigureAwait(false);
            if (!handled)
                ZLinkSpotActorPacketDispatcher.ReportMissingSendHandler(
                    new ZLinkDispatchErrorReporter(
                        runtime.Registration.DispatchOptions,
                        runtime: runtime
                    ),
                    actor,
                    header,
                    sourceSessionRid
                );
        }
    }

    public async ValueTask<ZLinkActorReply?> DispatchForReplyAsync(
        IZLinkActor actor,
        ZLinkActorRuntimeState state,
        ZlinkStreamHeader header,
        Message body,
        RoutingId sourceSessionRid,
        bool relocationReplay,
        CancellationToken cancellationToken,
        bool callerOwnsDispatchTurn = false,
        Action<ZLinkActorReply>? registerReply = null,
        TimeSpan? requestDeadline = null
    )
    {
        if (refusal is not null)
            return ZLinkActorReply.FromError(refusal);
        ZLinkFrameworkDebugLog.SpotDiscovery(
            $"actor_dispatch_entry_path actor={actor.Context.ActorId} correlation_id={header.CorrelationId} live_activation={state.LiveActivation is not null}"
        );
        if (callerOwnsDispatchTurn && state.LiveActivation is { } ownedActivation)
            return await ownedActivation
                .InvokeOwnedActorPacketForReplyAsync(
                    actor,
                    state,
                    header,
                    body,
                    sourceSessionRid,
                    cancellationToken
                )
                .ConfigureAwait(false);
        if (registerReply is not null || state.LiveActivation is not null)
            return await runtime
                .SubmitActorForReplyAsync(
                    actor,
                    state,
                    header,
                    body,
                    relocationReplay,
                    cancellationToken,
                    sourceSessionRid,
                    registerReply,
                    requestDeadline
                )
                .ConfigureAwait(false);

        var result = await runtime
            .TrySubmitEntrySpotActorForReplyAsync(
                actor,
                state,
                header,
                body,
                callerOwnsDispatchTurn: callerOwnsDispatchTurn,
                relocationReplay,
                cancellationToken,
                sourceSessionRid,
                requestDeadline
            )
            .ConfigureAwait(false);
        ZLinkFrameworkDebugLog.SpotDiscovery(
            $"actor_dispatch_entry_result actor={actor.Context.ActorId} correlation_id={header.CorrelationId} handled={result.Handled} reply={result.Reply is not null}"
        );
        if (callerOwnsDispatchTurn && !result.Handled)
            return ZLinkSpotActorPacketDispatcher.MissingHandlerReply(
                new ZLinkDispatchErrorReporter(
                    runtime.Registration.DispatchOptions,
                    runtime: runtime
                ),
                actor,
                header,
                sourceSessionRid
            );
        return result.Handled
            ? result.Reply
            : await runtime
                .SubmitActorForReplyAsync(
                    actor,
                    state,
                    header,
                    body,
                    relocationReplay,
                    cancellationToken,
                    sourceSessionRid,
                    requestDeadline: requestDeadline
                )
                .ConfigureAwait(false);
    }
}

internal sealed class ZLinkUserSpotActorInboundEndpoint(
    ZLinkSpotActorMembership actors,
    ZLinkSpotActorPacketDispatcher dispatcher
) : IZLinkActorInboundEndpoint
{
    public IZLinkActor? ResolveActor(ZLinkActorRuntimeState state)
    {
        return
            actors.TryGetActor(
                ZLinkActorId.FromBoundary(state.ActorId, nameof(state)),
                out var actor
            ) && actor is not null
            ? actor
            : state.Actor;
    }

    public ValueTask DispatchAsync(
        IZLinkActor actor,
        ZLinkActorRuntimeState state,
        ZlinkStreamHeader header,
        Message body,
        RoutingId sourceSessionRid,
        bool relocationReplay,
        CancellationToken cancellationToken,
        bool callerOwnsDispatchTurn = false
    )
    {
        if (callerOwnsDispatchTurn && state.LiveActivation is { } activation)
            return activation.InvokeOwnedActorPacketAsync(
                actor,
                state,
                header,
                body,
                sourceSessionRid,
                cancellationToken
            );
        return dispatcher.DispatchAsync(
            actor,
            state,
            header,
            body,
            cancellationToken,
            sourceSessionRid
        );
    }

    public ValueTask<ZLinkActorReply?> DispatchForReplyAsync(
        IZLinkActor actor,
        ZLinkActorRuntimeState state,
        ZlinkStreamHeader header,
        Message body,
        RoutingId sourceSessionRid,
        bool relocationReplay,
        CancellationToken cancellationToken,
        bool callerOwnsDispatchTurn = false,
        Action<ZLinkActorReply>? registerReply = null,
        TimeSpan? requestDeadline = null
    )
    {
        if (callerOwnsDispatchTurn && state.LiveActivation is { } activation)
            return activation.InvokeOwnedActorPacketForReplyAsync(
                actor,
                state,
                header,
                body,
                sourceSessionRid,
                cancellationToken
            );
        return dispatcher.DispatchForReplyAsync(
            actor,
            state,
            header,
            body,
            cancellationToken,
            sourceSessionRid
        );
    }
}
