using Zlink.Framework.Runtime.Identifiers;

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
        bool callerOwnsDispatchTurn = false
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

    /// <summary>
    /// Accepts every frame in arrival order: a sealed source captures it, otherwise it takes its
    /// Actor FIFO position and its pipeline runs in its own turn. <paramref name="open"/> is false
    /// once the receiving Spot stops.
    /// </summary>
    internal void AdmitInbound(ZLinkSpotActorFrameBatch frames, bool open)
    {
        if (frames.Count == 0)
        {
            frames.Dispose();
            return;
        }

        var admission = runtime.TryEnterInboundOperation(countAsRequest: false);
        var admits = admission.Accepted && open;
        if (admission.Accepted && !open)
            admission.Lease.Dispose();
        // Host relocation §15 and Session-Actor binding §7: while Draining
        // (sealed for shutdown while the runtime is still running),
        // session_disconnected control frames proceed in the Actor turn and
        // non-control frames end immediately with ShuttingDown.
        var admitsControl =
            !admission.Accepted
            && open
            && runtime.DrainAdmission.IsSealedForShutdown
            && runtime.IsStarted;
        var batch =
            admits && admission.Lease.IsActive
                ? frames.WithCompletion(admission.Lease.Dispose)
                : frames;
        var accepted = new AcceptedFrames(this, runtime, batch, admission.CaptureOperation());
        for (var index = 0; index < batch.Count; index++)
        {
            var frame = batch[index];
            accepted.Accept(
                frame,
                admits
                    || admitsControl
                        && ZLinkActorBoundSessionRelay.IsSessionDisconnectedPacket(frame.Header)
            );
        }
    }

    /// <summary>
    /// Owns one arrival batch from its acceptance to the terminal of its last frame. The payloads,
    /// the inbound lease and the job permit are returned there, once.
    /// </summary>
    internal sealed class AcceptedFrames(
        ZLinkActorInboundPipeline pipeline,
        ZLinkFrameworkRuntime runtime,
        ZLinkSpotActorFrameBatch batch,
        ZLinkFrameworkRuntime.ZLinkRuntimeOperationLease? operation
    )
    {
        private readonly ZLinkApplicationJobQueueInvocation.Scope? _permit =
            batch.ApplicationJobAdmission is { } lease ? new(null, lease) : null;
        private int _pending = batch.Count;

        // The host refuses new work when admits is false. A seal still captures it.
        internal void Accept(ZLinkSpotActorFrame frame, bool admits)
        {
            if (frame.AcceptedState is not { } state)
            {
                if (admits)
                    EndWithoutTurn(frame);
                else
                    Reject(frame);
                return;
            }
            frame.Accepted = this;
            bool ended;
            try
            {
                ended = TakeArrival(state, frame, admits);
            }
            catch (Exception exception)
            {
                // The FIFO takes no more turns, or the seal cannot hold the frame: the pipeline
                // ends it. Another failure belongs to this frame only; its siblings go on.
                if (
                    exception
                    is not (
                        ZLinkFrameworkException
                        or ZLinkActorHandoffRejectedException
                        or ObjectDisposedException
                    )
                )
                    Report(exception);
                if (frame.TryClaim())
                    EndWithoutTurn(frame);
                return;
            }
            if (ended)
                Complete(frame);
            else if (!admits)
                Reject(frame);
        }

        /// <returns>True when a capture or a Message Follow relay took the frame.</returns>
        private bool TakeArrival(
            ZLinkActorRuntimeState state,
            ZLinkSpotActorFrame frame,
            bool admits
        )
        {
            using var queued = ZLinkApplicationJobQueueInvocation.Enter(_permit);
            var arrival = Arrive(state, frame, admits, mayFollow: true);
            if (arrival.Route.Route == ZLinkActorFrameRoute.MessageFollow)
            {
                if (TryFollow(state, arrival.Route, frame))
                    return true;
                arrival = Arrive(state, frame, admits, mayFollow: false);
            }
            return arrival.Capture == ZLinkActorHandoffCaptureResult.Captured;
        }

        private ZLinkActorHandoffIngressStateSnapshot Arrive(
            ZLinkActorRuntimeState state,
            ZLinkSpotActorFrame frame,
            bool admits,
            bool mayFollow
        ) =>
            state.Handoff.AcceptArrival(
                state.NativeActorRef,
                frame,
                mayFollow,
                this,
                static (accepted, arrived) => accepted.PrepareCapture(arrived),
                admits ? static (accepted, arrived) => accepted.Enqueue(arrived) : null
            );

        private bool TryFollow(
            ZLinkActorRuntimeState state,
            ZLinkActorMessageFollowRouteResolution route,
            ZLinkSpotActorFrame frame
        )
        {
            try
            {
                return ZLinkActorMessageFollowDispatcher.TryFollow(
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
                    frame.DirectReply,
                    frame.ApplicationMetadata
                );
            }
            catch (ZLinkFrameworkException exception)
                when (exception.Kind == ZLinkFrameworkErrorKind.Unavailable)
            {
                return false;
            }
        }

        // Runs in the handoff turn that accepts the frame.
        private void Enqueue(ZLinkSpotActorFrame frame)
        {
            var inTurn = false;
            frame.AcceptedState!.AdmitFrame(
                frame,
                _ =>
                {
                    inTurn = frame.TryClaim();
                    return inTurn
                        ? DispatchAsync(frame, ZLinkActorTurnClaim.Actor)
                        : ValueTask.CompletedTask;
                },
                failure =>
                {
                    if (inTurn)
                    {
                        if (failure is not null)
                            Report(failure);
                        Complete(frame);
                    }
                    else if (frame.TryClaim())
                        EndWithoutTurn(frame);
                }
            );
        }

        internal void PrepareCapture(ZLinkSpotActorFrame frame) =>
            EnsureRelocationReplyRoute(runtime, frame);

        // The pipeline answers a frame that gets no turn, or lets the handoff capture or forward
        // it. It starts here, so frames that lose their turns together keep their order.
        private void EndWithoutTurn(ZLinkSpotActorFrame frame)
        {
            using var accepted = ZLinkFrameworkRuntime.EnterAcceptedOperation(operation);
            var ending = EndAsync();
            if (!ending.IsCompleted)
                _ = runtime.TryRunDetached("actor-inbound-terminal", _ => new ValueTask(ending));

            async Task EndAsync()
            {
                try
                {
                    await DispatchAsync(frame, ZLinkActorTurnClaim.Lost).ConfigureAwait(false);
                }
                catch (Exception exception)
                {
                    Report(exception);
                }
                finally
                {
                    Complete(frame);
                }
            }
        }

        private void Reject(ZLinkSpotActorFrame frame)
        {
            if (
                !runtime.TryRunDetached(
                    "actor-inbound-reject",
                    async cancellationToken =>
                    {
                        try
                        {
                            await pipeline
                                .RejectFrameAsync(
                                    frame,
                                    CreateShuttingDownError(),
                                    cancellationToken
                                )
                                .ConfigureAwait(false);
                        }
                        finally
                        {
                            Complete(frame);
                        }
                    }
                )
            )
                Complete(frame);
        }

        private async ValueTask DispatchAsync(ZLinkSpotActorFrame frame, ZLinkActorTurnClaim claim)
        {
            // A forced stop fences the accepted operations before it cancels the shutdown token.
            if (
                runtime.ShutdownToken.IsCancellationRequested
                || operation?.State?.IsOperationFenced == true
            )
            {
                if (frame.AcceptedState?.Handoff.TryStart(frame, handler: false) == false)
                    return;
                await pipeline
                    .RejectFrameAsync(frame, CreateShuttingDownError(), CancellationToken.None)
                    .ConfigureAwait(false);
                return;
            }
            using var accepted = ZLinkFrameworkRuntime.EnterAcceptedOperation(operation);
            using var invocation = ZLinkApplicationJobQueueInvocation.Enter(_permit);
            await pipeline
                .DispatchFrameAsync(frame, runtime.ShutdownToken, allowCapture: true, claim: claim)
                .ConfigureAwait(false);
        }

        private void Report(Exception exception)
        {
            if (
                exception is not OperationCanceledException
                || !runtime.ShutdownToken.IsCancellationRequested
            )
                runtime.ErrorSink.ReportRuntimeTaskException("actor-inbound-dispatch", exception);
        }

        // The frame has ended. A resource that fails to return is reported: it neither ends the
        // frame again nor keeps another frame from its end.
        internal void Complete(ZLinkSpotActorFrame frame)
        {
            try
            {
                try
                {
                    frame.Dispose();
                }
                finally
                {
                    if (Interlocked.Decrement(ref _pending) == 0)
                        using (batch)
                            _permit?.Dispose();
                }
            }
            catch (Exception exception)
            {
                Report(exception);
            }
        }
    }

    private static ZLinkFrameworkException CreateShuttingDownError() =>
        new(ZLinkFrameworkErrorKind.ShuttingDown, "Actor dispatch is shutting down.")
        {
            Origin = ZLinkErrorOrigin.Framework,
        };

    private ValueTask RejectFrameAsync(
        ZLinkSpotActorFrame frame,
        ZLinkFrameworkException error,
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
            error,
            cancellationToken,
            frame.DirectReply
        );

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
                    claim: ZLinkActorTurnClaim.ActorAndSpot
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
        ZLinkActorTurnClaim claim = ZLinkActorTurnClaim.None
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
                inTurn: claim == ZLinkActorTurnClaim.Actor,
                runtime,
                static (rt, fr) => EnsureRelocationReplyRoute(rt, fr)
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
            await CompleteMovingBoundaryAsync(
                    state,
                    frame,
                    acknowledgeHandledFrame,
                    cancellationToken
                )
                .ConfigureAwait(false);
            return;
        }
        if (capture == ZLinkActorHandoffCaptureResult.Captured)
            return;
        if (capture == ZLinkActorHandoffCaptureResult.Full)
        {
            await CompleteMovingBoundaryAsync(
                    state,
                    frame,
                    acknowledgeHandledFrame,
                    cancellationToken
                )
                .ConfigureAwait(false);
            return;
        }
        if (allowCapture && ingress.BlocksLocalDispatch && !frame.RouteContext.IsDirectRoute)
        {
            await CompleteMovingBoundaryAsync(
                    state,
                    frame,
                    acknowledgeHandledFrame,
                    cancellationToken
                )
                .ConfigureAwait(false);
            return;
        }
        var actor = endpoint.ResolveActor(state);
        var blocked = state.DispatchBlockFailure(frame.Actor.Generation);
        // An answer or a relay ends the frame just as a handler does; a seal must not move it too.
        if (
            allowCapture
            && (
                blocked is not null
                || actor is null
                || ingress.Route.Route != ZLinkActorFrameRoute.Current
            )
            && !state.Handoff.TryStart(frame, handler: false)
        )
            return;
        if (blocked is { } dispatchFailure)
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

        if (claim == ZLinkActorTurnClaim.Lost)
        {
            await CompleteMovingBoundaryAsync(
                    state,
                    frame,
                    acknowledgeHandledFrame,
                    cancellationToken
                )
                .ConfigureAwait(false);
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
                    claim
                )
                .ConfigureAwait(false);
        }
        catch (ZLinkFrameworkException)
            when (allowCapture && frame.Owner == ZLinkActorFrameOwner.Handoff)
        {
            // The seal moved the frame while its turn was on the way to the handler.
        }
        catch (ZLinkFrameworkException exception)
            when (ZLinkActorRuntimeState.IsJoinCompletionRefusal(exception))
        {
            if (allowCapture && !state.Handoff.TryStart(frame, handler: false))
                return;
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
            when (allowCapture && IsUnitSealRefusal(exception, state))
        {
            // The frame passed the arrival capture check before its unit
            // sealed, then its turn was refused by the Actor handoff
            // (NotFound) or by the sealed Spot (Rejected). Both are the same
            // unit seal: hold the frame for the handoff when capture accepts
            // it, otherwise end it at the moving boundary.
            ZLinkActorHandoffCaptureResult retryCapture;
            try
            {
                retryCapture = state.Handoff.TryCapture(
                    frame,
                    runtime,
                    static (rt, fr) => EnsureRelocationReplyRoute(rt, fr)
                );
            }
            catch (ZLinkActorHandoffRejectedException)
            {
                retryCapture = ZLinkActorHandoffCaptureResult.NotSealed;
            }
            if (retryCapture == ZLinkActorHandoffCaptureResult.Captured)
                return;

            // A bound-session frame cannot be made durable because it has no
            // owner lease fence. Requests receive an observable retry terminal;
            // one-way sends have no reply contract and stop at this boundary.
            await CompleteMovingBoundaryAsync(
                    state,
                    frame,
                    acknowledgeHandledFrame,
                    cancellationToken
                )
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
        ZLinkSpotActorFrame frame
    )
    {
        EnsureRelocationReplyRoute(frame);
        if (
            frame.Header.Kind != ZlinkStreamMessageKind.Request
            || frame.RouteContext.ReplyCapability is not null
        )
            return;
        var directReply =
            frame.DirectReply
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Rejected,
                "A direct Actor request has no reply route to preserve for relocation."
            );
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
        ZLinkActorRuntimeState state,
        ZLinkSpotActorFrame frame,
        Action? acknowledgeHandledFrame,
        CancellationToken cancellationToken
    )
    {
        // This answer ends the frame. A seal that starts from here on must not move it too.
        if (!state.Handoff.TryStart(frame, handler: false))
            return;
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

    private static bool IsUnitSealRefusal(
        ZLinkFrameworkException exception,
        ZLinkActorRuntimeState state
    ) =>
        exception.Kind switch
        {
            ZLinkFrameworkErrorKind.NotFound => state.Handoff.BlocksLocalDispatch,
            ZLinkFrameworkErrorKind.Rejected => state.Handoff.BlocksLocalDispatch
                || state.LiveActivation?.HasRelocationBarrier == true,
            _ => false,
        };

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
        ZLinkActorTurnClaim claim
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
                        claim
                    )
                    .ConfigureAwait(false);
            }
            catch (Exception exception) when (frame.Header.Kind == ZlinkStreamMessageKind.Request)
            {
                runtime.ErrorSink.ReportHandlerException(exception);
                failure = exception;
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
        ZLinkActorTurnClaim claim
    )
    {
        var disconnected = ZLinkActorBoundSessionRelay.IsSessionDisconnectedPacket(frame.Header);
        // This outlives the handler: the work a handler defers runs in the same Actor turn.
        using var owned = claim == ZLinkActorTurnClaim.Actor ? state.EnterOwnedDispatch() : default;
        if (claim != ZLinkActorTurnClaim.None && !disconnected)
            state.EnsureJoinCompletionAvailable();
        if (claim == ZLinkActorTurnClaim.Actor && disconnected)
            state.StartFrameNow(frame);
        if (disconnected && frame.Header.Kind != ZlinkStreamMessageKind.Request)
        {
            try
            {
                await DispatchDisconnectedAsync(actor, state, frame, cancellationToken, claim)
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
                var reply =
                    disconnected
                        ? await DispatchDisconnectedAsync(
                                actor,
                                state,
                                frame,
                                cancellationToken,
                                claim
                            )
                            .ConfigureAwait(false)
                    : claim == ZLinkActorTurnClaim.Actor
                        ? await runtime
                            .SubmitActorInTurnForReplyAsync(actor, state, frame, cancellationToken)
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
                            callerOwnsDispatchTurn: claim == ZLinkActorTurnClaim.ActorAndSpot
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
                    await boundSession.DrainAsync(cancellationToken).ConfigureAwait(false);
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
                    if (acknowledgeHandledFrame is null)
                        await ZLinkActorBoundSessionRelay
                            .SendReplyAsync(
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
                                reply,
                                cancellationToken,
                                frame.DirectReply
                            )
                            .ConfigureAwait(false);
                    else
                        await ReconcileReplayFinalizationAsync(
                                "actor handoff reply",
                                ct =>
                                    ZLinkActorBoundSessionRelay.SendReplyAsync(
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
                                        reply,
                                        ct,
                                        frame.DirectReply
                                    )
                            )
                            .ConfigureAwait(false);
                }

                if (acknowledgeHandledFrame is null)
                    await boundSession.DrainAsync(cancellationToken).ConfigureAwait(false);
                else
                    await ReconcileReplayFinalizationAsync(
                            "actor handoff deferred operation",
                            boundSession.DrainAsync
                        )
                        .ConfigureAwait(false);
                return;
            }

            if (claim == ZLinkActorTurnClaim.Actor)
            {
                await runtime
                    .SubmitActorInTurnAsync(actor, state, frame, cancellationToken)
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
                    callerOwnsDispatchTurn: claim == ZLinkActorTurnClaim.ActorAndSpot
                )
                .ConfigureAwait(false);
            if (completeCanonicalReplay is not null)
            {
                await boundSession.DrainAsync(cancellationToken).ConfigureAwait(false);
                await completeCanonicalReplay(frame, null, cancellationToken).ConfigureAwait(false);
                return;
            }
            acknowledgeHandledFrame?.Invoke();
            if (acknowledgeHandledFrame is not null)
                await ReconcileReplayFinalizationAsync(
                        "actor handoff deferred operation",
                        boundSession.DrainAsync
                    )
                    .ConfigureAwait(false);
        }
        finally
        {
            if (acknowledgeHandledFrame is null)
                await boundSession.DisposeAsync().ConfigureAwait(false);
            else
                await ReconcileReplayFinalizationAsync(
                        "actor handoff dispatch scope disposal",
                        _ => boundSession.DisposeAsync()
                    )
                    .ConfigureAwait(false);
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
                runtime.ShutdownToken
            )
            .ConfigureAwait(false);
    }
}

internal sealed class ZLinkEntrySpotActorInboundEndpoint(ZLinkFrameworkRuntime runtime)
    : IZLinkActorInboundEndpoint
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
        bool callerOwnsDispatchTurn = false
    )
    {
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
        if (state.LiveActivation is not null)
            return await runtime
                .SubmitActorForReplyAsync(
                    actor,
                    state,
                    header,
                    body,
                    relocationReplay,
                    cancellationToken,
                    sourceSessionRid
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
                sourceSessionRid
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
                    sourceSessionRid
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
        bool callerOwnsDispatchTurn = false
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
