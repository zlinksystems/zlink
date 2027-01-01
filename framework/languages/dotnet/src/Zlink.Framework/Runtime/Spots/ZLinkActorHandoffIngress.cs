using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.Runtime.Spots;

internal static class ZLinkActorHandoffIngress
{
    internal static bool CanAdmitStaleManagedIngress(
        ZLinkFrameworkRuntime runtime,
        ActorMessageFollowIngress ingress
    )
    {
        if (!runtime.TryGetActorState(ingress.TargetActor.ActorId, out var state))
            return false;
        var actor = new ZLinkBackendActorRef(
            ingress.TargetActor.NodeRid,
            ingress.TargetActor.ActorId,
            ingress.TargetActor.ObjectGeneration
        );
        var route = new ZLinkBackendActorRouteContext(
            ingress.OperationId,
            ingress.MessageFollowHopCount,
            ingress.TargetNodeGeneration,
            ingress.AuthorityOwnerGeneration,
            ingress.OwnerLeaseGeneration,
            ingress.ReplyRouteId,
            ingress.Reply is null ? 0u : 1u,
            DeadlineUnixMs: ingress.DeadlineUnixMs,
            IsBoundSessionRoute: ingress.BoundSession is not null,
            BoundSession: ingress.BoundSession
        );
        return CanHandleStaleIngress(
            runtime,
            state,
            actor,
            route,
            ingress.SourceNodeRid,
            ingress,
            out _,
            out _
        );
    }

    internal static bool TryCaptureOrFollowStaleManagedIngress(
        ZLinkFrameworkRuntime runtime,
        IReadOnlyList<ZLinkBackendActorPart> parts,
        string receiverMeshName,
        ActorMessageFollowIngress? ingress = null
    )
    {
        if (parts.Count == 0)
            return false;
        var headerPart = parts[0];
        if (!runtime.TryGetActorState(headerPart.Actor.ActorId, out var state))
            return false;
        var earlyAdmission = ingress?.EarlyAdmission;
        if (
            !CanHandleStaleIngress(
                runtime,
                state,
                headerPart.Actor,
                headerPart.RouteContext,
                headerPart.SourceNodeRid,
                ingress,
                out var target,
                out var stage
            )
        )
            return false;

        var index = 1;
        if (
            !ZLinkSpotActorFrameReader.TryRead(
                earlyAdmission is not null && headerPart.SourceNodeRid == headerPart.Actor.NodeRid
                    ? ZLinkApplicationJobOrigin.Local
                    : ZLinkApplicationJobOrigin.Remote,
                parts,
                ref index,
                headerPart,
                runtime.Flow.CaptureEnabled,
                out var frame
            )
        )
        {
            if (stage is not null)
                earlyAdmission!.Reject();
            return true;
        }
        var frameTransferred = false;
        try
        {
            if (!AcceptBoundSessionFrame(runtime, state, frame, stage is not null))
                return true;
            frame.AcceptedState = state;
            if (stage is not null)
            {
                var admission = earlyAdmission!;
                // Reserve in arrival order. The Store check completes outside the
                // state lane, before replay may fill this frame's queue position.
                if (
                    (frame.RequestSource is not null || frame.RouteContext.IsDisconnectNotification)
                    && state.Handoff.TryCaptureTargetIngress(
                        stage.Envelope.AggregateId.ToString("N"),
                        frame,
                        runtime,
                        receiverMeshName,
                        out var authorization
                    ) == ZLinkActorHandoffCaptureResult.Captured
                )
                {
                    _ = ConfirmTargetIngressAsync(
                        target!,
                        stage,
                        frame.Actor,
                        frame.RouteContext.AuthorityOwnerGeneration,
                        frame.SourceNodeRid,
                        frame.SourceNodeGeneration,
                        frame.RequestSource,
                        admission,
                        authorization!,
                        runtime
                    );
                    return true;
                }

                if (!TryAdmitPublishedIngress(admission))
                    return true;

                var ready = new ZLinkSpotActorFrameBatch([frame]);
                frameTransferred = TryDispatch(runtime, receiverMeshName, ready);
                if (frameTransferred)
                    admission.OnAccepted?.Invoke();
                else
                    admission.Reject();
                return true;
            }

            var capture = state.Handoff.TryCapture(
                frame,
                (runtime, receiverMeshName),
                static (ctx, fr) =>
                    ZLinkActorInboundPipeline.EnsureRelocationReplyRoute(
                        ctx.runtime,
                        ctx.receiverMeshName,
                        fr
                    )
            );
            if (capture == ZLinkActorHandoffCaptureResult.Captured)
                return true;

            try
            {
                if (
                    ZLinkActorMessageFollowDispatcher.TryFollow(
                        runtime,
                        state,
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
                    )
                )
                    return true;
            }
            catch (ZLinkFrameworkException exception)
                when (exception.Kind == ZLinkFrameworkErrorKind.Unavailable)
            {
                // The regular inbound pipeline returns the typed moving/stale
                // terminal after a capture-to-follow transition race.
            }

            var owned = new ZLinkSpotActorFrameBatch([frame]);
            frameTransferred = true;
            if (!TryDispatch(runtime, receiverMeshName, owned))
                owned.Dispose();
            return true;
        }
        finally
        {
            if (!frameTransferred)
                frame.Dispose();
            for (; index < parts.Count; index++)
                parts[index].Message.Dispose();
        }
    }

    private static bool CanHandleStaleIngress(
        ZLinkFrameworkRuntime runtime,
        ZLinkActorRuntimeState state,
        ZLinkBackendActorRef actor,
        ZLinkBackendActorRouteContext route,
        RoutingId sourceNodeRid,
        ActorMessageFollowIngress? ingress,
        out ZLinkSpotRetireTargetRuntime? target,
        out TargetStage? stage
    )
    {
        var earlyAdmission = ingress?.EarlyAdmission;
        target = earlyAdmission is null
            ? null
            : runtime.Services.GetService<ZLinkSpotRetireTargetRuntime>();
        stage = ingress is { } candidate ? target?.FindActorAdmissionStage(state, candidate) : null;
        if (stage is not null)
            return true;
        if (earlyAdmission is not null && sourceNodeRid == actor.NodeRid)
            return false;
        return state.Handoff.CapturesSourceIngress
            || ZLinkActorMessageFollowDispatcher.CanFollow(state, actor, route);
    }

    internal static bool TryAdmitPublishedIngress(EarlyActorIngressAdmission admission)
    {
        return Admit(admission, admission.IsCurrent(), null);
    }

    internal static bool Admit(
        EarlyActorIngressAdmission admission,
        bool authorized,
        ZLinkRelocationOrigin? confirmed
    )
    {
        var decision = authorized ? admission.TryReceive(confirmed) : DeliveryDecision.Rejected;
        if (decision == DeliveryDecision.Rejected)
            admission.Reject();
        return decision == DeliveryDecision.Accepted;
    }

    private static bool TryDispatch(
        ZLinkFrameworkRuntime runtime,
        string receiverMeshName,
        ZLinkSpotActorFrameBatch batch
    ) =>
        runtime.TryRunDetached(
            "actor-stale-managed-ingress",
            token =>
                new ZLinkActorInboundPipeline(
                    runtime,
                    new ZLinkEntrySpotActorInboundEndpoint(runtime),
                    receiverMeshName
                ).DispatchAsync(batch, token)
        );

    private static async Task ConfirmTargetIngressAsync(
        ZLinkSpotRetireTargetRuntime target,
        TargetStage stage,
        ZLinkBackendActorRef actor,
        ulong authorityOwnerGeneration,
        RoutingId sourceNodeRid,
        ulong sourceNodeGeneration,
        ZLinkServiceWireCodec.RequestSourceFence? recordedSource,
        EarlyActorIngressAdmission admission,
        TaskCompletionSource<bool> authorization,
        ZLinkFrameworkRuntime runtime
    )
    {
        var accepted = false;
        try
        {
            var confirmed = await target
                .ReadAdmissionOriginAsync(
                    stage,
                    ZLinkActorAuthorityPayloadCodec.AuthorityKey(actor.ActorId),
                    authorityOwnerGeneration,
                    sourceNodeRid,
                    sourceNodeGeneration,
                    admission.CancellationToken
                )
                .ConfigureAwait(false);
            accepted = confirmed is not null || admission.IsCurrent();
            if (accepted && recordedSource is { } source)
                accepted =
                    await ZLinkRequestSourceFenceResolver
                        .AcceptOrUnavailableAsync(
                            stage.Node.Node,
                            source.NodeRid,
                            source.NodeGeneration,
                            admission.CancellationToken
                        )
                        .ConfigureAwait(false) == source;
            accepted = Admit(admission, accepted, confirmed);
            if (accepted)
                admission.OnAccepted?.Invoke();
        }
        catch (OperationCanceledException)
            when (admission.CancellationToken.IsCancellationRequested)
        {
            accepted = false;
            admission.Reject();
        }
        catch (Exception error)
        {
            accepted = false;
            runtime.ErrorSink.ReportRuntimeTaskException("actor-target-admission", error);
            admission.Reject();
        }
        finally
        {
            authorization.TrySetResult(accepted);
        }
    }

    private static bool AcceptBoundSessionFrame(
        ZLinkFrameworkRuntime runtime,
        ZLinkActorRuntimeState state,
        ZLinkSpotActorFrame frame,
        bool staged = false
    )
    {
        if (frame.RouteContext.BoundSession is not { } tail)
            return true;

        var hasBinding = state.TryGetBoundSession(out var binding);
        var followed = frame.RouteContext.MessageFollowHopCount != 0;
        var matchesBinding =
            hasBinding
            && binding.BindingGeneration == tail.SourceBindingGeneration
            && binding.ObjectGeneration == frame.Actor.Generation
            && binding.SessionRid == frame.SourceSessionRid
            && (
                followed
                || (binding.SessionNodeRid ?? frame.Actor.NodeRid) == frame.SourceNodeRid
                    && binding.SessionOwnerNodeGeneration == frame.SourceNodeGeneration
            );
        // A bindingAbsent target receives the disconnect from the authenticated
        // previous Actor owner. The control payload retains the Session identity.
        var disconnectSource = followed
            ? hasBinding
                ? binding.SessionNodeRid ?? frame.Actor.NodeRid
                : default
            : frame.SourceNodeRid;
        var disconnectGeneration = followed
            ? binding.SessionOwnerNodeGeneration
            : frame.SourceNodeGeneration;
        var disconnect = ZLinkActorBoundSessionRelay.IsSessionDisconnectedRelay(
            frame.Header,
            frame.Body.AsReadOnlySpan(),
            disconnectSource,
            disconnectGeneration,
            tail.SourceBindingGeneration
        );
        if (disconnect && followed && staged)
        {
            // The previous Actor owner forwarded this control request before the
            // target published its Session binding. Preserve that sender for
            // admission. The Actor turn checks the original identity in the body.
            frame.PreserveFollowedDisconnect();
            return true;
        }
        if (
            disconnect
            || matchesBinding
                && state.RecordRelocatedSessionAccepted(
                    binding.BindingToken,
                    tail.SourceSessionSequence
                )
        )
        {
            if (matchesBinding)
                frame.BindSessionIngress(binding, tail.SourceSessionSequence);
            return true;
        }

        var errorKind = matchesBinding
            ? ZLinkFrameworkErrorKind.InvalidOperation
            : ZLinkFrameworkErrorKind.Unavailable;
        if (frame.DirectReply is { } reply)
        {
            var error = new ZLinkFrameworkException(
                errorKind,
                matchesBinding
                    ? $"Actor '{frame.Actor.ActorId}' session relay sequence is stale."
                    : $"Actor '{frame.Actor.ActorId}' session relay authority identity is stale."
            );
            if (runtime.Flow.DispatchErrorsEnabled)
                runtime.Flow.TraceDispatchError(
                    new ZLinkDispatchFailure(
                        ZLinkDispatchErrorSurface.StreamSession,
                        ZLinkDispatchMessageKind.Request,
                        ZLinkDispatchErrorReason.StaleTarget,
                        ZLinkDispatchErrorAction.ReplyError,
                        frame.Header.Name,
                        ActorId: frame.Actor.ActorId,
                        SourceRid: frame.SourceNodeRid.ToHex(),
                        CorrelationId: frame.Header.CorrelationId,
                        Exception: error,
                        StreamSessionId: frame.SourceSessionRid.ToHex()
                    )
                );
            using var message = Message.From(
                ZLinkActorReply.FromError(error).ToFrame(frame.Header)
            );
            _ = reply([message]);
        }
        else if (runtime.Flow.Enabled(ZLinkMessageFlowOutcome.Dropped))
            runtime.Flow.Trace(
                new ZLinkMessageFlowEvent(
                    ZLinkMessageFlowOutcome.Dropped,
                    ZLinkDispatchErrorSurface.StreamSession,
                    ZLinkDispatchMessageKind.Send,
                    frame.Header.Name,
                    CorrelationId: frame.Header.CorrelationId,
                    SourceRid: frame.SourceNodeRid.ToHex(),
                    ActorId: frame.Actor.ActorId,
                    Result: ZLinkMessageFlowResult.Dropped,
                    Reason: ZLinkMessageFlowReason.StaleTarget
                )
                {
                    StreamSessionId = frame.SourceSessionRid.ToHex(),
                    Detail = matchesBinding ? null : errorKind.ToString(),
                    ErrorType = matchesBinding ? null : nameof(ZLinkFrameworkException),
                    ErrorMessage = matchesBinding
                        ? null
                        : $"Actor '{frame.Actor.ActorId}' session relay authority identity is stale.",
                }
            );
        return false;
    }

    public static ZLinkSpotActorFrameBatch CaptureMovingFrames(
        ZLinkApplicationJobOrigin origin,
        ZLinkFrameworkRuntime runtime,
        string receiverMeshName,
        IReadOnlyList<ZLinkBackendActorPart> parts,
        IDisposable? payloadOwner = null
    )
    {
        var dispatchable = new List<ZLinkSpotActorFrame>(parts.Count / 2);
        var index = 0;
        while (index < parts.Count)
        {
            var headerPart = parts[index++];
            if (
                !ZLinkSpotActorFrameReader.TryRead(
                    origin,
                    parts,
                    ref index,
                    headerPart,
                    runtime.Flow.CaptureEnabled,
                    out var frame
                )
            )
            {
                continue;
            }
            // An unaccepted frame is not captured; the inbound pipeline ends it Unavailable.
            if (
                !frame.RouteContext.IsDisconnectNotification
                && ZLinkRequestSourceFenceResolver.LacksRecordedSource(runtime, frame.RequestSource)
            )
            {
                dispatchable.Add(frame);
                continue;
            }
            try
            {
                var state = runtime.GetOrCreateActorState(frame.Actor.ActorId);
                if (!AcceptBoundSessionFrame(runtime, state, frame))
                {
                    frame.Dispose();
                    continue;
                }
                frame.AcceptedState = state;
                ZLinkActorHandoffIngressStateSnapshot ingress;
                try
                {
                    ingress = state.Handoff.ProjectArrivalIngress(
                        state.NativeActorRef,
                        frame,
                        (runtime, receiverMeshName),
                        static (ctx, fr) =>
                            ZLinkActorInboundPipeline.EnsureRelocationReplyRoute(
                                ctx.runtime,
                                ctx.receiverMeshName,
                                fr
                            )
                    );
                }
                catch (ZLinkActorHandoffRejectedException)
                    when (frame.Header.Kind == ZlinkStreamMessageKind.Request)
                {
                    // Like Full, leave the request with the batch. The dispatch turn owns
                    // its moving terminal if capture is still sealed.
                    dispatchable.Add(frame);
                    continue;
                }
                var capture = ingress.Capture;
                try
                {
                    if (
                        ZLinkActorMessageFollowDispatcher.TryFollow(
                            runtime,
                            state,
                            ingress.Route,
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
                        )
                    )
                    {
                        frame.Dispose();
                        continue;
                    }
                }
                catch (ZLinkFrameworkException exception)
                    when (exception.Kind == ZLinkFrameworkErrorKind.Unavailable)
                {
                    // A Message Follow resolution is projected before capture
                    // so a valid relay is never backlogged. If validation
                    // rejects that route, preserve the previous pump-order
                    // fallback capture before the detached dispatch batch.
                    if (ingress.Route.Route == ZLinkActorFrameRoute.MessageFollow)
                        capture = state.Handoff.TryCapture(
                            frame,
                            (runtime, receiverMeshName),
                            static (ctx, fr) =>
                                ZLinkActorInboundPipeline.EnsureRelocationReplyRoute(
                                    ctx.runtime,
                                    ctx.receiverMeshName,
                                    fr
                                )
                        );
                }

                // Capture here, in pump-event order: the dispatch batches run
                // detached and concurrently, so capturing inside the pipeline
                // would race sibling frames and break the backlog's arrival
                // sequence (spec 23 §10.2).
                if (capture == ZLinkActorHandoffCaptureResult.Captured)
                {
                    // TryCapture copied the payload into the durable handoff
                    // aggregate. The raw Message no longer owns any bytes for
                    // this child frame; the returned batch still owns the
                    // physical record envelope until all sibling frames finish.
                    frame.Dispose();
                    continue;
                }

                dispatchable.Add(frame);
            }
            catch
            {
                try
                {
                    frame.Dispose();
                    foreach (var dispatchableFrame in dispatchable)
                        dispatchableFrame.Dispose();
                    for (; index < parts.Count; index++)
                        parts[index].Message.Dispose();
                }
                finally
                {
                    // No batch was returned, so this method remains the
                    // physical record payload owner on the abort path.
                    payloadOwner?.Dispose();
                }
                throw;
            }
        }

        return new ZLinkSpotActorFrameBatch(dispatchable, payloadOwner: payloadOwner);
    }
}
