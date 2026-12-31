using Microsoft.Extensions.Logging;
using Systems.Zlink.Framework.Runtime.Protocol;
using Zlink.Framework.Runtime.Backend.DotNet.Mappings;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Identifiers;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Host;

internal sealed class ZLinkActorBoundSessionCoordinator
{
    private readonly ZLinkActorBoundSessionRegistry _boundSessions;
    internal readonly ZLinkSessionActorBindingTable _sessionBindings;
    private readonly ZLinkRemoteRelayFrameAssembler _remoteFrames;
    private readonly ZLinkBoundedRemoteRequestAdmission _remoteRequestAdmission = new();
    private readonly Dictionary<RemoteRequestKey, PendingRemoteRequest> _pendingRemoteRequests =
        new();
    private readonly ZLinkStateLane _lane = new();
    private readonly Func<string, ZLinkActorRuntimeState> _getState;
    private readonly Func<IZLinkBackendSpotNode?> _getNode;
    private readonly Func<string, IZLinkBackendSpotNode?> _getNodeForMesh;
    private readonly ZLinkFrameworkRegistration _registration;
    private readonly Func<CancellationToken> _getShutdownToken;
    private readonly Func<CancellationToken>? _getShutdownStartedToken;
    private readonly ZLinkMessageFlowTracer? _flow;
    private bool _applicationEpochOpen = true;
    private long _bindingGeneration;

    public ZLinkActorBoundSessionCoordinator(
        Func<string, ZLinkActorRuntimeState> getState,
        Func<IZLinkBackendSpotNode?> getNode,
        Func<string, IZLinkBackendSpotNode?> getNodeForMesh,
        ZLinkFrameworkRegistration registration,
        Func<CancellationToken> getShutdownToken,
        Func<CancellationToken>? getShutdownStartedToken = null,
        ILoggerFactory? loggerFactory = null,
        ZLinkTelemetrySubmission? telemetrySubmission = null,
        ZLinkMessageFlowTracer? flow = null
    )
    {
        _getState = getState;
        _getNode = getNode;
        _getNodeForMesh = getNodeForMesh;
        _registration = registration;
        _getShutdownToken = getShutdownToken;
        _getShutdownStartedToken = getShutdownStartedToken;
        _flow = flow;
        _sessionBindings = new ZLinkSessionActorBindingTable(
            registration.DefaultRequestTimeout + registration.DefaultRequestTimeout,
            registration.Locations.SessionRelocationSealTimeoutAtStartup,
            registration.TimeProvider,
            logger: loggerFactory?.CreateLogger<ZLinkSessionActorBindingTable>(),
            telemetrySubmission: telemetrySubmission
        );
        _boundSessions = new ZLinkActorBoundSessionRegistry(UnbindActorSession);
        _remoteFrames = new ZLinkRemoteRelayFrameAssembler(
            registration.DefaultRequestTimeout,
            getShutdownToken,
            registration.TimeProvider
        );
    }

    /// <summary>Set by the runtime after construction: submits a push for a
    /// session bound on another node as boundSessionSend(36) to its Session
    /// owner as (actorId, session, frame, unreliableChannel); a null channel is
    /// the reliable path (04-session/02-session-actor-binding §5).</summary>
    public Func<
        string,
        ZLinkActorBoundSession,
        byte[],
        byte?,
        bool
    >? RemoteBoundSessionPush { get; set; }

    public Func<
        string,
        ZLinkActorBoundSession,
        byte[],
        byte?,
        CancellationToken,
        ValueTask<ZLinkOneWaySubmitResult>
    >? RemoteBoundSessionPushAsync { get; set; }

    /// <summary>Set by the runtime after construction: relays a session frame
    /// to a bound actor that migrated to another node as (actorRef,
    /// sessionNodeRid, sessionRid, headerBytes, bodyBytes).</summary>
    public Func<
        string?,
        ZLinkBackendActorRef,
        ulong,
        ulong,
        ulong,
        RoutingId,
        RoutingId,
        ZLinkBackendActorRouteContext,
        ulong,
        ZLinkServiceWireCodec.RequestSourceFence?,
        ReadOnlyMemory<byte>,
        byte[],
        byte[],
        CancellationToken,
        ValueTask
    >? RemoteFrameRelayAsync { get; set; }

    public enum RemotePushDelivery
    {
        Delivered,
        Backpressured,
        NoBinding,
        WrongSession,
    }

    // 04-session/02-session-actor-binding §5 and §8.1: transport already authenticated
    // the peer; the Session owner admits the push by binding identity only, and the
    // same binding lane that serves a local push submits it (kind 6 when the record
    // carries a channel).
    internal async ValueTask AdmitBoundSessionSendAsync(
        RoutingId sourceNodeRid,
        Pb.BoundSessionSend record,
        byte[] frame
    )
    {
        var actorId = record.Actor.ActorId;
        Task<ZLinkSessionOutboundAdmission>? queuedAdmission = null;
        await _lane
            .RunAsync(() =>
            {
                queuedAdmission = _sessionBindings
                    .AdmitBoundSessionPushAsync(
                        new ZLinkSessionPushIdentity(
                            actorId,
                            record.Actor.ActorObjectGeneration,
                            record.ExpectedBindingGeneration
                        ),
                        frame,
                        record.HasChannel ? checked((byte)record.Channel) : null,
                        sourceNodeRid
                    )
                    .AsTask();
            })
            .ConfigureAwait(false);
        var admission = await queuedAdmission!.ConfigureAwait(false);
        TraceRejectedSessionPush(actorId, sourceNodeRid, admission);
        ZLinkFrameworkDebugLog.SpotDiscovery(
            $"session_push_admission actor={actorId} result={admission.Kind} source_node={sourceNodeRid}"
        );
    }

    // §5: both push paths report the Session owner's rejection once. SessionRid
    // identifies the matched session, so a stale push that matched none omits it.
    internal void TraceRejectedSessionPush(
        string actorId,
        RoutingId? sourceNodeRid,
        ZLinkSessionOutboundAdmission admission
    )
    {
        if (
            _flow is not { DispatchErrorsEnabled: true }
            || (
                admission.Kind == ZLinkSessionOutboundAdmissionKind.Immediate
                && admission.Failure is null
            )
        )
            return;

        _flow.TraceDispatchError(
            new ZLinkDispatchFailure(
                ZLinkDispatchErrorSurface.StreamSession,
                ZLinkDispatchMessageKind.Send,
                admission.Failure is { } failure
                    ? ZLinkDispatchErrorReporter.ReasonFrom(failure)
                    : ZLinkDispatchErrorReason.StaleTarget,
                ZLinkDispatchErrorAction.Drop,
                null,
                ActorId: actorId,
                SourceRid: sourceNodeRid?.ToHex(),
                Exception: admission.Failure,
                StreamSessionId: admission.SessionRid?.ToHex()
            )
        );
    }

    private static RemotePushDelivery MapOutboundDelivery(ZLinkSessionOutboundDelivery? delivery) =>
        delivery switch
        {
            ZLinkSessionOutboundDelivery.Delivered => RemotePushDelivery.Delivered,
            ZLinkSessionOutboundDelivery.Backpressured => RemotePushDelivery.Backpressured,
            _ => RemotePushDelivery.WrongSession,
        };

    public (bool Claimed, RemoteReplyClaim? Claim) TryClaimRemoteSessionReply(
        string actorId,
        ulong requestId,
        uint flags,
        string replyCapability,
        RoutingId sourceNodeRid,
        RoutingId responderNodeRid
    )
    {
        PendingRemoteRequest? pending = null;
        RemoteRequestKey pendingKey = default;
        var actorRequestMatch = false;
        var capabilityMatch = false;
        Task<ZLinkSessionActorBindingTable.ReplyEgressReservation?>? reservation = null;
        var claimed = RunState(() =>
        {
            pending = null;
            foreach (var entry in _pendingRemoteRequests)
            {
                if (
                    !string.Equals(entry.Key.ActorId, actorId, StringComparison.Ordinal)
                    || entry.Key.RequestId != requestId
                )
                    continue;
                actorRequestMatch = true;
                if (
                    !string.Equals(
                        entry.Value.ReplyCapability,
                        replyCapability,
                        StringComparison.Ordinal
                    )
                )
                    continue;
                capabilityMatch = true;
                pendingKey = entry.Key;
                pending = entry.Value;
                break;
            }
            var claimed = pending?.Claimed ?? false;
            var flagsMatch = flags == ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind;
            var responderMatch = sourceNodeRid == responderNodeRid;
            var objectMatch =
                pending is not null
                && pending.Binding.ObjectGeneration == pendingKey.ObjectGeneration;
            var bindingMatch =
                pending is not null
                && string.Equals(
                    pending.Binding.BindingToken,
                    pendingKey.BindingToken,
                    StringComparison.Ordinal
                );
            if (
                pending is null
                || claimed
                || !flagsMatch
                || !responderMatch
                || !objectMatch
                || !bindingMatch
            )
            {
                Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"remote_session_reply_claim_refused actor={actorId} request_id={requestId} pending_count={_pendingRemoteRequests.Count} actor_request_match={actorRequestMatch} capability_match={capabilityMatch} claimed={claimed} flags={flags} flags_match={flagsMatch} source_node={sourceNodeRid} responder_node={responderNodeRid} responder_match={responderMatch} object_match={objectMatch} binding_match={bindingMatch} capability={replyCapability}"
                );
                return (
                    Claimed: false,
                    Pending: (PendingRemoteRequest?)null,
                    Key: default(RemoteRequestKey)
                );
            }

            // Validation and ownership transfer are one atomic step. Keep the
            // claimed entry indexed until terminal cleanup so request-id reuse
            // cannot overtake the reply that owns the completion.
            pending.Claimed = true;
            reservation = pending.ReplyReservation;
            return (Claimed: true, Pending: pending, Key: pendingKey);
        });
        if (!claimed.Claimed)
            return (false, null);
        pending = claimed.Pending!;
        pendingKey = claimed.Key;

        Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
            $"remote_session_reply_claimed actor={actorId} request_id={requestId} object={pendingKey.ObjectGeneration} binding={pendingKey.BindingToken}"
        );

        return (
            true,
            new RemoteReplyClaim(
                frame =>
                    DeliverClaimedRemoteSessionReply(actorId, pending.Binding, frame, reservation),
                () => CompleteRemoteSessionRequest(pendingKey, pending, allowClaimed: true)
            )
        );
    }

    private async Task ReserveRemoteSessionReplyAsync(PendingRemoteRequest pending)
    {
        var reservation = await _lane
            .RunAsync(() =>
            {
                // A duplicate can finish while the first relay still retries STREAM admission.
                pending.RelayCount++;
                return pending.ReplyReservation ??= _sessionBindings
                    .ReserveReplyAsync(pending.Binding.ActorRef.ActorId, pending.Binding)
                    .AsTask();
            })
            .ConfigureAwait(false);
        await reservation.ConfigureAwait(false);
    }

    private void ReleaseRemoteSessionReply(PendingRemoteRequest pending)
    {
        RunState(() =>
        {
            if (--pending.RelayCount != 0)
                return;
            var reservation = pending.ReplyReservation!;
            pending.ReplyReservation = null;
            _ = reservation.ContinueWith(
                static ready => ready.Result?.Release(),
                CancellationToken.None,
                TaskContinuationOptions.OnlyOnRanToCompletion
                    | TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default
            );
        });
    }

    private async ValueTask<RemotePushDelivery> DeliverClaimedRemoteSessionReply(
        string actorId,
        ZLinkSessionBindingEntry expected,
        byte[] frame,
        Task<ZLinkSessionActorBindingTable.ReplyEgressReservation?>? reservationTask
    )
    {
        if (reservationTask is not null)
        {
            try
            {
                var reservation = await reservationTask.ConfigureAwait(false);
                if (reservation is not null)
                {
                    var reserved = await reservation.DeliverAsync(frame).ConfigureAwait(false);
                    return reserved.Kind switch
                    {
                        ZLinkSessionOutboundAdmissionKind.Immediate => MapOutboundDelivery(
                            reserved.Delivery
                        ),
                        ZLinkSessionOutboundAdmissionKind.NoBinding => RemotePushDelivery.NoBinding,
                        _ => RemotePushDelivery.WrongSession,
                    };
                }
            }
            catch (ZLinkFrameworkException failure)
                when (failure.Kind
                        is ZLinkFrameworkErrorKind.Unavailable
                            or ZLinkFrameworkErrorKind.ShuttingDown
                )
            {
                return RemotePushDelivery.WrongSession;
            }
        }
        var admission = await _sessionBindings
            .DeliverReplyAsync(actorId, expected, frame)
            .ConfigureAwait(false);
        return admission.Kind switch
        {
            ZLinkSessionOutboundAdmissionKind.Immediate => MapOutboundDelivery(admission.Delivery),
            ZLinkSessionOutboundAdmissionKind.NoBinding => RemotePushDelivery.NoBinding,
            _ => RemotePushDelivery.WrongSession,
        };
    }

    public ulong NextBindingGeneration() =>
        checked((ulong)Interlocked.Increment(ref _bindingGeneration));

    public ZLinkSessionBindingEntry[] BindSessionActor(
        string actorId,
        ZLinkSessionContext context,
        string bindingToken,
        ZLinkSessionActor actorRef,
        ulong bindingGeneration,
        ZLinkSessionBindingRoute route,
        ulong sessionOwnerNodeGeneration,
        RoutingId sessionOwnerNodeRid = default,
        string sessionOwnerId = "",
        ulong sessionOwnerLeaseGeneration = 0,
        Action<IReadOnlyList<ZLinkSessionBindingEntry>>? preparePublish = null,
        Action<ZLinkSessionBindingEntry, IReadOnlyList<ZLinkSessionBindingEntry>>? afterPublish =
            null
    )
    {
        var actorKey = ZLinkActorId.FromBoundary(actorId, nameof(actorId));
        var replaced = AwaitStateLane(
            _sessionBindings.BindAsync(
                actorKey,
                context,
                bindingToken,
                actorRef,
                bindingGeneration,
                route,
                sessionOwnerNodeGeneration,
                sessionOwnerNodeRid,
                sessionOwnerId,
                sessionOwnerLeaseGeneration,
                preparePublish,
                afterPublish
            )
        );
        CompleteReplacedBindingRequests(actorId, replaced);
        return replaced;
    }

    private void CompleteReplacedBindingRequests(
        string actorId,
        IReadOnlyList<ZLinkSessionBindingEntry> replaced
    )
    {
        if (replaced.Count == 0)
            return;

        List<PendingRemoteRequest>? stale = null;
        RunState(() =>
        {
            var keys = _pendingRemoteRequests
                .Where(entry =>
                    string.Equals(entry.Key.ActorId, actorId, StringComparison.Ordinal)
                    && replaced.Any(binding => SameBindingIdentity(entry.Value.Binding, binding))
                )
                .Select(static entry => entry.Key)
                .ToArray();
            foreach (var key in keys)
            {
                var pending = _pendingRemoteRequests[key];
                _pendingRemoteRequests.Remove(key);
                _remoteRequestAdmission.Release(
                    ZLinkSessionBindingKey.FromBoundary(actorId, pending.Binding.BindingToken)
                );
                (stale ??= []).Add(pending);
            }
        });

        if (stale is null)
            return;
        foreach (var pending in stale)
            pending.Dispose();
    }

    private static bool SameBindingIdentity(
        ZLinkSessionBindingEntry left,
        ZLinkSessionBindingEntry right
    ) =>
        string.Equals(left.BindingToken, right.BindingToken, StringComparison.Ordinal)
        && left.BindingGeneration == right.BindingGeneration
        && left.ObjectGeneration == right.ObjectGeneration
        && left.SessionOwnerNodeGeneration == right.SessionOwnerNodeGeneration;

    public ValueTask<ZLinkSessionFrameAcceptance> AcceptSessionFrameAsync(
        string actorId,
        string bindingToken
    ) => _sessionBindings.AcceptAsync(actorId, bindingToken);

    internal ValueTask<ZLinkSessionOneWayAcceptance> AcceptOneWaySessionFrameAsync(
        string actorId,
        string bindingToken,
        Func<ulong, ZLinkHeldSessionRelay> createHeld
    ) => _sessionBindings.AcceptOneWayAsync(actorId, bindingToken, createHeld);

    public ValueTask<bool> WaitForSessionRouteAvailableAsync(
        string actorId,
        string bindingToken,
        CancellationToken cancellationToken
    ) => _sessionBindings.WaitForRouteAvailableAsync(actorId, bindingToken, cancellationToken);

    public ZLinkSessionRouteCommitResult CommitSessionRoute(ZLinkSessionRouteCommit request) =>
        AwaitStateLane(_sessionBindings.CommitRouteAsync(request));

    public ValueTask<ZLinkSessionRouteSealResult> SealSessionRouteAsync(
        ZLinkSessionRouteSeal request,
        CancellationToken cancellationToken
    ) => _sessionBindings.SealRouteAsync(request, cancellationToken);

    internal async ValueTask<ZLinkServiceWireCodec.SessionRelocationSealedRecord?> SealCanonicalSessionRouteAsync(
        ZLinkServiceWireCodec.SessionRelocationSealRecord request,
        CancellationToken cancellationToken,
        Action? onSealInstalled = null
    )
    {
        Task<ZLinkServiceWireCodec.SessionRelocationSealedRecord?>? seal = null;
        await _lane
            .RunAsync(() =>
            {
                seal = _sessionBindings
                    .SealCanonicalRouteAsync(request, cancellationToken, onSealInstalled)
                    .AsTask();
            })
            .ConfigureAwait(false);
        return await seal!.ConfigureAwait(false);
    }

    internal bool RouteCanonicalSession(
        ZLinkServiceWireCodec.SessionRelocationRouteRecord request,
        ZLinkSessionRelocationAuthenticatedRoute authenticatedRoute
    )
    {
        RunState(RequireOpenApplicationEpoch);
        return AwaitStateLane(_sessionBindings.RouteCanonicalAsync(request, authenticatedRoute));
    }

    internal async ValueTask RouteCanonicalSessionAsync(
        ZLinkServiceWireCodec.SessionRelocationRouteRecord request,
        ZLinkSessionRelocationAuthenticatedRoute authenticatedCandidate,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        RunState(RequireOpenApplicationEpoch);
        _ = await _sessionBindings
            .RouteCanonicalAsync(request, authenticatedCandidate)
            .ConfigureAwait(false);
    }

    private void RequireOpenApplicationEpoch()
    {
        if (!_applicationEpochOpen)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "Session route application generation is resetting.",
                ZLinkRetryAdvice.RetryAfterBackoff
            );
    }

    public ValueTask CompleteAcceptedSessionFrameAsync(string actorId, string bindingToken) =>
        _sessionBindings.CompleteAcceptedAsync(actorId, bindingToken);

    public string TrackRemoteSessionRequest(string actorId, ulong requestId, string bindingToken)
    {
        var binding = AwaitStateLane(_sessionBindings.GetBindingAsync(actorId, bindingToken));
        if (binding is null)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                $"Actor '{actorId}' session binding changed before request tracking.",
                ZLinkRetryAdvice.RetryAfterBackoff
            );
        var pending = new PendingRemoteRequest(
            binding,
            Guid.NewGuid().ToString("N"),
            new CancellationTokenSource()
        );
        var key = new RemoteRequestKey(
            actorId,
            binding.ObjectGeneration,
            binding.BindingToken,
            requestId
        );
        var admissionKey = ZLinkSessionBindingKey.FromBoundary(actorId, bindingToken);
        RunState(() =>
        {
            if (!_remoteRequestAdmission.TryAcquire(admissionKey))
            {
                pending.Dispose();
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Rejected,
                    $"Actor '{actorId}' remote session request capacity is exhausted.",
                    ZLinkRetryAdvice.RetryAfterBackoff
                );
            }
            if (!_pendingRemoteRequests.TryAdd(key, pending))
            {
                _remoteRequestAdmission.Release(admissionKey);
                pending.Dispose();
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.ProtocolError,
                    $"Actor '{actorId}' remote session request '{requestId}' is already pending."
                );
            }
        });
        Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
            $"remote_session_request_tracked actor={actorId} request_id={requestId} object={binding.ObjectGeneration} binding={binding.BindingToken} capability={pending.ReplyCapability}"
        );
        _ = ExpireRemoteSessionRequestAsync(key, pending);
        return pending.ReplyCapability;
    }

    internal (
        CancellationToken Lifetime,
        Func<Task>? Reserve,
        Action? Release
    ) BoundRequestCallbacks(
        string actorId,
        ulong requestId,
        string capability,
        uint flags,
        RoutingId responder
    )
    {
        // Resolve the capability once at submission. The wire operation then holds the
        // exact request even when its id is reused by another binding.
        var pending = RunState(() =>
        {
            foreach (var (key, request) in _pendingRemoteRequests)
                if (
                    key.ActorId == actorId
                    && key.RequestId == requestId
                    && request.ReplyCapability == capability
                )
                    return request;
            return (PendingRemoteRequest?)null;
        });
        if (pending is null)
            return (new CancellationToken(canceled: true), null, null);
        if (flags != ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind || responder.IsEmpty)
            return (pending.Lifetime, null, null);
        return (
            pending.Lifetime,
            () => ReserveRemoteSessionReplyAsync(pending),
            () => ReleaseRemoteSessionReply(pending)
        );
    }

    public void CompleteRemoteSessionRequest(
        string actorId,
        ulong objectGeneration,
        string bindingToken,
        ulong requestId
    ) =>
        CompleteRemoteSessionRequest(
            new RemoteRequestKey(actorId, objectGeneration, bindingToken, requestId),
            expected: null,
            allowClaimed: true
        );

    private void CompleteRemoteSessionRequest(
        RemoteRequestKey key,
        PendingRemoteRequest? expected,
        bool allowClaimed
    )
    {
        PendingRemoteRequest? removed = null;
        RunState(() =>
        {
            if (
                !_pendingRemoteRequests.TryGetValue(key, out var pending)
                || (expected is not null && !ReferenceEquals(pending, expected))
                || (!allowClaimed && pending.Claimed)
            )
                return;
            _pendingRemoteRequests.Remove(key);
            _remoteRequestAdmission.Release(
                ZLinkSessionBindingKey.FromBoundary(key.ActorId, pending.Binding.BindingToken)
            );
            removed = pending;
        });
        if (removed is not null)
        {
            removed.Dispose();
            AwaitStateLane(
                _sessionBindings.CompleteAcceptedAsync(key.ActorId, removed.Binding.BindingToken)
            );
        }
    }

    private async Task ExpireRemoteSessionRequestAsync(
        RemoteRequestKey key,
        PendingRemoteRequest pending
    )
    {
        try
        {
            await Task.Delay(
                    _registration.DefaultRequestTimeout,
                    _registration.TimeProvider,
                    pending.Lifetime
                )
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) { }
        CompleteRemoteSessionRequest(key, pending, allowClaimed: false);
    }

    public bool AbortSessionRouteSeal(ZLinkSessionRouteSeal request) =>
        AwaitStateLane(_sessionBindings.AbortRouteSealAsync(request));

    public bool UnsealCommittedSessionRoute(ZLinkSessionRouteCommit request) =>
        AwaitStateLane(_sessionBindings.UnsealCommittedRouteAsync(request));

    public ZLinkSessionBindingEntry? GetSessionBinding(string actorId, string bindingToken) =>
        AwaitStateLane(GetSessionBindingAsync(actorId, bindingToken));

    public ValueTask<ZLinkSessionBindingEntry?> GetSessionBindingAsync(
        string actorId,
        string bindingToken
    ) => _sessionBindings.GetBindingAsync(actorId, bindingToken);

    public ValueTask<ZLinkSessionBindingRoute?> GetSessionRouteAsync(ZLinkSessionActor actorRef) =>
        _sessionBindings.GetRouteAsync(actorRef);

    public ZLinkSessionBindingEntry? GetSessionBindingForSession(
        string actorId,
        ZLinkSessionContext context
    ) => AwaitStateLane(_sessionBindings.GetEntryForSessionAsync(actorId, context));

    internal ZLinkSessionBindingEntry? GetExactRetiredSessionBinding(
        ZLinkActorId actorId,
        RoutingId sessionOwnerNodeRid,
        RoutingId sessionRid,
        ulong sessionOwnerNodeGeneration,
        string sessionOwnerId,
        ulong sessionOwnerLeaseGeneration,
        ulong bindingGeneration
    ) =>
        AwaitStateLane(
            _sessionBindings.GetExactRetiredBindingAsync(
                actorId,
                sessionOwnerNodeRid,
                sessionRid,
                sessionOwnerNodeGeneration,
                sessionOwnerId,
                sessionOwnerLeaseGeneration,
                bindingGeneration
            )
        );

    internal Task SubmitStreamReplyAsync(
        ZLinkSessionContext context,
        ZlinkStreamHeader header,
        Func<ZlinkStreamHeader, Task> submit
    ) => _sessionBindings.SubmitStreamReplyAsync(context, header, submit);

    public IReadOnlyCollection<IZLinkSessionActor> SnapshotSessionActors(
        ZLinkSessionContext context
    ) => AwaitStateLane(_sessionBindings.SnapshotActorsAsync(context));

    public ZLinkSessionActor? FindSessionActor(ZLinkSessionContext context, string actorId) =>
        AwaitStateLane(_sessionBindings.FindActorAsync(context, actorId));

    public void UnbindSessionActor(
        string actorId,
        ZLinkSessionContext context,
        string bindingToken
    ) =>
        ZLinkUnawaitedSubmit.Observe(
            UnbindSessionActorAsync(actorId, context, bindingToken),
            "actor unbound",
            context.Runtime.ErrorSink
        );

    internal ValueTask UnbindSessionActorAsync(
        string actorId,
        ZLinkSessionContext context,
        string bindingToken
    )
    {
        var removed = AwaitStateLane(_sessionBindings.UnbindAsync(actorId, context, bindingToken));
        return removed is not null && context.SessionRuntime?.IsTransportTerminating != true
            ? context.SendActorUnboundAsync(removed.ActorRef.Slot)
            : ValueTask.CompletedTask;
    }

    public ZLinkSessionContext? GetSessionActorContext(string actorId, string bindingToken) =>
        AwaitStateLane(GetSessionActorContextAsync(actorId, bindingToken));

    public ValueTask<ZLinkSessionContext?> GetSessionActorContextAsync(
        string actorId,
        string bindingToken
    ) => _sessionBindings.GetContextAsync(actorId, bindingToken);

    public ZLinkActorBoundSession? BindActorSession(
        string actorId,
        RoutingId? sessionNodeRid,
        RoutingId sessionRid,
        string bindingToken,
        ulong bindingGeneration = 1,
        ulong objectGeneration = 0,
        ulong authorityOwnerGeneration = 0,
        string meshName = "",
        ulong targetNodeGeneration = 1,
        ulong ownerLeaseGeneration = 0,
        ulong sessionOwnerNodeGeneration = 1,
        ulong acceptedHighWater = 0,
        string sessionOwnerId = "",
        ulong sessionOwnerLeaseGeneration = 0
    )
    {
        //  Recorded at bind time and read again when a relocation seals the
        //  route; printing both ends shows if they disagree.
        Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
            $"bind_session actor={actorId} session_node={sessionNodeRid} session_rid={sessionRid}"
        );
        var previous = _getState(actorId)
            .BindSession(
                sessionNodeRid,
                sessionRid,
                bindingToken,
                bindingGeneration,
                objectGeneration,
                authorityOwnerGeneration,
                ZLinkMeshName.FromBoundary(meshName, nameof(meshName)),
                targetNodeGeneration,
                ownerLeaseGeneration,
                sessionOwnerNodeGeneration,
                acceptedHighWater,
                sessionOwnerId,
                sessionOwnerLeaseGeneration
            );
        _boundSessions.Register(actorId, sessionRid, bindingToken);
        return previous;
    }

    public ZLinkActorSessionBindingTransition ReplaceActorSessionBinding(
        string actorId,
        RoutingId? sessionNodeRid,
        RoutingId sessionRid,
        string bindingToken,
        ulong bindingGeneration,
        ulong objectGeneration,
        ulong authorityOwnerGeneration,
        string meshName,
        ulong targetNodeGeneration,
        ulong ownerLeaseGeneration,
        ulong sessionOwnerNodeGeneration,
        ulong acceptedHighWater,
        string sessionOwnerId = "",
        ulong sessionOwnerLeaseGeneration = 0,
        Action<ZLinkActorRuntimeState>? acceptAuthority = null,
        Action? beforePublish = null
    )
    {
        var transition = _getState(actorId)
            .ReplaceSessionBinding(
                sessionNodeRid,
                sessionRid,
                bindingToken,
                bindingGeneration,
                objectGeneration,
                authorityOwnerGeneration,
                ZLinkMeshName.FromBoundary(meshName, nameof(meshName)),
                targetNodeGeneration,
                ownerLeaseGeneration,
                sessionOwnerNodeGeneration,
                acceptedHighWater,
                sessionOwnerId,
                sessionOwnerLeaseGeneration,
                acceptAuthority,
                beforePublish
            );
        _boundSessions.Register(
            actorId,
            transition.Replacement.SessionRid,
            transition.Replacement.BindingToken
        );
        return transition;
    }

    public void TombstoneSessionActorBinding(
        string actorId,
        RoutingId sessionRid,
        string bindingToken,
        ulong bindingGeneration,
        ulong sessionOwnerNodeGeneration,
        ZLinkSessionBindingRoute actorRoute
    )
    {
        AwaitStateLane(
            _sessionBindings.TombstoneAsync(
                actorId,
                sessionRid,
                bindingToken,
                bindingGeneration,
                sessionOwnerNodeGeneration,
                actorRoute
            )
        );
    }

    public void UnbindActorSession(string actorId, string bindingToken)
    {
        _getState(actorId).UnbindSession(bindingToken);
        _boundSessions.Unregister(actorId, bindingToken);
    }

    public void RetireMigratedActorSession(string actorId, string bindingToken)
    {
        // The source actor no longer owns disconnect cleanup after a move, but
        // it must retain the exact binding fence while Message Follow can
        // forward delayed frames to the target actor.
        _boundSessions.Unregister(actorId, bindingToken);
    }

    public void TombstoneActorSession(
        string actorId,
        ZLinkActorBoundSession expected,
        Action<ZLinkActorRuntimeState>? acceptAuthority = null,
        Action? reply = null
    )
    {
        _getState(actorId).TombstoneSession(expected, acceptAuthority, reply);
        _boundSessions.Unregister(actorId, expected.BindingToken);
    }

    public void RemoveActorSessionBinding(string actorId, string bindingToken)
    {
        if (GetSessionActorContext(actorId, bindingToken) is { } context)
            UnbindSessionActor(actorId, context, bindingToken);
        UnbindActorSession(actorId, bindingToken);
    }

    public void CleanupActorSessionsForSession(RoutingId sessionRid) =>
        _boundSessions.Cleanup(sessionRid);

    public bool TryGetActorBoundSession(string actorId, out ZLinkActorBoundSession session) =>
        _getState(actorId).TryGetBoundSession(out session);

    internal void StopSessionEgress(ZLinkSessionContext context) =>
        _sessionBindings.StopSessionEgress(context);

    internal ValueTask FailPendingSessionEgressAsync() => _sessionBindings.FailPendingEgressAsync();

    public void ResetGeneration()
    {
        RunState(() => _applicationEpochOpen = false);

        var pending = RunState(() =>
        {
            var captured = _pendingRemoteRequests.Values.ToArray();
            _pendingRemoteRequests.Clear();
            _remoteRequestAdmission.Clear();
            return captured;
        });
        foreach (var request in pending)
        {
            request.Dispose();
            AwaitStateLane(
                _sessionBindings.CompleteAcceptedAsync(
                    request.Binding.ActorRef.ActorId,
                    request.Binding.BindingToken
                )
            );
        }
        AwaitStateLane(_sessionBindings.ResetGenerationAsync());
        _boundSessions.Clear();
        AwaitStateLane(_remoteFrames.ClearAsync());
        Interlocked.Exchange(ref _bindingGeneration, 0);
        RunState(() =>
        {
            _applicationEpochOpen = true;
        });
    }

    private sealed class PendingRemoteRequest(
        ZLinkSessionBindingEntry binding,
        string replyCapability,
        CancellationTokenSource cancellation
    ) : IDisposable
    {
        internal ZLinkSessionBindingEntry Binding { get; } = binding;
        internal string ReplyCapability { get; } = replyCapability;
        internal CancellationToken Lifetime { get; } = cancellation.Token;
        internal bool Claimed { get; set; }
        internal int RelayCount { get; set; }
        internal Task<ZLinkSessionActorBindingTable.ReplyEgressReservation?>? ReplyReservation { get; set; }

        public void Dispose()
        {
            cancellation.Cancel();
            cancellation.Dispose();
        }
    }

    private readonly record struct RemoteRequestKey(
        string ActorId,
        ulong ObjectGeneration,
        string BindingToken,
        ulong RequestId
    );

    internal sealed class RemoteReplyClaim(
        Func<byte[], ValueTask<RemotePushDelivery>> deliver,
        Action completePending
    ) : IDisposable
    {
        private int _completed;

        internal ValueTask<RemotePushDelivery> DeliverAsync(byte[] frame) => deliver(frame);

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _completed, 1) == 0)
                completePending();
        }
    }

    public async ValueTask<ZLinkOneWaySubmitResult> SendIfBoundToAsync(
        string actorId,
        string expectedBindingToken,
        IReadOnlyList<Message> parts,
        CancellationToken cancellationToken,
        byte? unreliableChannel = null,
        bool selectedLocalBinding = false
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        var state = _getState(actorId);
        if (
            state.ResolveBoundSessionPush(close: false).Route is { } session
            && string.Equals(session.BindingToken, expectedBindingToken, StringComparison.Ordinal)
        )
        {
            Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
                $"bound_session_send_async actor={actorId} session_node={session.SessionNodeRid} session_rid={session.SessionRid} binding={session.BindingToken} binding_gen={session.BindingGeneration} parts={parts.Count}"
            );
            // The remote source enqueues on the mesh's ordered send path. A local
            // binding lookup would introduce an unrelated await before that enqueue.
            if (
                RemoteBoundSessionPushAsync is { } relay
                && GetRemoteBoundSessionSource(session) is not null
            )
                return await relay(
                        actorId,
                        session,
                        ConcatParts(parts),
                        unreliableChannel,
                        cancellationToken
                    )
                    .ConfigureAwait(false);

            var admission = new ZLinkSessionOutboundAdmission(
                ZLinkSessionOutboundAdmissionKind.NoBinding
            );
            if (parts.Count == 1)
            {
                admission = await _sessionBindings
                    .AdmitOutboundAsync(
                        OutboundTenure(actorId, session),
                        ConcatParts(parts),
                        unreliableChannel
                    )
                    .ConfigureAwait(false);
                if (admission.Kind == ZLinkSessionOutboundAdmissionKind.Immediate)
                {
                    var status = admission.Delivery switch
                    {
                        ZLinkSessionOutboundDelivery.Delivered => ZLinkOneWaySubmitStatus.Submitted,
                        ZLinkSessionOutboundDelivery.Backpressured =>
                            ZLinkOneWaySubmitStatus.Backpressured,
                        _ => ZLinkOneWaySubmitStatus.RouteNotConnected,
                    };
                    return new ZLinkOneWaySubmitResult(status);
                }
            }
            else if (
                await _sessionBindings
                    .GetContextAsync(OutboundTenure(actorId, session))
                    .ConfigureAwait(false)
                is not null
            )
                throw new InvalidOperationException(
                    "A local actor bound-session send requires one encoded stream frame."
                );

            // A reliable native send can still use its Core binding when
            // the Framework binding table has no entry. Core checks its generation.
            if (
                !selectedLocalBinding
                && admission.Kind == ZLinkSessionOutboundAdmissionKind.NoBinding
                && ZLinkActorBoundSessionBindingToken.IsNative(session.BindingToken)
                && _getNodeForMesh(session.MeshName.Value) is { } node
            )
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (unreliableChannel.HasValue)
                    throw Error(
                        ZLinkFrameworkErrorKind.InvalidOperation,
                        "A native Actor bound-session send does not support unreliable delivery.",
                        ZLinkRetryAdvice.DoNotRetry
                    );
                if (state.NativeActorRef is { } nativeActorRef)
                {
                    var submitted = await SendNativeBoundSessionAsync(
                            node,
                            nativeActorRef,
                            session.BindingGeneration,
                            parts,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                    // Native NotFound can also mean the selected target route was lost.
                    if (submitted.Status != ZLinkOneWaySubmitStatus.TargetNotFound)
                        return submitted;
                }
            }

            TraceRejectedSessionPush(actorId, session.SessionNodeRid, admission);
        }

        cancellationToken.ThrowIfCancellationRequested();
        return new ZLinkOneWaySubmitResult(
            state.BoundSessionPushFailure() == ZLinkFrameworkErrorKind.NotFound
                ? ZLinkOneWaySubmitStatus.TargetNotFound
                : ZLinkOneWaySubmitStatus.RouteNotConnected
        );
    }

    private static async ValueTask<ZLinkOneWaySubmitResult> SendNativeBoundSessionAsync(
        IZLinkBackendSpotNode node,
        ZLinkBackendActorRef actor,
        ulong expectedBindingGeneration,
        IReadOnlyList<Message> parts,
        CancellationToken cancellationToken
    )
    {
        try
        {
            await node.SendActorBoundSessionAsync(
                    actor,
                    expectedBindingGeneration,
                    parts,
                    cancellationToken
                )
                .ConfigureAwait(false);
            return new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Submitted);
        }
        catch (ZlinkSubmitException failure)
        {
            return ZLinkSubmitFailureMapper.ToOneWayResult(failure, "Actor bound-session send");
        }
        catch (ObjectDisposedException)
        {
            return new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Shutdown);
        }
    }

    public bool ReplyNoBind(
        ZLinkBackendActorRef actor,
        RoutingId sourceNodeRid,
        RoutingId sourceSessionRid,
        ulong requestId,
        uint flags,
        IReadOnlyList<Message> parts
    ) =>
        RequireNode("Actor no-bind reply requires a router-capable SpotNode.")
            .ReplyActorNoBind(actor, sourceNodeRid, sourceSessionRid, requestId, flags, parts);

    public async ValueTask<bool> ForwardPartAsync(
        ZLinkBackendActorRef actorRef,
        RoutingId sourceNodeRid,
        RoutingId sourceSessionRid,
        Message message,
        bool hasMore,
        string? meshName = null,
        IZLinkBackendSpotNode? selectedNode = null,
        ulong targetNodeGeneration = 0,
        ulong authorityOwnerGeneration = 0,
        ulong ownerLeaseGeneration = 0,
        ZLinkBackendActorRouteContext routeContext = default,
        ulong sourceNodeGeneration = 0,
        ZLinkServiceWireCodec.RequestSourceFence? requestSource = null,
        ReadOnlyMemory<byte> applicationMetadata = default,
        CancellationToken cancellationToken = default
    )
    {
        var routeNode = selectedNode ?? _getNode();
        // Trace the selected route; remote actor forwarding completes only
        // after the relay operation is admitted.
        Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
            $"forward_part actor={actorRef.ActorId} target_node={actorRef.NodeRid} local_node={Diagnostics.ZLinkFrameworkDebugLog.OrAbsent(routeNode?.RoutingId)} has_relay={RemoteFrameRelayAsync is not null} has_more={hasMore}"
        );

        // A bound actor that migrated to another node cannot be reached
        // through the local bound-session send; buffer the parts and relay
        // the frame to the actor's owner node, which dispatches it through
        // its actor pipeline (replies come back on the push relay).
        if (
            RemoteFrameRelayAsync is { } frameRelay
            && !actorRef.NodeRid.IsEmpty
            && routeNode is { } frameLocalNode
            && !actorRef.NodeRid.Equals(frameLocalNode.RoutingId)
        )
        {
            // Preserve the accepted frame's physical Session through Message
            // Follow. Native frames without handoff metadata use their Actor
            // owner's bound-session route.
            if (!routeContext.IsDirectRoute && sourceSessionRid.IsEmpty)
            {
                if (
                    ZLinkActorBoundSessionHandoffMetadata.TryDecode(
                        applicationMetadata.Span,
                        out var forwardedBinding
                    )
                )
                {
                    sourceSessionRid = forwardedBinding.SessionRid;
                }
                else if (_getState(actorRef.ActorId).TryGetBoundSession(out var forwardSession))
                {
                    sourceSessionRid = forwardSession.SessionRid;
                    if (sourceNodeRid.IsEmpty && forwardSession.SessionNodeRid is { } forwardNode)
                        sourceNodeRid = forwardNode;
                }
            }

            var frameKey = RelayFrameKey(
                routeKind: 1,
                actorRef,
                bindingIdentity: string.Empty,
                sourceNodeRid,
                sourceNodeGeneration,
                sourceSessionRid,
                requestSource,
                routeContext
            );
            var assembled = await _remoteFrames
                .TryAppendAsync(frameKey, message.ToArray(), hasMore)
                .ConfigureAwait(false);
            if (!assembled.Accepted)
                return false;
            var completed = assembled.Completed;
            if (completed is null)
                return true;

            if (completed.Parts.Count < 2)
            {
                await _remoteFrames.RejectAsync(completed).ConfigureAwait(false);
                return false;
            }
            var header = completed.Parts[0];
            var frameBody = ConcatParts(completed.Parts, 1);
            try
            {
                await frameRelay(
                        meshName,
                        actorRef,
                        targetNodeGeneration,
                        authorityOwnerGeneration,
                        ownerLeaseGeneration,
                        sourceNodeRid,
                        sourceSessionRid,
                        routeContext,
                        sourceNodeGeneration,
                        requestSource,
                        applicationMetadata,
                        header,
                        frameBody,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }
            catch
            {
                await _remoteFrames.RejectAsync(completed).ConfigureAwait(false);
                throw;
            }
            await _remoteFrames.CommitAsync(completed).ConfigureAwait(false);
            return true;
        }

        // A session on another node cannot be reached through the local
        // bound-session send; buffer the parts and relay the coalesced frame
        // to the session's node instead.
        if (
            RemoteBoundSessionPush is { } relay
            && !sourceNodeRid.IsEmpty
            && routeNode is { } localNode
            && !sourceNodeRid.Equals(localNode.RoutingId)
        )
        {
            if (!_getState(actorRef.ActorId).TryGetBoundSession(out var session))
                return false;
            var frameKey = RelayFrameKey(
                routeKind: 2,
                actorRef,
                session.BindingToken,
                sourceNodeRid,
                sourceNodeGeneration,
                sourceSessionRid,
                requestSource,
                routeContext
            );
            var assembled = await _remoteFrames
                .TryAppendAsync(frameKey, message.ToArray(), hasMore)
                .ConfigureAwait(false);
            if (!assembled.Accepted)
                return false;
            var completed = assembled.Completed;
            if (completed is null)
                return true;
            var frame = ConcatParts(completed.Parts, 0);
            if (!relay(actorRef.ActorId, session, frame, null))
            {
                await _remoteFrames.RejectAsync(completed).ConfigureAwait(false);
                return false;
            }
            await _remoteFrames.CommitAsync(completed).ConfigureAwait(false);
            return true;
        }

        return (
            routeNode
            ?? throw Error(
                ZLinkFrameworkErrorKind.NotFound,
                "Actor session forward requires a router-capable SpotNode.",
                ZLinkRetryAdvice.DoNotRetry
            )
        ).ForwardActorBoundSessionPart(actorRef, sourceNodeRid, sourceSessionRid, message, hasMore);
    }

    private IZLinkBackendSpotNode? GetRemoteBoundSessionSource(ZLinkActorBoundSession session) =>
        session.SessionNodeRid is { IsEmpty: false } sessionNodeRid
        && _getNodeForMesh(session.MeshName.Value) is { } localNode
        && sessionNodeRid != localNode.RoutingId
            ? localNode
            : null;

    // 04-session/02-session-actor-binding §3 item 3: the source sends by
    // binding identity only; owner lifecycle fields are not send conditions.
    private static ZLinkSessionOutboundTenure OutboundTenure(
        string actorId,
        ZLinkActorBoundSession session
    ) =>
        new(
            actorId,
            session.ObjectGeneration,
            session.BindingGeneration,
            session.SessionOwnerNodeGeneration,
            session.SessionRid
        );

    private static byte[] ConcatParts(IReadOnlyList<Message> parts)
    {
        if (parts.Count == 1)
            return parts[0].ToArray();
        var buffers = new byte[parts.Count][];
        var total = 0;
        for (var i = 0; i < parts.Count; i++)
        {
            buffers[i] = parts[i].ToArray();
            total += buffers[i].Length;
        }

        var frame = new byte[total];
        var offset = 0;
        foreach (var buffer in buffers)
        {
            buffer.CopyTo(frame, offset);
            offset += buffer.Length;
        }

        return frame;
    }

    private static byte[] ConcatParts(IReadOnlyList<byte[]> parts, int start)
    {
        var total = 0;
        for (var i = start; i < parts.Count; i++)
            total = checked(total + parts[i].Length);
        var frame = new byte[total];
        var offset = 0;
        for (var i = start; i < parts.Count; i++)
        {
            parts[i].CopyTo(frame, offset);
            offset += parts[i].Length;
        }
        return frame;
    }

    private static ZLinkRemoteRelayFrameKey RelayFrameKey(
        byte routeKind,
        ZLinkBackendActorRef actor,
        string bindingIdentity,
        RoutingId sourceNodeRid,
        ulong sourceNodeGeneration,
        RoutingId sourceSessionRid,
        ZLinkServiceWireCodec.RequestSourceFence? requestSource,
        ZLinkBackendActorRouteContext route
    ) =>
        new(
            routeKind,
            actor.ActorId,
            actor.Generation,
            bindingIdentity,
            sourceNodeRid.IsEmpty ? string.Empty : sourceNodeRid.ToHex(),
            sourceNodeGeneration,
            sourceSessionRid.IsEmpty ? string.Empty : sourceSessionRid.ToHex(),
            requestSource?.OwnerId ?? string.Empty,
            requestSource?.LeaseGeneration ?? 0,
            requestSource is { } source ? source.NodeRid.ToHex() : string.Empty,
            requestSource?.NodeGeneration ?? 0,
            route.OperationId.High,
            route.OperationId.Low,
            route.ReplyRequestId,
            route.TargetNodeGeneration,
            route.AuthorityOwnerGeneration,
            route.OwnerLeaseGeneration
        );

    public async ValueTask NotifyDisconnectedAsync(
        ZLinkSessionBindingEntry binding,
        IZLinkBackendSpotNode node,
        ZLinkServiceWireCodec.RequestSourceFence localRequestSource,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        var actorRef = binding.Route.Ref.ToBackend();
        if (binding.Context.RoutingId is not { } sourceSessionRid)
        {
            node.CloseActorBoundSession(
                actorRef,
                _registration.DefaultRequestTimeout,
                cancellationToken
            );
            return;
        }
        var sourceNodeRid = node.RoutingId;
        var isRemote =
            actorRef.NodeRid != sourceNodeRid
            || binding.TargetNodeGeneration != localRequestSource.NodeGeneration;
        var runtimeShutdown = _getShutdownToken();
        var shutdownStarted = isRemote
            ? (_getShutdownStartedToken?.Invoke() ?? CancellationToken.None)
            : CancellationToken.None;
        var acceptOnly = isRemote
            ? shutdownStarted.IsCancellationRequested || runtimeShutdown.IsCancellationRequested
            : runtimeShutdown.IsCancellationRequested;
        // The ordinary request's operation identity and reply capability
        // preserve its callback terminal across Actor handoff (§7, §8.3).
        // During host shutdown (§10), remote disconnect notifications keep the
        // same Request wire shape and wait only for transport acceptance. Local
        // disconnect notifications continue to wait for the local callback so
        // disconnect runs before Spot closing callbacks.
        var operationId = node.AllocateOperationId();

        var completion = acceptOnly
            ? null
            : new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        void SignalShutdown() => completion?.TrySetResult(false);
        using var runtimeShutdownRegistration = acceptOnly
            ? default
            : runtimeShutdown.Register(SignalShutdown);
        using var shutdownStartedRegistration =
            acceptOnly || !shutdownStarted.CanBeCanceled
                ? default
                : shutdownStarted.Register(SignalShutdown);
        var deadline = checked(
            (ulong)
                DateTimeOffset
                    .UtcNow.Add(_registration.DefaultRequestTimeout)
                    .ToUnixTimeMilliseconds()
        );
        var replyRoute = binding.Context.Runtime.ActorMessageFollower.PreserveDirectReply(
            sourceNodeRid,
            actorRef.ActorId,
            operationId.Low,
            deadline,
            acceptOnly
                ? static _ => SubmitResult.Ok
                : parts =>
                {
                    try
                    {
                        Zlink.Framework.Runtime.Messaging.ZLinkActorReplyDecoder.DecodeTerminal(
                            parts,
                            binding.Context.Runtime.Flow.CaptureEnabled
                        );
                        completion!.TrySetResult(true);
                    }
                    catch (Exception failure)
                    {
                        completion!.TrySetException(failure);
                    }
                    return SubmitResult.Ok;
                }
        );
        try
        {
            var header = new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Request,
                ZlinkStreamCodec.Raw,
                ZlinkStreamHeaderFlags.HasRequestSeq,
                new ZlinkStreamRequestSeq(operationId.Low),
                ZLinkRemoteActorJoinPackets.SessionDisconnectedPacketName,
                ZlinkStreamMetadata.Empty
            );
            var headerBytes = ZLinkStreamProtocolDefaults.EncodeHeader(header).ToArray();
            var bodyBytes = ZLinkActorBoundSessionRelay.EncodeSessionDisconnected(
                binding.SessionOwnerNodeRid,
                binding.SessionOwnerNodeGeneration,
                binding.BindingGeneration
            );
            //  A relayed session frame has to name the session it belongs to and
            //  the node it came from, and the relay validates that on the way out.
            //  Without it the disconnect never leaves this node.
            var routeContext = new ZLinkBackendActorRouteContext(
                operationId,
                0,
                binding.TargetNodeGeneration,
                binding.AuthorityOwnerGeneration,
                binding.OwnerLeaseGeneration,
                ReplyRequestId: operationId.Low,
                ReplyFlags: ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                ReplyCapability: replyRoute.Capability,
                DeadlineUnixMs: deadline,
                IsBoundSessionRoute: true,
                BoundSession: ZLinkServiceWireCodec.CreateActorBoundSessionTail(
                    sourceSessionRid,
                    binding.BindingGeneration,
                    // Disconnect carries the last accepted sequence rather than a new one.
                    binding.AcceptedHighWater == 0
                        ? 1
                        : binding.AcceptedHighWater
                )
            );
            Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
                $"disconnect_route_prepared actor={actorRef.ActorId} operation={operationId.High:x16}{operationId.Low:x16} target_node={actorRef.NodeRid} source_node={sourceNodeRid}"
            );
            // The ordinary relay owns both local admission and Message Follow.
            // The Session owner submits its notification once for either route.
            var relay =
                RemoteFrameRelayAsync
                ?? throw new InvalidOperationException(
                    "Actor session disconnect requires the Actor frame relay."
                );
            await relay(
                    binding.MeshName,
                    actorRef,
                    binding.TargetNodeGeneration,
                    binding.AuthorityOwnerGeneration,
                    binding.OwnerLeaseGeneration,
                    sourceNodeRid,
                    sourceSessionRid,
                    routeContext,
                    localRequestSource.NodeGeneration,
                    localRequestSource,
                    default,
                    headerBytes,
                    bodyBytes,
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (
                acceptOnly
                || shutdownStarted.IsCancellationRequested
                || runtimeShutdown.IsCancellationRequested
            )
                return;
            if (
                !await completion!
                    .Task.WaitAsync(_registration.DefaultRequestTimeout, cancellationToken)
                    .ConfigureAwait(false)
            )
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.ShuttingDown,
                    "Runtime stopped while awaiting the session disconnect callback."
                );
        }
        finally
        {
            if (completion is not null && !completion.TrySetResult(false))
                _ = completion.Task.Exception;
        }
    }

    public ValueTask CloseAsync(
        string actorId,
        ZLinkActorBoundSession session,
        CancellationToken cancellationToken
    )
    {
        var node = RequireNodeForMesh(
            session.MeshName.Value,
            "Actor bound session close requires its stored Mesh route."
        );
        if (node is not IZLinkBackendBoundSessionClose close)
            throw Error(
                ZLinkFrameworkErrorKind.Unavailable,
                "Session close transport is unavailable.",
                ZLinkRetryAdvice.DoNotRetry
            );
        var owner = session.SessionNodeRid ?? node.RoutingId;
        return close.CloseBoundSessionAsync(
            new Pb.BoundSessionClose
            {
                Correlation = node.AllocateOperationId().Low,
                ActorId = actorId,
                ActorObjectGeneration = session.ObjectGeneration,
                Session = ZLinkServiceWireCodec.ToWireRetiredSessionFence(
                    owner,
                    session.SessionOwnerNodeGeneration,
                    session.SessionOwnerId,
                    session.SessionOwnerLeaseGeneration,
                    session.SessionRid,
                    session.BindingGeneration
                ),
            },
            _registration.DefaultRequestTimeout,
            cancellationToken
        );
    }

    internal async ValueTask CloseSessionBindingAsync(
        ZLinkServiceWireCodec.RequestSourceFence? sessionOwner,
        Pb.BoundSessionClose request,
        CancellationToken cancellationToken
    )
    {
        Task? close = null;
        await _lane
            .RunAsync(() =>
            {
                close = _sessionBindings
                    .CloseCurrentAsync(sessionOwner, request, cancellationToken)
                    .AsTask();
            })
            .ConfigureAwait(false);
        await close!.ConfigureAwait(false);
    }

    public async ValueTask SendUnboundAsync(
        string actorId,
        ZLinkActorBoundSession session,
        CancellationToken cancellationToken
    )
    {
        var node = _getNodeForMesh(session.MeshName.Value);
        if (node is not IZLinkBackendBoundSessionClose close)
            return;
        var owner = session.SessionNodeRid ?? node.RoutingId;
        await close
            .SendBoundSessionUnboundAsync(
                new Pb.BoundSessionUnbound
                {
                    ActorId = actorId,
                    ActorObjectGeneration = session.ObjectGeneration,
                    Session = ZLinkServiceWireCodec.ToWireRetiredSessionFence(
                        owner,
                        session.SessionOwnerNodeGeneration,
                        session.SessionOwnerId,
                        session.SessionOwnerLeaseGeneration,
                        session.SessionRid,
                        session.BindingGeneration
                    ),
                },
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    internal async ValueTask UnbindSessionBindingAsync(
        ZLinkServiceWireCodec.RequestSourceFence? sessionOwner,
        Pb.BoundSessionUnbound request,
        CancellationToken cancellationToken
    )
    {
        Task? unbind = null;
        await _lane
            .RunAsync(() =>
            {
                unbind = _sessionBindings
                    .UnbindCurrentAsync(sessionOwner, request, cancellationToken)
                    .AsTask();
            })
            .ConfigureAwait(false);
        await unbind!.ConfigureAwait(false);
    }

    private IZLinkBackendSpotNode RequireNodeForMesh(
        string meshName,
        string message,
        ZLinkFrameworkErrorKind kind = ZLinkFrameworkErrorKind.InvalidOperation
    ) => _getNodeForMesh(meshName) ?? throw Error(kind, message, ZLinkRetryAdvice.DoNotRetry);

    private IZLinkBackendSpotNode RequireNode(
        string message,
        ZLinkFrameworkErrorKind kind = ZLinkFrameworkErrorKind.InvalidOperation
    ) => _getNode() ?? throw Error(kind, message, ZLinkRetryAdvice.DoNotRetry);

    private T RunState<T>(Func<T> operation) => AwaitStateLane(_lane.RunAsync(operation));

    private void RunState(Action operation) => AwaitStateLane(_lane.RunAsync(operation));

    private static ZLinkFrameworkException Error(
        ZLinkFrameworkErrorKind kind,
        string message,
        ZLinkRetryAdvice retryAdvice
    ) => new(kind, message, retryAdvice);
}
