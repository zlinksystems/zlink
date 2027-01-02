using Google.Protobuf;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Streams;

using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Backend.DotNet.Mappings;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;

internal sealed class ZLinkSessionActorCoordinator(
    ZLinkFrameworkRuntime runtime,
    IZLinkStream stream,
    bool actorDispatchEnabled
)
{
    private readonly ZLinkSessionActorBindingRegistry _bindings = new(runtime);
    private readonly ZLinkStateLane _actorOperationGatesLane = new();
    private readonly Dictionary<ZLinkActorId, ActorOperationGate> _actorOperationGates = [];

    public IReadOnlyCollection<IZLinkSessionActor> BoundActors => _bindings.BoundActors;

    /// <summary>
    /// The Actor owner's acknowledgement of one bind, carrying the Session owner identity it
    /// stored (Session-Actor binding §4). The runtime uses <see cref="ConfirmBindingAsync"/>.
    /// </summary>
    internal delegate ValueTask<ZLinkSessionBindingIdentity> BindingConfirmation(
        ZLinkSessionContext context,
        ActorRef actor,
        ZLinkSessionActorBindingTable.PendingBinding attempt,
        long started,
        CancellationToken cancellationToken
    );

    public ValueTask<IZLinkSessionActor> BindActorAsync(
        ZLinkSessionContext context,
        ActorRef actor,
        CancellationToken cancellationToken
    )
    {
        return BindActorSerializedAsync(context, actor, ConfirmBindingAsync, cancellationToken);
    }

    public ValueTask<IZLinkSessionActor> BindOrGetActorAsync(
        ZLinkSessionContext context,
        ActorRef actor,
        CancellationToken cancellationToken
    )
    {
        return BindActorSerializedAsync(context, actor, ConfirmBindingAsync, cancellationToken);
    }

    /// <summary>
    /// Binds through the same serialization and replacement rules with another Actor owner
    /// acknowledgement. Transport-level tests without a started runtime supply one built from a
    /// MeshNode descriptor fixture.
    /// </summary>
    internal ValueTask<IZLinkSessionActor> BindOrGetActorAsync(
        ZLinkSessionContext context,
        ActorRef actor,
        BindingConfirmation confirmation,
        CancellationToken cancellationToken
    )
    {
        return BindActorSerializedAsync(context, actor, confirmation, cancellationToken);
    }

    private async ValueTask<IZLinkSessionActor> BindActorSerializedAsync(
        ZLinkSessionContext context,
        ActorRef actor,
        BindingConfirmation confirmation,
        CancellationToken cancellationToken
    )
    {
        var started = runtime.Registration.TimeProvider.GetTimestamp();
        if (!actorDispatchEnabled)
            throw new ZLinkConfigurationException(
                "STREAM Actor dispatch requires EnableActorDispatch()."
            );
        var actorId = ZLinkActorId.FromBoundary(actor.ActorId, nameof(actor));
        var operation = await _actorOperationGatesLane
            .RunAsync(() => AcquireActorOperationGate(actorId))
            .ConfigureAwait(false);
        ActorOperationGate.Lease? lease = null;
        try
        {
            lease = await operation.AcquireAsync(cancellationToken).ConfigureAwait(false);
            return await BindActorWithinGateAsync(
                    context,
                    actor,
                    confirmation,
                    started,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        finally
        {
            lease?.Dispose();
            await _actorOperationGatesLane
                .RunAsync(() => ReleaseActorOperationGate(actorId, operation))
                .ConfigureAwait(false);
        }
    }

    private ActorOperationGate AcquireActorOperationGate(ZLinkActorId actorId)
    {
        if (!_actorOperationGates.TryGetValue(actorId, out var operation))
        {
            operation = new ActorOperationGate(runtime.ErrorSink);
            _actorOperationGates.Add(actorId, operation);
        }
        operation.Users++;
        return operation;
    }

    private void ReleaseActorOperationGate(ZLinkActorId actorId, ActorOperationGate operation)
    {
        operation.Users--;
        if (
            operation.Users == 0
            && _actorOperationGates.Remove(actorId, out var removed)
            && ReferenceEquals(removed, operation)
        )
            operation.Dispose();
    }

    private sealed class ActorOperationGate(IZLinkRuntimeFailureReporter errorSink)
    {
        private readonly ZLinkStateLane _lane = new();
        private readonly LinkedList<Waiter> _waiters = new();
        private bool _held;

        internal int Users { get; set; }

        internal async ValueTask<Lease> AcquireAsync(CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var waiter = new Waiter(cancellationToken);
            using var registration = cancellationToken.UnsafeRegister(
                static state =>
                {
                    var cancellation = ((ActorOperationGate Gate, Waiter Waiter))state!;
                    cancellation.Gate.Cancel(cancellation.Waiter);
                },
                (this, waiter)
            );
            await _lane.RunAsync(() => Enqueue(waiter)).ConfigureAwait(false);
            return await waiter.Completion.Task.ConfigureAwait(false);
        }

        internal void Dispose() => AwaitStateLane(_lane.DisposeAsync());

        private void Enqueue(Waiter waiter)
        {
            if (waiter.Completion.Task.IsCompleted)
                return;
            if (!_held)
            {
                _held = true;
                waiter.Grant(this);
                return;
            }

            waiter.Node = _waiters.AddLast(waiter);
        }

        private void Cancel(Waiter waiter)
        {
            ZLinkUnawaitedSubmit.Observe(
                _lane.RunAsync(() =>
                {
                    if (waiter.Node is { } node)
                    {
                        _waiters.Remove(node);
                        waiter.Node = null;
                    }
                    waiter.Cancel();
                    return ValueTask.CompletedTask;
                }),
                nameof(Cancel),
                errorSink
            );
        }

        private void Release()
        {
            AwaitStateLane(
                _lane.RunAsync(() =>
                {
                    while (_waiters.First is { } node)
                    {
                        var next = node.Value;
                        _waiters.RemoveFirst();
                        next.Node = null;
                        if (next.Completion.Task.IsCompleted)
                            continue;
                        next.Grant(this);
                        return;
                    }

                    _held = false;
                })
            );
        }

        internal sealed class Lease(ActorOperationGate owner) : IDisposable
        {
            private ActorOperationGate? _owner = owner;

            public void Dispose() => Interlocked.Exchange(ref _owner, null)?.Release();
        }

        private sealed class Waiter(CancellationToken cancellationToken)
        {
            internal TaskCompletionSource<Lease> Completion { get; } =
                new(TaskCreationOptions.RunContinuationsAsynchronously);
            internal LinkedListNode<Waiter>? Node { get; set; }

            internal void Grant(ActorOperationGate owner)
            {
                Completion.TrySetResult(new Lease(owner));
            }

            internal void Cancel()
            {
                Completion.TrySetCanceled(cancellationToken);
            }
        }
    }

    private async ValueTask<IZLinkSessionActor> BindActorWithinGateAsync(
        ZLinkSessionContext context,
        ActorRef actor,
        BindingConfirmation confirmation,
        long started,
        CancellationToken cancellationToken
    )
    {
        if (
            _bindings.FindActor(actor.ActorId) is { } existing
            && ActorRefsEqual(existing.Ref, actor)
        )
            return existing;

        // BindAsync replaces a previous table entry only after the new exact owner has
        // acknowledged. Until then the previous binding remains the terminal route for this
        // session.
        return await BindActorCoreAsync(context, actor, confirmation, started, cancellationToken)
            .ConfigureAwait(false);
    }

    private async ValueTask<IZLinkSessionActor> BindActorCoreAsync(
        ZLinkSessionContext context,
        ActorRef actor,
        BindingConfirmation confirmation,
        long started,
        CancellationToken cancellationToken
    )
    {
        EnsureConcreteActorRef(actor);
        var attempt = new ZLinkSessionActorBindingTable.PendingBinding(
            context,
            new(actor.ActorId, actor.ObjectGeneration, runtime.NextSessionBindingGeneration()),
            cancellationToken
        );
        try
        {
            var identity = await confirmation(context, actor, attempt, started, cancellationToken)
                .ConfigureAwait(false);
            return await _bindings
                .BindAsync(
                    context,
                    actor,
                    identity.BindingToken,
                    identity.BindingGeneration,
                    identity.AuthorityOwnerGeneration,
                    identity.MeshName.Value,
                    identity.TargetNodeGeneration,
                    identity.OwnerLeaseGeneration,
                    identity.SessionOwnerNodeGeneration,
                    identity.SessionOwnerNodeRid,
                    identity.SessionOwnerId,
                    identity.SessionOwnerLeaseGeneration,
                    cancellationToken,
                    attempt
                )
                .ConfigureAwait(false);
        }
        finally
        {
            await attempt.EndAsync().ConfigureAwait(false);
        }
    }

    internal static TimeSpan RemainingBindTimeout(
        Zlink.Framework.Runtime.Configuration.ZLinkFrameworkRegistration registration,
        long started
    ) =>
        ZLinkActorClient
            .RemainingTimeout(
                registration.DefaultRequestTimeout,
                started,
                registration.TimeProvider
            )!
            .Value;

    private async ValueTask<ZLinkSessionBindingIdentity> ConfirmBindingAsync(
        ZLinkSessionContext context,
        ActorRef actor,
        ZLinkSessionActorBindingTable.PendingBinding attempt,
        long started,
        CancellationToken cancellationToken
    )
    {
        // Session-Actor binding §4: the Session owner identity comes from its MeshNode
        // descriptor. A runtime that has not started has none, so the bind is rejected.
        if (!runtime.IsStarted)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "Session owner has no live MeshNode descriptor."
            );
        var bindingGeneration = attempt.Key.ExpectedBindingGeneration;
        if (context.RoutingId is not { } sessionRid)
            throw new InvalidOperationException(
                "Actor session binding requires a stream routing id."
            );
        var sessionNode = runtime.GetMeshNodeRuntime(actor.MeshName).Node;
        var sessionNodeRid = sessionNode.RoutingId;
        var sessionOwnerNodeGeneration = sessionNode.LifecycleGeneration;
        if (sessionOwnerNodeGeneration == 0)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                "Session owner lifecycle generation is unavailable."
            );
        // Session-Actor binding §4: this host's Session owner identity comes from its
        // own MeshNode descriptor. Without one the bind is rejected.
        var sessionOwner =
            runtime.GetMeshNodeRuntime(actor.MeshName).LocalSessionOwner
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "Session owner has no live MeshNode descriptor."
            );
        var sessionOwnerId = sessionOwner.OwnerId;
        var sessionOwnerLeaseGeneration = sessionOwner.LeaseGeneration;
        var rows = runtime.Services.GetService<ZLinkStoreLocationResolvers>();
        if (rows is null || sessionNode is not IZLinkBackendBoundSessionBind sender)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Actor '{actor.ActorId}' binding route is unavailable."
            );
        var route = await rows.ReadActorSessionBindingRowAsync(actor, cancellationToken)
            .ConfigureAwait(false);
        var request = new Pb.BoundSessionBind
        {
            Correlation = bindingGeneration,
            Actor = ZLinkServiceWireCodec.ToWireActorRouteFence(
                actor.ActorId,
                actor.ObjectGeneration,
                actor.NodeRid,
                route.OwnerNodeGeneration,
                route.AuthorityOwnerGeneration,
                checked((ulong)route.LeaseGeneration)
            ),
            SessionRid = ByteString.CopyFrom(sessionRid.ToBytes()),
            Binding = new() { Case1 = new() { BindingGeneration = bindingGeneration } },
        };
        await attempt
            .BeginAsync(
                sessionNodeRid,
                sessionOwnerNodeGeneration,
                sessionOwnerId,
                sessionOwnerLeaseGeneration
            )
            .ConfigureAwait(false);
        var accepted =
            await sender
                .BindBoundSessionAsync(
                    request,
                    RemainingBindTimeout(runtime.Registration, started),
                    cancellationToken
                )
                .ConfigureAwait(false)
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.ProtocolError,
                "Bound-session bind reply is missing its accepted identity."
            );
        // A reused generation already has an owner. Only compensate this attempt's
        // new registration if it never becomes eligible for disconnect (§7).
        if (accepted.BindingGeneration == bindingGeneration)
            attempt.OnUnpublished(async () =>
            {
                var retirement = new Pb.BoundSessionBind
                {
                    Correlation = sessionNode.AllocateOperationId().Low,
                    Actor = request.Actor.Clone(),
                    SessionRid = request.SessionRid,
                    Binding = new()
                    {
                        Case2 = new() { RetiredBindingGeneration = accepted.BindingGeneration },
                    },
                };
                retirement.Actor.ExpectedAuthorityOwnerGeneration =
                    accepted.AuthorityOwnerGeneration;
                await sender
                    .BindBoundSessionAsync(
                        retirement,
                        runtime.Registration.DefaultRequestTimeout,
                        CancellationToken.None
                    )
                    .ConfigureAwait(false);
            });
        bindingGeneration = accepted.BindingGeneration;
        var bindingToken = ZLinkActorBoundSessionBindingToken.Canonical(
            sessionNodeRid,
            sessionOwnerNodeGeneration,
            sessionOwnerId,
            sessionOwnerLeaseGeneration,
            sessionRid,
            bindingGeneration
        );
        return new ZLinkSessionBindingIdentity(
            bindingToken,
            bindingGeneration,
            ZLinkMeshName.FromBoundary(actor.MeshName, nameof(actor.MeshName)),
            route.OwnerNodeGeneration,
            checked((ulong)route.LeaseGeneration),
            accepted.AuthorityOwnerGeneration,
            sessionOwnerNodeGeneration,
            sessionNodeRid,
            sessionOwnerId,
            sessionOwnerLeaseGeneration
        );
    }

    public IZLinkSessionActor? FindActor(string actorId)
    {
        return _bindings.FindActor(actorId);
    }

    public async ValueTask RelayToActorAsync(
        IZLinkSessionActor actor,
        ZlinkStreamHeader header,
        Message payload,
        Func<ZlinkStreamHeader, ZLinkActorReply, CancellationToken, ValueTask> replyRawAsync,
        CancellationToken cancellationToken
    )
    {
        if (actor is not ZLinkSessionActor actorRef)
            throw new InvalidOperationException(
                "Actor ref was not created by this framework runtime."
            );

        if (actorRef.Context.RelayDeadlineExpired)
        {
            if (runtime.Flow.Enabled(ZLinkMessageFlowOutcome.Dropped))
            {
                var expiredFlow = ZLinkFlowContext.Current;
                runtime.Flow.Trace(
                    new ZLinkMessageFlowEvent(
                        ZLinkMessageFlowOutcome.Dropped,
                        ZLinkDispatchErrorSurface.StreamSession,
                        header.Kind == ZlinkStreamMessageKind.Request
                            ? ZLinkDispatchMessageKind.Request
                            : ZLinkDispatchMessageKind.Send,
                        header.Name,
                        CorrelationId: header.CorrelationId,
                        ActorId: actorRef.ActorId,
                        Result: ZLinkMessageFlowResult.Dropped,
                        Reason: ZLinkMessageFlowReason.StaleTarget
                    )
                    {
                        FlowId = expiredFlow?.FlowId ?? string.Empty,
                        FlowOrigin = expiredFlow?.Origin,
                        StreamSessionId = actorRef.Context.SessionId,
                    }
                );
            }
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "Session relay deadline elapsed.",
                ZLinkRetryAdvice.RetryAfterBackoff
            );
        }
        var currentContext = await runtime
            .GetSessionActorContextAsync(actorRef.ActorId, actorRef.BindingToken)
            .ConfigureAwait(false);
        var contextLive = ReferenceEquals(currentContext, actorRef.Context);
        //  This guard checks the binding token only. An Actor destroyed and
        //  recreated keeps the same token, so a stale incarnation passes here.
        if (ZLinkFrameworkDebugLog.SpotDiscoveryEnabled)
        {
            var observedRoute = await runtime
                .GetSessionActorRouteAsync(actorRef)
                .ConfigureAwait(false);
            var relayRoute = observedRoute.GetValueOrDefault();
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"session_relay_entry actor={actorRef.ActorId} context_live={contextLive} has_route={observedRoute.HasValue} route_authority_gen={relayRoute.AuthorityOwnerGeneration} route_node_gen={relayRoute.TargetNodeGeneration}"
            );
        }
        if (!contextLive)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Actor '{actorRef.ActorId}' session binding is stale.",
                ZLinkRetryAdvice.RetryAfterBackoff
            );
        var packet = ZLinkApplicationJobQueueInvocation.CurrentScope;
        var acceptedFrame = false;
        ulong acceptedHighWater = 0;
        if (header.Kind == ZlinkStreamMessageKind.Send)
        {
            var flow = runtime.Flow.CaptureEnabled ? ZLinkFlowContext.Current : null;
            var acceptance = await runtime
                .AcceptOneWaySessionActorFrameAsync(
                    actorRef.ActorId,
                    actorRef.BindingToken,
                    sequence =>
                    {
                        var body = payload.ToArray();
                        return new ZLinkHeldSessionRelay(
                            sequence,
                            async acceptedSequence =>
                            {
                                using var retained = Message.From(body);
                                if (
                                    stream is ZLinkManagedStream
                                    && !IsLocalActorRef(
                                        await actorRef.GetRouteAsync().ConfigureAwait(false)
                                    )
                                )
                                    await ForwardToRemoteActorAsync(
                                            actorRef,
                                            header,
                                            retained,
                                            null,
                                            acceptedSequence,
                                            CancellationToken.None
                                        )
                                        .ConfigureAwait(false);
                                else
                                {
                                    var actorState = await runtime
                                        .GetOrCreateActorStateAsync(actorRef.ActorId)
                                        .ConfigureAwait(false);
                                    actorState.RecordBoundSessionAccepted(actorRef.BindingToken);
                                    if (
                                        actorState.Handoff.MayBlockLocalDispatch
                                        && await TryDispatchLocalViaPipelineAsync(
                                                packet,
                                                actorRef,
                                                actorState,
                                                header,
                                                retained,
                                                acceptedSequence,
                                                completeAcceptedOnFinish: false,
                                                CancellationToken.None
                                            )
                                            .ConfigureAwait(false)
                                    )
                                        return;
                                    try
                                    {
                                        await DispatchLocalAsync(
                                                packet,
                                                actorRef,
                                                header,
                                                retained,
                                                replyRawAsync,
                                                CancellationToken.None
                                            )
                                            .ConfigureAwait(false);
                                    }
                                    catch (ZLinkFrameworkException exception)
                                        when (exception.InnerException
                                            is ZLinkActorRuntimeState.RelocationAdmissionRefusal
                                        )
                                    {
                                        if (
                                            !await TryDispatchLocalViaPipelineAsync(
                                                    packet,
                                                    actorRef,
                                                    actorState,
                                                    header,
                                                    retained,
                                                    acceptedSequence,
                                                    completeAcceptedOnFinish: false,
                                                    CancellationToken.None
                                                )
                                                .ConfigureAwait(false)
                                        )
                                            throw;
                                    }
                                }
                            },
                            reason =>
                            {
                                if (!runtime.Flow.Enabled(ZLinkMessageFlowOutcome.Dropped))
                                    return;
                                runtime.Flow.Trace(
                                    new ZLinkMessageFlowEvent(
                                        ZLinkMessageFlowOutcome.Dropped,
                                        ZLinkDispatchErrorSurface.StreamSession,
                                        ZLinkDispatchMessageKind.Send,
                                        header.Name,
                                        CorrelationId: header.CorrelationId,
                                        ActorId: actorRef.ActorId,
                                        Result: ZLinkMessageFlowResult.Dropped,
                                        Reason: reason
                                    )
                                    {
                                        FlowId = flow?.FlowId ?? string.Empty,
                                        FlowOrigin = flow?.Origin,
                                        StreamSessionId = actorRef.Context.SessionId,
                                    }
                                );
                            },
                            failure =>
                            {
                                runtime.Flow.TraceDispatchError(
                                    new ZLinkDispatchFailure(
                                        ZLinkDispatchErrorSurface.StreamSession,
                                        ZLinkDispatchMessageKind.Send,
                                        ZLinkDispatchErrorReason.HandlerException,
                                        ZLinkDispatchErrorAction.Drop,
                                        header.Name,
                                        CorrelationId: header.CorrelationId,
                                        ActorId: actorRef.ActorId,
                                        Exception: failure,
                                        FlowId: flow?.FlowId,
                                        FlowOrigin: flow?.Origin,
                                        StreamSessionId: actorRef.Context.SessionId
                                    )
                                );
                                runtime.ErrorSink.ReportRuntimeTaskException(
                                    "session-held-relay-drain",
                                    failure
                                );
                            }
                        );
                    }
                )
                .ConfigureAwait(false);
            if (!acceptance.Accepted)
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    $"Actor '{actorRef.ActorId}' session binding changed before frame admission.",
                    ZLinkRetryAdvice.RetryAfterBackoff
                );
            if (acceptance.Held)
                return;
            acceptedHighWater = acceptance.AcceptedHighWater;
            acceptedFrame = true;
        }
        else
        {
            // A relocation seal is an infrastructure boundary, not an
            // application rejection. Keep this frame in the current stream
            // operation until the session owner publishes the new route.
            var acceptance = await runtime
                .AcceptSessionActorFrameAsync(actorRef.ActorId, actorRef.BindingToken)
                .ConfigureAwait(false);
            while (!acceptance.Accepted)
            {
                if (
                    !await runtime
                        .WaitForSessionActorRouteAvailableAsync(
                            actorRef.ActorId,
                            actorRef.BindingToken,
                            cancellationToken
                        )
                        .ConfigureAwait(false)
                )
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Unavailable,
                        $"Actor '{actorRef.ActorId}' session binding changed before frame admission.",
                        ZLinkRetryAdvice.RetryAfterBackoff
                    );
                acceptance = await runtime
                    .AcceptSessionActorFrameAsync(actorRef.ActorId, actorRef.BindingToken)
                    .ConfigureAwait(false);
            }
            acceptedHighWater = acceptance.AcceptedHighWater;
            acceptedFrame = true;
        }

        try
        {
            if (stream is ZLinkManagedStream)
            {
                var route = await actorRef.GetRouteAsync().ConfigureAwait(false);
                if (!IsLocalActorRef(route))
                {
                    var requestId =
                        header.Kind == ZlinkStreamMessageKind.Request ? header.RequestSeq : null;
                    string? replyCapability = null;
                    if (requestId is { } pendingRequestId)
                    {
                        replyCapability = runtime.TrackRemoteSessionActorRequest(
                            actorRef.ActorId,
                            pendingRequestId.Value,
                            actorRef.BindingToken
                        );
                        acceptedFrame = false;
                    }
                    try
                    {
                        await ForwardToRemoteActorAsync(
                                actorRef,
                                header,
                                payload,
                                replyCapability,
                                acceptedHighWater,
                                cancellationToken
                            )
                            .ConfigureAwait(false);
                    }
                    catch
                    {
                        if (requestId is { } failedRequestId)
                            runtime.CompleteRemoteSessionActorRequest(
                                actorRef.ActorId,
                                route.Ref.ObjectGeneration,
                                actorRef.BindingToken,
                                failedRequestId.Value
                            );
                        throw;
                    }
                    return;
                }
            }

            var actorState = await runtime
                .GetOrCreateActorStateAsync(actorRef.ActorId)
                .ConfigureAwait(false);
            actorState.RecordBoundSessionAccepted(actorRef.BindingToken);
            if (header.Kind == ZlinkStreamMessageKind.Send)
            {
                if (actorState.Handoff.MayBlockLocalDispatch)
                {
                    acceptedFrame = false;
                    if (
                        await TryDispatchLocalViaPipelineAsync(
                                packet,
                                actorRef,
                                actorState,
                                header,
                                payload,
                                acceptedHighWater,
                                completeAcceptedOnFinish: true,
                                cancellationToken
                            )
                            .ConfigureAwait(false)
                    )
                        return;
                    acceptedFrame = true;
                }

                try
                {
                    await runtime
                        .SubmitActorByIdAsync(
                            actorRef.ActorId,
                            header,
                            payload,
                            cancellationToken,
                            () =>
                                runtime.CompleteAcceptedSessionActorFrame(
                                    actorRef.ActorId,
                                    actorRef.BindingToken
                                )
                        )
                        .ConfigureAwait(false);
                    acceptedFrame = false;
                    return;
                }
                catch (ZLinkFrameworkException exception)
                    when (exception.InnerException
                        is ZLinkActorRuntimeState.RelocationAdmissionRefusal
                    )
                {
                    acceptedFrame = false;
                    if (
                        await TryDispatchLocalViaPipelineAsync(
                                packet,
                                actorRef,
                                actorState,
                                header,
                                payload,
                                acceptedHighWater,
                                completeAcceptedOnFinish: true,
                                cancellationToken
                            )
                            .ConfigureAwait(false)
                    )
                        return;
                    acceptedFrame = true;
                    throw;
                }
            }

            if (actorState.Handoff.MayBlockLocalDispatch)
            {
                acceptedFrame = false;
                if (
                    await TryDispatchLocalViaPipelineAsync(
                            packet,
                            actorRef,
                            actorState,
                            header,
                            payload,
                            acceptedHighWater,
                            completeAcceptedOnFinish: true,
                            cancellationToken
                        )
                        .ConfigureAwait(false)
                )
                    return;
                acceptedFrame = true;
            }

            try
            {
                await DispatchLocalAsync(
                        packet,
                        actorRef,
                        header,
                        payload,
                        replyRawAsync,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }
            catch (ZLinkFrameworkException exception)
                when (exception.InnerException is ZLinkActorRuntimeState.RelocationAdmissionRefusal)
            {
                acceptedFrame = false;
                if (
                    !await TryDispatchLocalViaPipelineAsync(
                            packet,
                            actorRef,
                            actorState,
                            header,
                            payload,
                            acceptedHighWater,
                            completeAcceptedOnFinish: true,
                            cancellationToken
                        )
                        .ConfigureAwait(false)
                )
                {
                    acceptedFrame = true;
                    throw;
                }
            }
        }
        finally
        {
            if (acceptedFrame)
                await runtime
                    .CompleteAcceptedSessionActorFrameAsync(actorRef.ActorId, actorRef.BindingToken)
                    .ConfigureAwait(false);
        }
    }

    // Session frame for an actor hosted on another node: relayed to the
    // actor's owner node on the actor-frame plane (spec 31 §6). The relay
    // carries this session's identity, so the target binds the remote route
    // and replies/pushes travel back on the push relay.
    private async ValueTask ForwardToRemoteActorAsync(
        ZLinkSessionActor actorRef,
        ZlinkStreamHeader header,
        Message payload,
        string? replyCapability,
        ulong acceptedHighWater,
        CancellationToken cancellationToken
    )
    {
        if (actorRef.Context.RoutingId is not { } sessionRid)
            throw new InvalidOperationException(
                "Actor session relay requires a stream routing id."
            );
        var route = await actorRef.GetRouteAsync().ConfigureAwait(false);
        var sessionNode = runtime.GetMeshNodeRuntime(route.MeshName.Value);
        var sessionNodeRid = sessionNode.Node.RoutingId;
        // EncodeHeader returns a freshly allocated buffer; Message.From accepts
        // the memory directly, so copying it into another array is waste.
        var headerBytes = ZLinkStreamProtocolDefaults.EncodeHeader(header);
        var bodyBytes = payload.ToArray();
        var target = route.Ref.ToBackend();
        var operationId = sessionNode.Node.AllocateOperationId();
        if (
            !runtime.TryGetSessionActorBinding(
                actorRef.ActorId,
                actorRef.BindingToken,
                out var sessionBinding
            )
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                $"Actor '{actorRef.ActorId}' session binding changed before relay.",
                ZLinkRetryAdvice.RetryAfterBackoff
            );
        var replyRoute = new ZLinkBackendActorRouteContext(
            OperationId: operationId,
            MessageFollowHopCount: 0,
            TargetNodeGeneration: route.TargetNodeGeneration,
            AuthorityOwnerGeneration: route.AuthorityOwnerGeneration,
            OwnerLeaseGeneration: route.OwnerLeaseGeneration,
            ReplyRequestId: header.Kind == ZlinkStreamMessageKind.Request
            && header.RequestSeq is { } requestSeq
                ? requestSeq.Value
                : 0,
            ReplyFlags: header.Kind == ZlinkStreamMessageKind.Request
                ? ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind
                : 0,
            ReplyCapability: replyCapability,
            DeadlineUnixMs: header.Kind == ZlinkStreamMessageKind.Request
                ? checked(
                    (ulong)
                        DateTimeOffset
                            .UtcNow.Add(runtime.Registration.DefaultRequestTimeout)
                            .ToUnixTimeMilliseconds()
                )
                : 0,
            IsBoundSessionRoute: true,
            BoundSession: ZLinkServiceWireCodec.CreateActorBoundSessionTail(
                sessionRid,
                sessionBinding.BindingGeneration,
                acceptedHighWater
            )
        );
        var source = sessionNode.LocalRequestSource;
        using var terminal = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken,
            runtime.ShutdownToken
        );
        try
        {
            await runtime
                .RelayRemoteActorFrameAsync(
                    route.MeshName.Value,
                    target,
                    route.TargetNodeGeneration,
                    route.AuthorityOwnerGeneration,
                    route.OwnerLeaseGeneration,
                    sessionNodeRid,
                    sessionRid,
                    replyRoute,
                    source.NodeGeneration,
                    source,
                    default,
                    headerBytes.ToArray(),
                    bodyBytes,
                    terminal.Token
                )
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (runtime.ShutdownToken.IsCancellationRequested)
        {
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.ShuttingDown,
                "Remote actor session relay was interrupted by runtime shutdown."
            );
        }
    }

    private bool IsLocalActorRef(ZLinkSessionBindingRoute route)
    {
        if (!runtime.IsStarted)
            return true;
        var local = runtime.GetMeshNodeRuntime(route.MeshName.Value).Node;
        return route.Ref.NodeRid == local.RoutingId
            && route.TargetNodeGeneration == local.LifecycleGeneration;
    }

    public ValueTask NotifyActorDisconnectedAsync(
        IZLinkSessionActor actor,
        CancellationToken cancellationToken
    )
    {
        if (actor is not ZLinkSessionActor actorRef)
            throw new InvalidOperationException(
                "Actor ref was not created by this framework runtime."
            );

        var found = runtime.TryGetSessionActorBinding(
            actorRef.ActorId,
            actorRef.BindingToken,
            out var binding
        );
        if (!found || binding.Context.RoutingId is null)
        {
            //  Returning quietly here is indistinguishable from a disconnect
            //  that was delivered, so name the condition that skipped it.
            return ValueTask.CompletedTask;
        }
        return runtime.NotifyActorDisconnectedAsync(binding, cancellationToken);
    }

    public ValueTask CleanupAsync(
        ZLinkSessionContext context,
        CancellationToken cancellationToken,
        TimeSpan? remaining = null
    )
    {
        return _bindings.CleanupAsync(context, cancellationToken, remaining);
    }

    private async ValueTask<bool> TryDispatchLocalViaPipelineAsync(
        ZLinkApplicationJobQueueInvocation.Scope? packet,
        ZLinkSessionActor actorRef,
        ZLinkActorRuntimeState actorState,
        ZlinkStreamHeader header,
        Message payload,
        ulong acceptedHighWater,
        bool completeAcceptedOnFinish,
        CancellationToken cancellationToken
    )
    {
        if (stream is not ZLinkManagedStream managedStream)
            return false;
        if (actorRef.Context.RoutingId is not { } sessionRid)
            return false;
        var acceptedSessionCompletion = completeAcceptedOnFinish
            ? new ZLinkAcceptedSessionFrameCompletion(() =>
                runtime.CompleteAcceptedSessionActorFrame(actorRef.ActorId, actorRef.BindingToken)
            )
            : null;
        var handedToFrame = false;
        try
        {
            var route = await actorRef.GetRouteAsync().ConfigureAwait(false);
            if (
                !runtime.TryGetSessionActorBinding(
                    actorRef.ActorId,
                    actorRef.BindingToken,
                    out var sessionBinding
                )
            )
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.InvalidOperation,
                    $"Actor '{actorRef.ActorId}' session binding changed before relay.",
                    ZLinkRetryAdvice.RetryAfterBackoff
                );
            var sessionNode = runtime.GetMeshNodeRuntime(route.MeshName.Value);
            var source = sessionNode.LocalRequestSource;
            var target = route.Ref.ToBackend();
            var operationId = sessionNode.Node.AllocateOperationId();
            var requestId =
                header.Kind == ZlinkStreamMessageKind.Request && header.RequestSeq is { } requestSeq
                    ? requestSeq.Value
                    : 0;
            var flags = requestId != 0 ? ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind : 0u;
            Func<IReadOnlyList<Message>, SubmitResult>? directReply =
                requestId != 0
                    ? messages =>
                    {
                        if (messages.Count != 0)
                            managedStream.WriteObservedRaw(
                                messages[0].Copy(),
                                "stream-actor-direct-reply"
                            );
                        return SubmitResult.Ok;
                    }
                    : null;
            var routeContext = new ZLinkBackendActorRouteContext(
                OperationId: operationId,
                MessageFollowHopCount: 0,
                TargetNodeGeneration: route.TargetNodeGeneration,
                AuthorityOwnerGeneration: route.AuthorityOwnerGeneration,
                OwnerLeaseGeneration: route.OwnerLeaseGeneration,
                ReplyRequestId: requestId,
                ReplyFlags: flags,
                ReplyCapability: null,
                IsBoundSessionRoute: true,
                BoundSession: null
            );
            var metadata = ZLinkActorBoundSessionHandoffMetadata.Encode(
                new(
                    target.ActorId,
                    target.Generation,
                    sessionRid,
                    actorRef.BindingToken,
                    sessionBinding.BindingGeneration,
                    acceptedHighWater
                )
            );
            using var job = packet?.EnterRelay();
            var frame = new ZLinkSpotActorFrame(
                ZLinkApplicationJobOrigin.Local,
                target,
                target,
                source.NodeRid,
                sessionRid,
                requestId,
                flags,
                routeContext,
                header,
                payload.Copy(),
                source.NodeGeneration,
                source,
                directReply,
                applicationMetadata: metadata,
                acceptedSessionCompletion: acceptedSessionCompletion
            )
            {
                AcceptedState = actorState,
            };
            handedToFrame = true;
            var pipeline = new ZLinkActorInboundPipeline(
                runtime,
                new ZLinkEntrySpotActorInboundEndpoint(runtime),
                route.MeshName.Value
            );
            await pipeline
                .DispatchAsync(new ZLinkSpotActorFrameBatch([frame]), cancellationToken)
                .ConfigureAwait(false);
            return true;
        }
        catch
        {
            if (!handedToFrame)
                acceptedSessionCompletion?.Complete();
            throw;
        }
    }

    // The packet's invocation has returned its permit, and a held relay runs after it
    // ended. The relay to an Actor on this host counts a job of its own.
    private async ValueTask DispatchLocalAsync(
        ZLinkApplicationJobQueueInvocation.Scope? packet,
        ZLinkSessionActor actorRef,
        ZlinkStreamHeader header,
        Message payload,
        Func<ZlinkStreamHeader, ZLinkActorReply, CancellationToken, ValueTask> replyRawAsync,
        CancellationToken cancellationToken
    )
    {
        using var job = packet?.EnterRelay();
        using var actorPayload = payload.Copy();
        // Only genuine requests take the reply path (a relayed Send can
        // carry a request seq from stream-level bookkeeping).
        if (header.Kind == ZlinkStreamMessageKind.Request && header.RequestSeq is not null)
        {
            var boundSessionScope = ZLinkBoundSessionDispatchScope.Enter(actorRef.ActorId);
            try
            {
                Task? replySubmission = null;
                await runtime
                    .SubmitActorForReplyAsync(
                        actorRef.ActorId,
                        header,
                        actorPayload,
                        cancellationToken,
                        reply =>
                            replySubmission = replyRawAsync(header, reply, cancellationToken)
                                .AsTask()
                    )
                    .ConfigureAwait(false);
                await (
                    replySubmission
                    ?? throw new InvalidOperationException(
                        "Actor reply was not registered before turn completion."
                    )
                ).ConfigureAwait(false);
            }
            finally
            {
                await boundSessionScope.DisposeAsync(cancellationToken).ConfigureAwait(false);
            }
            return;
        }

        await runtime
            .SubmitActorByIdAsync(
                actorRef.ActorId,
                header,
                actorPayload,
                cancellationToken,
                releaseIngress: null
            )
            .ConfigureAwait(false);
    }

    private static bool ActorRefsEqual(ActorRef left, ActorRef right)
    {
        return left.ActorId == right.ActorId
            && left.NodeRid == right.NodeRid
            && left.ObjectGeneration == right.ObjectGeneration
            && string.Equals(left.MeshName, right.MeshName, StringComparison.Ordinal);
    }

    private static void EnsureConcreteActorRef(ActorRef actor)
    {
        if (actor.NodeRid.IsEmpty || actor.ObjectGeneration == 0)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                "Actor ref requires a target SpotNode routing id and concrete actor generation.",
                ZLinkRetryAdvice.DoNotRetry
            );
    }
}

internal readonly record struct ZLinkSessionBindingIdentity(
    string BindingToken,
    ulong BindingGeneration,
    ZLinkMeshName MeshName,
    ulong TargetNodeGeneration,
    ulong OwnerLeaseGeneration,
    ulong AuthorityOwnerGeneration,
    ulong SessionOwnerNodeGeneration,
    RoutingId SessionOwnerNodeRid = default,
    string SessionOwnerId = "",
    ulong SessionOwnerLeaseGeneration = 0
);
