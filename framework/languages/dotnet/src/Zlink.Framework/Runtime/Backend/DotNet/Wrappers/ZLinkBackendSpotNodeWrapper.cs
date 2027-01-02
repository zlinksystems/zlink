using Zlink.Framework.Runtime.Backend.DotNet.Mappings;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Spots;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Backend.DotNet.Wrappers;

// RouteMesh 10.0.0 MeshNode-backed implementation of the framework SpotNode seam.
// The SpotNode callback surface is bridged onto IMeshNode by allocating the
// reply correlation and registering its waiter before managed submit. The node
// dispatch pump resolves that waiter, and pull dispatch replaces the per-spot
// receiver loops.
internal sealed class ZLinkBackendSpotNodeWrapper
    : IZLinkBackendSpotNode,
        IZLinkBackendRelocationReplyRelay,
        IZLinkBackendCanonicalRelocation,
        IZLinkBackendSessionRelocationBarrier,
        IZLinkBackendAuthorityObserver,
        IZLinkBackendRequestSourceFenceObserver,
        IZLinkBackendLocalActorAuthorityReader,
        IZLinkBackendCanonicalActorJoin,
        IZLinkBackendActorMessageFollowIngress,
        IZLinkBackendMessageFollowNotifications,
        IZLinkBackendBoundSessionReplacementNotifications,
        IZLinkBackendBoundSessionClose,
        IZLinkBackendBoundSessionSend,
        IZLinkBackendBoundSessionBind
{
    private readonly ZLinkManagedMeshNode _node;
    private readonly ZLinkMeshCompletionTable _completions;
    private readonly ZLinkMeshDispatchPump _pump;
    private readonly ActorMessageFollowIngressAdapter _messageFollowIngress;
    private readonly ZLinkSpotSubscriptionTracker _subscriptions = new();
    private readonly ZLinkStateLane _lane = new();
    private readonly Dictionary<ZLinkBackendActorRef, List<Message>> _forwardBuffers = new();
    private IZLinkBackendSpot? _entrySpot;

    // First registered mesh channel; spot wrappers publish/subscribe on it
    // (Spot logical multicast uses the router plane).
    private bool _bound;
    private bool _started;
    private Task? _disposeTask;

    public ZLinkBackendSpotNodeWrapper(
        ZLinkManagedMeshNode node,
        ZLinkApplicationJobQueue? applicationJobQueue = null
    )
    {
        _node = node;
        _completions = node.Completions;
        _pump = new ZLinkMeshDispatchPump(node, _completions, applicationJobQueue);
        _node.SetCompletionHandlerCore((record, parts) => _completions.TryComplete(record, parts));
        _messageFollowIngress = new ActorMessageFollowIngressAdapter(_pump);
        _node.SetActorMessageFollowIngressTarget(_messageFollowIngress);
    }

    public void SetBoundSessionBindHandler(
        Func<
            RoutingId,
            ulong,
            Pb.BoundSessionBind,
            Action<RequestResult, uint, string?>,
            CancellationToken,
            ValueTask
        > handler
    ) => _node.SetBoundSessionBindHandler(handler);

    public ValueTask<Pb.RequestSpecificTail.Types.Case3?> BindBoundSessionAsync(
        Pb.BoundSessionBind request,
        TimeSpan timeout,
        CancellationToken cancellationToken
    ) => _node.BindBoundSessionAsync(request, timeout, cancellationToken);

    public void SetBoundSessionCloseHandler(
        Func<Pb.BoundSessionClose, CancellationToken, ValueTask> handler
    ) => _node.SetBoundSessionCloseHandler(handler);

    public ValueTask CloseBoundSessionAsync(
        Pb.BoundSessionClose request,
        TimeSpan timeout,
        CancellationToken cancellationToken
    ) => _node.CloseBoundSessionAsync(request, timeout, cancellationToken);

    public void SetBoundSessionUnboundHandler(
        Func<Pb.BoundSessionUnbound, CancellationToken, ValueTask> handler
    ) => _node.SetBoundSessionUnboundHandler(handler);

    public ValueTask SendBoundSessionUnboundAsync(
        Pb.BoundSessionUnbound request,
        CancellationToken cancellationToken
    ) => _node.SendBoundSessionUnboundAsync(request, cancellationToken);

    public void SetBoundSessionSendHandler(
        Func<RoutingId, Pb.BoundSessionSend, byte[], ValueTask> handler
    ) => _node.SetBoundSessionSendHandler(handler);

    public SubmitResult SendBoundSession(
        RoutingId sessionNodeRid,
        Pb.BoundSessionSend record,
        byte[] frame,
        CancellationToken cancellationToken,
        RoutingId sessionRid
    ) => _node.SendBoundSession(sessionNodeRid, record, frame, cancellationToken, sessionRid);

    public ValueTask SendBoundSessionAsync(
        RoutingId sessionNodeRid,
        Pb.BoundSessionSend record,
        byte[] frame,
        CancellationToken cancellationToken,
        RoutingId sessionRid
    ) =>
        _node.SendBoundSessionDirectAsync(
            sessionNodeRid,
            record,
            frame,
            cancellationToken,
            sessionRid
        );

    internal ZLinkManagedMeshNode NativeNode => _node;
    public ZLinkManagedMeshNode RequestOperations => _node;

    public void SetFlowTracer(ZLinkMessageFlowTracer flow) => _node.SetFlowTracer(flow);

    public void SetDefaultRequestTimeout(TimeSpan timeout) => _node.DefaultRequestTimeout = timeout;

    public void SetLogicalMulticastDispatchErrors(
        ZLinkDispatchErrorReporter reporter,
        string meshName
    ) => _node.SetLogicalMulticastDispatchErrors(reporter, meshName);

    public void SetPeerAdmissionSealGate(Func<bool> sealedForShutdown) =>
        _node.SetPeerAdmissionSealGate(sealedForShutdown);

    internal ZLinkMeshDispatchPump Pump => _pump;

    internal ZLinkMeshCompletionTable Completions => _completions;

    public RoutingId RoutingId => _node.RoutingId;

    public void SetLocalOwnerLeaseGeneration(ulong ownerLeaseGeneration) =>
        _node.SetLocalOwnerLeaseGeneration(ownerLeaseGeneration);

    public void SetLocalRequestSourceFence(ZLinkServiceWireCodec.RequestSourceFence source) =>
        _node.SetLocalRequestSourceFence(source);

    public void ObserveRequestSourceFence(ZLinkServiceWireCodec.RequestSourceFence source) =>
        _pump.ObserveRequestSourceFence(source);

    public ZLinkServiceWireCodec.RequestSourceFence? ResolveRequestSourceFence(
        RoutingId sourceNodeRid,
        ulong sourceNodeGeneration
    ) => _pump.ResolveRequestSourceFence(sourceNodeRid, sourceNodeGeneration);

    public bool HasRequestSourceAcceptance => _pump.HasRequestSourceAcceptance;

    public void SetRequestSourceAcceptance(IZLinkBackendRequestSourceAcceptance acceptance) =>
        _pump.SetRequestSourceAcceptance(acceptance);

    public ValueTask<ZLinkServiceWireCodec.RequestSourceFence?> AcceptRequestSourceAsync(
        RoutingId sourceNodeRid,
        ulong sourceNodeGeneration,
        CancellationToken cancellationToken
    ) => _pump.AcceptRequestSourceAsync(sourceNodeRid, sourceNodeGeneration, cancellationToken);

    public void SetActorMessageFollowIngressHandler(
        Func<ActorMessageFollowIngress, IReadOnlyList<ZLinkBackendActorPart>, bool> handler
    ) => _messageFollowIngress.SetHandler(handler);

    public void SetActorMessageFollowIngressAdmission(
        Func<ActorMessageFollowIngress, bool> admission
    ) => _messageFollowIngress.SetAdmission(admission);

    public void SetMessageFollowNotificationHandler(
        Action<RoutingId, ZLinkServiceWireCodec.MessageFollowRecord> handler
    ) => _node.SetMessageFollowNotificationHandler(handler);

    public bool TrySendMessageFollowNotification(
        RoutingId targetNodeRid,
        ZLinkServiceWireCodec.MessageFollowRecord record
    ) => _node.TrySendMessageFollowNotification(targetNodeRid, record);

    public void SetBoundSessionReplacedNotificationHandler(
        Action<RoutingId, ZLinkServiceWireCodec.BoundSessionReplacedRecord> handler
    ) => _node.SetBoundSessionReplacedNotificationHandler(handler);

    public bool TrySendBoundSessionReplacedNotification(
        RoutingId targetNodeRid,
        ZLinkServiceWireCodec.BoundSessionReplacedRecord record
    ) => _node.TrySendBoundSessionReplacedNotification(targetNodeRid, record);

    public void ObserveActorAuthority(
        ZLinkBackendActorRef actor,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration
    )
    {
        _node.ObserveActorAuthority(
            ToNativeActor(actor),
            targetNodeGeneration,
            authorityOwnerGeneration,
            ownerLeaseGeneration
        );
    }

    public void ObserveSpotAuthority(
        RoutingId nodeRid,
        string spotId,
        ulong objectGeneration,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration
    )
    {
        _node.ObserveSpotAuthority(
            nodeRid,
            spotId,
            objectGeneration,
            targetNodeGeneration,
            authorityOwnerGeneration,
            ownerLeaseGeneration
        );
    }

    public bool TryGetLocalActorAuthority(
        ZLinkBackendActorRef actor,
        out ulong authorityOwnerGeneration,
        out ulong ownerLeaseGeneration
    ) =>
        _node.TryGetActorAuthority(
            ToNativeActor(actor),
            out authorityOwnerGeneration,
            out ownerLeaseGeneration
        );

    public bool CanRequestCanonicalActorJoin(ZLinkBackendCanonicalActorJoinRequest request) =>
        _node.CanRequestCanonicalActorJoin(request);

    public bool RequestCanonicalActorJoin(
        ZLinkBackendCanonicalActorJoinRequest request,
        ActorJoinCallback callback,
        TimeSpan? timeout,
        out ulong correlation
    )
    {
        ArgumentNullException.ThrowIfNull(callback);
        EnsureStarted();
        var correlationId = _node.AllocateOperationId();
        correlation = correlationId.Low;
        var submit = _completions.RegisterBeforeSubmit(
            correlationId,
            (record, replyParts) => callback(BuildJoinResult(record, request.Actor), replyParts),
            id => _node.TryRequestCanonicalActorJoin(request, id, timeout ?? default)
        );
        return submit == SubmitResult.Ok;
    }

    private ActorRef ToNativeActor(ZLinkBackendActorRef actor) => actor.ToNative(_node.MeshName);

    public void SetRoutingId(RoutingId routingId)
    {
        _node.SetRoutingId(routingId);
    }

    public void SetObjectRole(ZLinkMeshNodeObjectRole objectRole)
    {
        _node.SetObjectRole(objectRole);
    }

    // Pub/sub routing ids and role config have no MeshNode equivalent (publishing
    // is via IMeshNode.CreatePublisher / channels). Preserved as no-ops so the
    // configuration plane keeps compiling; see S8 follow-up.
    public void SetPublisherRoutingId(RoutingId routingId) { }

    public void SetSubscriberRoutingId(RoutingId routingId) { }

    public void SetRouterBind(string endpoint)
    {
        BindOnce(endpoint);
    }

    public void SetRouterAdvertisedEndpoint(string endpoint)
    {
        _node.SetAdvertisedEndpoint(endpoint);
    }

    public void SetPubBind(string endpoint)
    {
        BindOnce(endpoint);
    }

    private void BindOnce(string endpoint)
    {
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (_bound)
                    return;
                _bound = true;
                _node.SetBind(endpoint);
            })
        );
    }

    // Startup channel sequencing (spec 21-mesh-node §3): AddChannel/SetChannelWeight
    // are applied before Start. SetChannelWeight also backs the live weight path
    // (spec 21 §4); a positive weight is a runtime descriptor-revision bump.
    public void AddChannel(string channelName)
    {
        _node.AddChannel(channelName);
    }

    public void SetChannelWeight(string channelName, uint weight)
    {
        _node.SetChannelWeight(channelName, weight);
    }

    public void PublishDraining()
    {
        _node.PublishDraining();
    }

    public void ApplyRouterSocketConfig(ZLinkSocketConfig config) =>
        _node.RouterSocketConfig = config;

    public void SetRouterReceiveTimeout(TimeSpan? value)
    {
        _node.ReceiveTimeout = value;
    }

    // Explicit host startup calls Start after routing id, bind, and channels
    // are configured. Pull dispatch is activated separately after every
    // framework ingress owner has been installed.
    public void Start()
    {
        EnsureStarted();
    }

    public void ActivateIngress()
    {
        EnsureStarted();
        _pump.EnsureStarted();
    }

    public void SetUserSpotOperationTarget(IUserSpotOperationTarget target)
    {
        _node.SetUserSpotOperationTarget(target);
    }

    public void SetActorCreateOperationTarget(IActorCreateOperationTarget target)
    {
        _node.SetActorCreateOperationTarget(target);
    }

    public void SetActorDestroyOperationTarget(IActorDestroyOperationTarget target)
    {
        _node.SetActorDestroyOperationTarget(target);
    }

    public void SetInstanceSpotActivationTarget(IInstanceSpotActivationTarget target)
    {
        _node.SetInstanceSpotActivationTarget(target);
    }

    public void SetRelocationReplyRelayTarget(IRelocationReplyRelayTarget target)
    {
        _node.SetRelocationReplyRelayTarget(target);
    }

    public ZLinkRelocationReplyCompletion TryCompleteRelocationReply(
        ZLinkServiceWireCodec.ReplyRelayRecord relay,
        IReadOnlyList<Message> payload
    ) => _node.TryCompleteRelocationReply(relay, payload);

    public void SetCanonicalRelocationTarget(ICanonicalRelocationTarget target)
    {
        _node.SetCanonicalRelocationTarget(target);
    }

    public ZLinkPeerRouteObservation ObservePeerRoute(
        RoutingId target,
        ulong lifecycleGeneration = 0
    ) => _node.ObservePeerRoute(target, lifecycleGeneration);

    public ValueTask<ZLinkServiceWireCodec.RelocationReadyRecord> PrepareCanonicalRelocationAsync(
        RoutingId targetNodeRid,
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        ZLinkRelocationTransferPayload payload,
        TimeSpan timeout,
        CancellationToken cancellationToken,
        ZLinkRequestAdmission? requestAdmission = null
    )
    {
        EnsureStarted();
        return _node.PrepareCanonicalRelocationAsync(
            targetNodeRid,
            prepare,
            payload,
            timeout,
            cancellationToken,
            requestAdmission
        );
    }

    public ValueTask SendCanonicalActorLeftAsync(
        RoutingId targetNodeRid,
        Pb.ActorLeft command,
        CancellationToken cancellationToken
    ) => _node.SendCanonicalActorLeftAsync(targetNodeRid, command, cancellationToken);

    public ValueTask SendCanonicalRelocationDataAsync(
        RoutingId targetNodeRid,
        ZLinkServiceWireCodec.RelocationDataRecord data,
        CancellationToken cancellationToken
    )
    {
        EnsureStarted();
        return _node.SendCanonicalRelocationDataAsync(targetNodeRid, data, cancellationToken);
    }

    public ValueTask SendCanonicalRelocationCutoverAsync(
        RoutingId targetNodeRid,
        ZLinkServiceWireCodec.RelocationCutoverRecord cutover,
        CancellationToken cancellationToken
    )
    {
        EnsureStarted();
        return _node.SendCanonicalRelocationCutoverAsync(targetNodeRid, cutover, cancellationToken);
    }

    public void SetSessionRelocationBarrierTarget(ISessionRelocationBarrierTarget target)
    {
        _node.SetSessionRelocationBarrierTarget(target);
    }

    public void CompleteSessionRelocation(Guid relocationId) =>
        _node.CompleteSessionRelocation(relocationId);

    public ValueTask<ZLinkServiceWireCodec.SessionRelocationSealedRecord> SealSessionRelocationAsync(
        RoutingId sessionOwnerNodeRid,
        ZLinkServiceWireCodec.SessionRelocationSealRecord seal,
        TimeSpan timeout,
        CancellationToken cancellationToken
    )
    {
        EnsureStarted();
        return _node.SealSessionRelocationAsync(
            sessionOwnerNodeRid,
            seal,
            timeout,
            cancellationToken
        );
    }

    public ValueTask RouteSessionRelocationAsync(
        RoutingId sessionOwnerNodeRid,
        ZLinkServiceWireCodec.SessionRelocationRouteRecord route,
        CancellationToken cancellationToken
    )
    {
        EnsureStarted();
        return _node.RouteSessionRelocationAsync(sessionOwnerNodeRid, route, cancellationToken);
    }

    public ValueTask<ZLinkServiceWireCodec.ReplyRelayAckRecord> RelayRelocationReplyAsync(
        RoutingId targetNodeRid,
        ZLinkServiceWireCodec.ReplyRelayRecord relay,
        ZLinkServiceWireCodec.RequestSourceFence expectedSource,
        IReadOnlyList<Message> payload,
        TimeSpan timeout,
        CancellationToken cancellationToken
    )
    {
        EnsureStarted();
        return _node.RelayRelocationReplyAsync(
            targetNodeRid,
            relay,
            expectedSource,
            payload,
            timeout,
            cancellationToken
        );
    }

    public ValueTask<IReadOnlyList<Message>> ActivateInstanceSpotAsync(
        InstanceSpotActivationTarget target,
        string sourceSpotId,
        IReadOnlyList<Message> parts,
        bool request,
        ulong deadlineUnixMs,
        TimeSpan timeout,
        Pb.MetadataFrame? metadata,
        CancellationToken cancellationToken,
        ZLinkRequestAdmission? requestAdmission = null
    ) =>
        request
            ? ZLinkCompletionDispatcher.DeliverLifecycle(
                ActivateInstanceSpotCoreAsync(
                    target,
                    sourceSpotId,
                    parts,
                    request,
                    deadlineUnixMs,
                    timeout,
                    metadata,
                    cancellationToken,
                    requestAdmission
                )
            )
            : ActivateInstanceSpotCoreAsync(
                target,
                sourceSpotId,
                parts,
                request,
                deadlineUnixMs,
                timeout,
                metadata,
                cancellationToken,
                requestAdmission
            );

    private async ValueTask<IReadOnlyList<Message>> ActivateInstanceSpotCoreAsync(
        InstanceSpotActivationTarget target,
        string sourceSpotId,
        IReadOnlyList<Message> parts,
        bool request,
        ulong deadlineUnixMs,
        TimeSpan timeout,
        Pb.MetadataFrame? metadata,
        CancellationToken cancellationToken,
        ZLinkRequestAdmission? requestAdmission = null
    )
    {
        EnsureStarted();
        if (!request)
        {
            var oneWaySubmit = _node.ActivateInstanceSpot(
                target,
                sourceSpotId,
                parts,
                false,
                out _,
                deadlineUnixMs,
                timeout,
                SendFlags.None,
                metadata
            );
            if (oneWaySubmit != SubmitResult.Ok)
                throw new ZlinkSubmitException((ZlinkSubmitException.ErrorCode)(int)oneWaySubmit);
            return Array.Empty<Message>();
        }

        var terminal = new TaskCompletionSource<IReadOnlyList<Message>>();
        var correlationId = target.SourceOperation ?? _node.AllocateOperationId();
        var submit = _completions.RegisterBeforeSubmit(
            correlationId,
            (record, reply) =>
            {
                if (record.TerminalResult == (int)RequestResult.Ok)
                    terminal.TrySetResult(reply);
                else
                {
                    ZLinkMessageParts.DisposeAll(reply);
                    //  Spec 32-framework-error-model — the command-39 activation
                    //  path emits SpotGenerationStale/RequestProtocolError/
                    //  WorkerTimedOut/RequestFailed; classify each rather than
                    //  collapsing protocol and deadline into InternalFailure.
                    var activationKind = MapFrameworkErrorCode(
                        record.TerminalResult,
                        record.FailureErrno
                    );
                    terminal.TrySetException(
                        new ZLinkFrameworkException(
                            activationKind,
                            "Remote Instance Spot activation failed."
                        )
                        {
                            FrameworkFailureCode = record.FailureErrno,
                        }
                    );
                }
            },
            id =>
                _node.ActivateInstanceSpot(
                    target,
                    sourceSpotId,
                    parts,
                    id,
                    deadlineUnixMs,
                    timeout,
                    SendFlags.None,
                    metadata,
                    requestAdmission: requestAdmission
                )
        );
        if (submit != SubmitResult.Ok)
            throw new ZlinkSubmitException((ZlinkSubmitException.ErrorCode)(int)submit);
        await using (
            _completions
                .RegisterCancellation(
                    correlationId,
                    cancellationToken,
                    () => terminal.TrySetCanceled(cancellationToken)
                )
                .ConfigureAwait(false)
        )
            return await terminal.Task.ConfigureAwait(false);
    }

    public async ValueTask<(
        UserSpotCreateCompletion Completion,
        IReadOnlyList<Message> Reply
    )> CreateUserSpotAsync(
        RoutingId targetNodeRid,
        ulong targetNodeGeneration,
        string spotId,
        string stableType,
        ZLinkCreationOperationId operation,
        string contentType,
        ReadOnlyMemory<byte> payload,
        ulong deadlineUnixMs,
        TimeSpan timeout,
        CancellationToken cancellationToken
    )
    {
        EnsureStarted();
        var terminal =
            new TaskCompletionSource<(UserSpotCreateCompletion, IReadOnlyList<Message>)>();
        var correlationId = _node.AllocateOperationId();
        var submit = _completions.RegisterBeforeSubmit(
            correlationId,
            (record, parts) =>
            {
                if (
                    record.TerminalResult == (int)RequestResult.Ok
                    && record.UserSpotCreateCompletion is { } completion
                )
                    terminal.TrySetResult((completion, parts));
                else
                {
                    ZLinkMessageParts.DisposeAll(parts);
                    var createKind = MapLifecycleFailure(
                        record.TerminalResult,
                        record.FailureErrno
                    );
                    terminal.TrySetException(
                        new ZLinkFrameworkException(createKind, "Remote User Spot create failed.")
                        {
                            FrameworkFailureCode = record.FailureErrno,
                        }
                    );
                }
            },
            id =>
                _node.CreateUserSpot(
                    targetNodeRid,
                    targetNodeGeneration,
                    spotId,
                    stableType,
                    operation,
                    contentType,
                    payload,
                    deadlineUnixMs,
                    id,
                    timeout
                )
        );
        if (submit != SubmitResult.Ok)
            throw new ZlinkSubmitException((ZlinkSubmitException.ErrorCode)(int)submit);
        await using (
            _completions
                .RegisterCancellation(
                    correlationId,
                    cancellationToken,
                    () => terminal.TrySetCanceled(cancellationToken)
                )
                .ConfigureAwait(false)
        )
            return await terminal.Task.ConfigureAwait(false);
    }

    public async ValueTask<(
        ActorCreateCompletion? Completion,
        IReadOnlyList<Message> Reply
    )> CreateActorRemoteAsync(
        RoutingId targetNodeRid,
        ulong targetNodeGeneration,
        string actorId,
        string stableType,
        ZLinkCreationOperationId operation,
        string contentType,
        ReadOnlyMemory<byte> payload,
        ulong deadlineUnixMs,
        TimeSpan timeout,
        CancellationToken cancellationToken
    )
    {
        EnsureStarted();
        var terminal = new TaskCompletionSource<(ActorCreateCompletion?, IReadOnlyList<Message>)>();
        var correlationId = _node.AllocateOperationId();
        var submit = _completions.RegisterBeforeSubmit(
            correlationId,
            (record, parts) =>
            {
                if (record.TerminalResult == (int)RequestResult.Ok)
                {
                    terminal.TrySetResult((record.ActorCreateCompletion, parts));
                }
                else
                {
                    ZLinkMessageParts.DisposeAll(parts);
                    var failure = (Pb.FrameworkErrorCode)record.FailureErrno;
                    var kind = MapLifecycleFailure(record.TerminalResult, record.FailureErrno);
                    terminal.TrySetException(
                        new ZLinkFrameworkException(
                            kind,
                            $"Remote Actor create failed. result={record.TerminalResult}; "
                                + $"failure={failure}."
                        )
                        {
                            FrameworkFailureCode = record.FailureErrno,
                        }
                    );
                }
            },
            id =>
                _node.CreateActorRemote(
                    targetNodeRid,
                    targetNodeGeneration,
                    actorId,
                    stableType,
                    operation,
                    contentType,
                    payload,
                    deadlineUnixMs,
                    id,
                    timeout
                )
        );
        if (submit != SubmitResult.Ok)
            throw new ZlinkSubmitException((ZlinkSubmitException.ErrorCode)(int)submit);
        await using (
            _completions
                .RegisterCancellation(
                    correlationId,
                    cancellationToken,
                    () => terminal.TrySetCanceled(cancellationToken)
                )
                .ConfigureAwait(false)
        )
            return await terminal.Task.ConfigureAwait(false);
    }

    public async ValueTask SendActorDestroyAsync(
        ZLinkBackendActorRef actor,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration,
        CancellationToken cancellationToken
    )
    {
        EnsureStarted();
        try
        {
            await _node
                .SendActorDestroyAsync(
                    ToNativeActor(actor),
                    targetNodeGeneration,
                    authorityOwnerGeneration,
                    ownerLeaseGeneration,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        catch (ZlinkSubmitException failure)
        {
            throw ZLinkSubmitFailureMapper.CreateException(failure, "Remote Actor destroy");
        }
    }

    public async ValueTask<UserSpotCloseCompletion> CloseUserSpotAsync(
        RoutingId targetNodeRid,
        UserSpotCloseFence target,
        ulong deadlineUnixMs,
        TimeSpan timeout,
        CancellationToken cancellationToken
    )
    {
        EnsureStarted();
        var terminal = new TaskCompletionSource<UserSpotCloseCompletion>();
        var correlationId = _node.AllocateOperationId();
        var submit = _completions.RegisterBeforeSubmit(
            correlationId,
            (record, parts) =>
            {
                ZLinkMessageParts.DisposeAll(parts);
                if (
                    record.TerminalResult == (int)RequestResult.Ok
                    && record.UserSpotCloseCompletion is { } completion
                )
                    terminal.TrySetResult(completion);
                else
                {
                    var closeKind = MapLifecycleFailure(record.TerminalResult, record.FailureErrno);
                    terminal.TrySetException(
                        new ZLinkFrameworkException(
                            closeKind,
                            "Remote User Spot close failed: "
                                + $"result={record.TerminalResult}; "
                                + $"failure={record.FailureErrno}."
                        )
                        {
                            FrameworkFailureCode = record.FailureErrno,
                        }
                    );
                }
            },
            id => _node.CloseUserSpot(targetNodeRid, target, deadlineUnixMs, id, timeout)
        );
        if (submit != SubmitResult.Ok)
            throw new ZlinkSubmitException((ZlinkSubmitException.ErrorCode)(int)submit);
        await using (
            _completions
                .RegisterCancellation(
                    correlationId,
                    cancellationToken,
                    () => terminal.TrySetCanceled(cancellationToken)
                )
                .ConfigureAwait(false)
        )
            return await terminal.Task.ConfigureAwait(false);
    }

    public void ConnectPeer(string endpoint)
    {
        _node.ConnectPeer(endpoint);
    }

    public void ConnectPeer(RoutingId peerRid, string endpoint, string expectedSecurityIdentity)
    {
        _node.ConnectPeer(endpoint, peerRid, expectedSecurityIdentity);
    }

    public bool TryConnectPeerAuto(
        RoutingId? peerRid,
        string endpoint,
        string expectedSecurityIdentity,
        ulong? expectedLifecycleGeneration
    ) =>
        _node.TryConnectPeerAuto(
            peerRid,
            endpoint,
            expectedSecurityIdentity,
            expectedLifecycleGeneration
        );

    public void SetPeerExpectation(
        RoutingId peerRid,
        string endpoint,
        string expectedSecurityIdentity,
        ulong expectedLifecycleGeneration
    ) =>
        _node.SetPeerExpectation(
            peerRid,
            endpoint,
            expectedSecurityIdentity,
            expectedLifecycleGeneration
        );

    public void RemovePeerExpectation(RoutingId peerRid, string endpoint) =>
        _node.RemovePeerExpectation(peerRid, endpoint);

    public void DisconnectPeer(string endpoint)
    {
        foreach (var peer in _node.Peers())
        {
            if (
                !string.Equals(peer.Endpoint, endpoint, StringComparison.Ordinal)
                || peer.State == MeshPeerState.Closed
            )
                continue;
            _node.RemovePeerConnection(peer.ConnectionIntentId);
        }
    }

    public bool DisconnectPeerBeforeAdmission(
        RoutingId peerRid,
        string endpoint,
        ulong lifecycleGeneration
    )
    {
        try
        {
            var disconnected = true;
            foreach (var peer in _node.Peers())
            {
                if (
                    !string.Equals(peer.Endpoint, endpoint, StringComparison.Ordinal)
                    || (!peer.RoutingId.IsEmpty && !peerRid.IsEmpty && peer.RoutingId != peerRid)
                    || (
                        lifecycleGeneration != 0
                        && peer.LifecycleGeneration != 0
                        && peer.LifecycleGeneration != lifecycleGeneration
                    )
                )
                    continue;
                if (!_node.RemovePeerConnectionIfNotAdmitted(peer.ConnectionIntentId))
                    disconnected = false;
            }
            // Keep the reconciler target until an admitted peer loses liveness.
            // That transition can leave a Connecting intent behind, which the
            // next tick must still remove after the descriptor has disappeared.
            return disconnected;
        }
        catch (ZlinkException)
        {
            return false;
        }
    }

    public void DisconnectPeerLifetime(
        RoutingId peerRid,
        string endpoint,
        ulong lifecycleGeneration
    ) => _node.DisconnectPeer(peerRid, lifecycleGeneration, endpoint);

    public IZLinkBackendSpot CreateSpot()
    {
        EnsureStarted();
        return new ZLinkBackendSpotWrapper(
            _node,
            _node.CreateSpot(),
            _pump,
            _completions,
            _subscriptions
        );
    }

    public IZLinkBackendSpot GetOrCreateSpot(string spotId, out bool created)
    {
        EnsureStarted();
        return new ZLinkBackendSpotWrapper(
            _node,
            _node.GetOrCreateSpot(spotId, out created),
            _pump,
            _completions,
            _subscriptions
        );
    }

    public IZLinkBackendSpot GetOrCreateReservedSpot(
        string spotId,
        ulong objectGeneration,
        ulong authorityOwnerGeneration,
        out bool created
    )
    {
        EnsureStarted();
        return new ZLinkBackendSpotWrapper(
            _node,
            _node.GetOrCreateReservedSpot(
                spotId,
                objectGeneration,
                authorityOwnerGeneration,
                out created
            ),
            _pump,
            _completions,
            _subscriptions
        );
    }

    public void SetLocalActorAuthority(
        ZLinkBackendActorRef actor,
        ulong authorityOwnerGeneration,
        ZLinkRelocationOrigin? origin = null
    )
    {
        EnsureStarted();
        _node.SetActorAuthority(ToNativeActor(actor), authorityOwnerGeneration, origin);
    }

    public ZLinkSpotNodeStatus Status()
    {
        return _node.Status().ToFramework();
    }

    public IReadOnlyList<ZLinkSpotNodePeerEntry> Peers()
    {
        var localEndpoint = _node.Status().LocalEndpoint;
        return _node
            .Peers()
            .SelectMany(peer =>
            {
                var channels = peer.State is MeshPeerState.Admitted or MeshPeerState.Draining
                    ? _node.PeerChannels(peer.RoutingId, peer.LifecycleGeneration)
                    : [];
                if (channels.Length == 0)
                    return (IEnumerable<ZLinkSpotNodePeerEntry>)
                        [peer.ToFramework(localEndpoint, channel: null)];
                return channels
                    .OrderBy(static channel => channel.Name, StringComparer.Ordinal)
                    .Select(channel => peer.ToFramework(localEndpoint, channel));
            })
            .ToArray();
    }

    public ulong LifecycleGeneration => _node.LifecycleGeneration;

    public (
        MeshNodeState State,
        RoutingId RoutingId,
        IReadOnlyList<MeshNodePeer> Peers,
        IReadOnlyList<MeshPeerChannel>[] PeerChannels
    ) MeshTopology() => _node.MeshTopology();

    public MeshNodeStatus MeshStatus()
    {
        return _node.Status();
    }

    public MeshOperationId AllocateOperationId()
    {
        return _node.AllocateOperationId();
    }

    public IReadOnlyList<MeshNodePeer> MeshPeers()
    {
        return _node.Peers();
    }

    public ZLinkRouteMeshTargetClassification ClassifyLiveRouterTarget(RoutingId targetRid) =>
        _node.ClassifyLiveRouterTarget(targetRid);

    public IReadOnlyList<MeshPeerChannel> MeshPeerChannels(
        RoutingId peerRid,
        ulong lifecycleGeneration
    )
    {
        return _node.PeerChannels(peerRid, lifecycleGeneration);
    }

    public IMeshNodeMonitor OpenMeshMonitor(MeshMonitorEventMask events = MeshMonitorEventMask.All)
    {
        return _node.OpenMonitor(events);
    }

    public IReadOnlyList<ZLinkSpotNodeSubjectEntry> Subjects()
    {
        // MeshNode surfaces no subject table; the framework owns the spots it
        // created and their logical-multicast subscriptions, so the subject
        // view (spec 50 snapshot) derives from that tracking.
        return _subscriptions.Snapshot();
    }

    public IZLinkBackendSpot EntrySpot()
    {
        return AwaitStateLane(
            _lane.RunAsync(() =>
            {
                EnsureStartedCore();
                return _entrySpot ??= new ZLinkBackendSpotWrapper(
                    _node,
                    _node.EntrySpot(),
                    _pump,
                    _completions,
                    _subscriptions
                );
            })
        );
    }

    private void EnsureStarted()
    {
        AwaitStateLane(_lane.RunAsync(EnsureStartedCore));
    }

    private void EnsureStartedCore()
    {
        if (!_started && Volatile.Read(ref _disposeTask) is null)
        {
            _started = true;
            _node.Start();
        }
    }

    public ZLinkBackendActorRef CreateActor(string actorId, Message createRequest)
    {
        EnsureStarted();
        var actorRef = _node.CreateActor(actorId, new[] { createRequest });
        return EnsureConcreteActorRef(actorRef.ToBackend(), actorId);
    }

    public ZLinkBackendActorRef CreateReservedActor(
        string actorId,
        ulong objectGeneration,
        ulong authorityOwnerGeneration,
        Message createRequest
    )
    {
        EnsureStarted();
        var actorRef = _node.CreateReservedActor(
            actorId,
            objectGeneration,
            authorityOwnerGeneration,
            new[] { createRequest }
        );
        return EnsureConcreteActorRef(actorRef.ToBackend(), actorId);
    }

    public ZLinkBackendActorRef? ActorLookup(string actorId)
    {
        return _node.ActorLookup(actorId, out var location)
            ? EnsureConcreteActorRef(location.Actor.ToBackend(), actorId)
            : null;
    }

    private ZLinkBackendActorRef EnsureConcreteActorRef(
        ZLinkBackendActorRef actorRef,
        string actorId
    )
    {
        if (!actorRef.NodeRid.IsEmpty)
            return actorRef;

        var nodeRid = _node.RoutingId;
        if (nodeRid.IsEmpty)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InternalFailure,
                $"Actor '{actorId}' was created on a node without a concrete routing id."
            );

        return actorRef with
        {
            NodeRid = nodeRid,
        };
    }

    public bool JoinActor(
        ZLinkBackendActorRef actor,
        RoutingId destNodeRid,
        string destSpotId,
        Message message,
        ZLinkBackendRequestCallback callback,
        TimeSpan? timeout
    )
    {
        var correlationId = _node.AllocateOperationId();
        var submit = _completions.RegisterRequestBeforeSubmit(
            correlationId,
            callback,
            id =>
            {
                _node.JoinSpot(
                    ToNativeActor(actor),
                    destNodeRid,
                    destSpotId,
                    0,
                    new[] { message },
                    id,
                    timeout ?? default
                );
                return SubmitResult.Ok;
            }
        );
        return submit == SubmitResult.Ok;
    }

    public bool JoinActor(
        ZLinkBackendActorRef actor,
        RoutingId destNodeRid,
        string destSpotId,
        IReadOnlyList<Message> parts,
        ActorJoinCallback callback,
        TimeSpan? timeout
    )
    {
        var correlationId = _node.AllocateOperationId();
        var submit = _completions.RegisterBeforeSubmit(
            correlationId,
            (record, replyParts) => callback(BuildJoinResult(record, actor), replyParts),
            id =>
            {
                _node.JoinSpot(
                    ToNativeActor(actor),
                    destNodeRid,
                    destSpotId,
                    0,
                    parts,
                    id,
                    timeout ?? default
                );
                return SubmitResult.Ok;
            }
        );
        return submit == SubmitResult.Ok;
    }

    public bool JoinActorEntrySpot(
        ZLinkBackendActorRef actor,
        RoutingId destNodeRid,
        Message request,
        ActorJoinEntrySpotCallback callback,
        TimeSpan? timeout
    )
    {
        var correlationId = _node.AllocateOperationId();
        var submit = _completions.RegisterBeforeSubmit(
            correlationId,
            (record, replyParts) =>
                callback(BuildEntrySpotJoinResult(record, actor, destNodeRid), replyParts),
            id =>
            {
                _node.JoinEntrySpot(
                    ToNativeActor(actor),
                    destNodeRid,
                    new[] { request },
                    id,
                    timeout ?? default
                );
                return SubmitResult.Ok;
            }
        );
        return submit == SubmitResult.Ok;
    }

    private static ZLinkBackendActorJoinResult BuildJoinResult(
        MeshReceiveRecord record,
        ZLinkBackendActorRef fallback
    )
    {
        var completion = record.JoinCompletion;
        return new ZLinkBackendActorJoinResult(
            ZLinkMeshCompletionTable.MapResult(record.TerminalResult, record.FailureErrno),
            completion is { JoinResult: ActorJoinResult.Accepted } ? 0 : 1,
            completion?.Actor.ToBackend() ?? fallback,
            completion?.Location.SpotId ?? string.Empty,
            completion?.Location.MembershipEpoch ?? 0,
            completion?.ReceiveChunkLimitBytes ?? 0,
            record.FailureErrno,
            completion?.Location.SpotGeneration ?? 0,
            completion?.ReplyContentType ?? ""
        );
    }

    private static ZLinkBackendActorJoinEntrySpotResult BuildEntrySpotJoinResult(
        MeshReceiveRecord record,
        ZLinkBackendActorRef fallback,
        RoutingId targetNodeRid
    )
    {
        var completion = record.JoinCompletion;
        return new ZLinkBackendActorJoinEntrySpotResult(
            ZLinkMeshCompletionTable.MapResult(record.TerminalResult, record.FailureErrno),
            completion is { JoinResult: ActorJoinResult.Accepted } ? 0 : 1,
            completion?.Actor.ToBackend() ?? fallback,
            targetNodeRid,
            completion?.Location.SpotId ?? string.Empty,
            completion?.Location.MembershipEpoch ?? 0,
            completion?.ReceiveChunkLimitBytes ?? 0,
            record.FailureErrno
        );
    }

    public async ValueTask DestroyActorAsync(
        ZLinkBackendActorRef actor,
        TimeSpan timeout,
        CancellationToken cancellationToken
    )
    {
        var completion = new TaskCompletionSource();
        var correlationId = _node.AllocateOperationId();
        _completions.RegisterBeforeSubmit(
            correlationId,
            (record, parts) =>
            {
                ZLinkMessageParts.DisposeAll(parts);
                //  Spec 32-framework-error-model:83-120 — an awaited destroy
                //  that cannot produce its normal result completes with the
                //  distinguishable ErrorKind instead of ignoring the terminal
                //  and reporting success for every completion.
                if (record.TerminalResult == (int)RequestResult.Ok)
                {
                    completion.TrySetResult();
                    return;
                }
                var destroyKind = MapFrameworkErrorCode(record.TerminalResult, record.FailureErrno);
                completion.TrySetException(
                    new ZLinkFrameworkException(
                        destroyKind,
                        $"Actor destroy failed for '{actor.ActorId}'."
                    )
                    {
                        FrameworkFailureCode = record.FailureErrno,
                    }
                );
            },
            id =>
            {
                _node.DestroyActor(ToNativeActor(actor), id, timeout);
                return SubmitResult.Ok;
            }
        );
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
    }

    public bool SendActorBoundSession(ZLinkBackendActorRef actor, IReadOnlyList<Message> parts)
    {
        return _node.SendBoundSession(ToNativeActor(actor), parts) == SubmitResult.Ok;
    }

    public ValueTask SendActorBoundSessionAsync(
        ZLinkBackendActorRef actor,
        ulong expectedBindingGeneration,
        IReadOnlyList<Message> parts,
        CancellationToken cancellationToken
    ) =>
        _node.SendBoundSessionAsync(
            ToNativeActor(actor),
            expectedBindingGeneration,
            parts,
            cancellationToken
        );

    public SubmitResult SendToNode(
        RoutingId targetNodeRid,
        IReadOnlyList<Message> parts,
        SendFlags flags
    )
    {
        return SendToNode(targetNodeRid, parts, flags, default);
    }

    public SubmitResult SendToNode(
        RoutingId targetNodeRid,
        IReadOnlyList<Message> parts,
        SendFlags flags,
        Pb.MetadataFrame? metadata,
        Action<Exception>? failureObserver = null
    )
    {
        return _node.SendToNode(targetNodeRid, parts, flags, metadata, failureObserver);
    }

    public ValueTask SendToNodeAsync(
        RoutingId targetNodeRid,
        IReadOnlyList<Message> parts,
        SendFlags flags,
        CancellationToken cancellationToken,
        Pb.MetadataFrame? metadata = default
    ) => _node.SendToNodeDirectAsync(targetNodeRid, parts, flags, metadata, cancellationToken);

    public bool RequestToNode(
        RoutingId targetNodeRid,
        IReadOnlyList<Message> parts,
        ZLinkBackendRequestCallback callback,
        SendFlags flags,
        TimeSpan timeout,
        Pb.MetadataFrame? metadata = default
    )
    {
        var submit = _node.RequestToNode(targetNodeRid, parts, callback, timeout, flags, metadata);
        if (submit != SubmitResult.Ok)
            return ZLinkSubmitFailureMapper.AcceptOrThrow(submit, $"node '{targetNodeRid}'");
        return true;
    }

    public ValueTask<ZLinkBackendRouteReceived> RequestToOwnerNodeAsync(
        RoutingId targetNodeRid,
        IReadOnlyList<Message> parts,
        TimeSpan timeout,
        CancellationToken cancellationToken
    ) => _node.RequestToOwnerNodeAsync(targetNodeRid, parts, timeout, cancellationToken);

    public ValueTask<TReply> RequestToNodeDirectAsync<TReply>(
        RoutingId targetNodeRid,
        IReadOnlyList<Message> parts,
        SendFlags flags,
        TimeSpan timeout,
        CancellationToken cancellationToken,
        Func<ZLinkBackendRouteReceived, TReply> decodeReply,
        Func<Exception?, Exception?> receive,
        Pb.MetadataFrame? metadata = default,
        ZLinkRequestAdmission? requestAdmission = null
    ) =>
        _node.RequestToNodeDirectAsync(
            targetNodeRid,
            parts,
            flags,
            metadata,
            timeout,
            cancellationToken,
            decodeReply,
            receive,
            requestAdmission: requestAdmission
        );

    public SubmitResult SendToActor(
        ZLinkBackendActorRef actor,
        IReadOnlyList<Message> parts,
        SendFlags flags
    )
    {
        return _node.SendToActor(ToNativeActor(actor), parts, flags);
    }

    public ValueTask SubmitActorPacketAsync(
        RoutingId targetNodeRid,
        ulong targetNodeGeneration,
        Pb.ServiceRecord wire,
        IReadOnlyList<Message> parts,
        ulong correlation,
        TimeSpan timeout,
        Func<byte[]?, Exception?, ValueTask>? complete,
        CancellationToken cancellationToken,
        CancellationToken? boundLifetime = null,
        Func<Task>? reserveBoundReply = null,
        Action? releaseBoundReplyReservation = null
    ) =>
        _node.SubmitActorPacketAsync(
            targetNodeRid,
            targetNodeGeneration,
            wire,
            parts,
            correlation,
            timeout,
            complete,
            cancellationToken,
            boundLifetime,
            reserveBoundReply,
            releaseBoundReplyReservation
        );

    public ValueTask SendToActorAsync(
        ZLinkBackendActorRef actor,
        IReadOnlyList<Message> parts,
        SendFlags flags,
        CancellationToken cancellationToken
    ) =>
        _node.SendToActorDirectAsync(
            ToNativeActor(actor),
            parts,
            flags,
            cancellationToken,
            ownsParts: true
        );

    public ValueTask<TReply> RequestToActorAsync<TReply>(
        ZLinkBackendActorRef actor,
        IReadOnlyList<Message> parts,
        TimeSpan? timeout,
        CancellationToken cancellationToken,
        Func<IReadOnlyList<Message>, TReply> decodeReply,
        Func<Exception, Exception> mapFailure,
        ZLinkRequestAdmission? requestAdmission = null,
        Action<Exception>? physicalFailure = null,
        ZLinkManagedMeshNode.PendingOperation<TReply>? operation = null,
        ZLinkManagedMeshNode? operationOwner = null
    ) =>
        new(
            _node.RequestToActorAsync<TReply>(
                ToNativeActor(actor),
                parts,
                timeout ?? default,
                cancellationToken,
                decodeReply,
                mapFailure,
                requestAdmission,
                physicalFailure,
                operation,
                operationOwner
            )
        );

    // Relocated Actor Message Follow reply with no active binding. Spec 31 §5: once a
    // session closes, a late Actor reply is not delivered to a new session or
    // binding, and the 10.0.0 bound-session surface (spec 31 §6) provides only a
    // one-way push to the *current* binding plus close — there is no MeshNode
    // primitive that replies to an arbitrary (sourceSessionRid, requestId). In
    // 10.0.0 request replies flow through MeshOperationId completion correlation,
    // not a no-bind reply channel, so a no-bind reply is intentionally dropped.
    // Documented deviation, not a stub gap.
    public bool ReplyActorNoBind(
        ZLinkBackendActorRef actor,
        RoutingId sourceNodeRid,
        RoutingId sourceSessionRid,
        ulong requestId,
        uint flags,
        IReadOnlyList<Message> parts
    )
    {
        // Managed direct Actor requests carry their source-owned reply route on
        // the inbound frame and are completed before this legacy backend seam.
        // Session-bound traffic continues through its binding route.
        return false;
    }

    // Forwards a relocated Actor Message Follow frame to the actor's currently bound
    // STREAM session via IMeshNode.SendBoundSession (spec 31 §6 one-way push). The
    // 9.x fine-grained (sourceNodeRid, sourceSessionRid) SNDMORE targeting has no
    // MeshNode equivalent — the target is the actor's current binding, resolved by
    // Core, not an arbitrary source session. Parts marked hasMore are buffered per
    // actor and flushed as one multipart SendBoundSession when the terminal part
    // (hasMore == false) arrives, so header+body framing is preserved. On a failed
    // flush the binding result is preserved and every owned part is released.
    // Forwarding for a given
    // actor is serial (the Message Follow worker submits header then body in order).
    public bool ForwardActorBoundSessionPart(
        ZLinkBackendActorRef actor,
        RoutingId sourceNodeRid,
        RoutingId sourceSessionRid,
        Message message,
        bool hasMore
    )
    {
        if (hasMore)
        {
            AwaitStateLane(
                _lane.RunAsync(() =>
                {
                    if (!_forwardBuffers.TryGetValue(actor, out var pending))
                    {
                        pending = new List<Message>();
                        _forwardBuffers[actor] = pending;
                    }

                    pending.Add(Message.From(message));
                })
            );

            return true;
        }

        List<Message>? buffered;
        buffered = AwaitStateLane(
            _lane.RunAsync(() =>
            {
                _forwardBuffers.Remove(actor, out var pending);
                return pending;
            })
        );

        var terminal = Message.From(message);
        var parts = new List<Message>((buffered?.Count ?? 0) + 1);
        if (buffered is not null)
            parts.AddRange(buffered);
        parts.Add(terminal);

        try
        {
            var submit = _node.SendBoundSession(ToNativeActor(actor), parts);
            if (submit != SubmitResult.Ok)
                throw new ZlinkSubmitException((ZlinkSubmitException.ErrorCode)(int)submit);
            return true;
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }
    }

    public void CloseActorBoundSession(
        ZLinkBackendActorRef actor,
        TimeSpan timeout,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        _ = _node.CloseBoundSession(ToNativeActor(actor), 0, timeout);
    }

    public void OnNodeRoute(
        Func<IReadOnlyList<ZLinkBackendRouteReceived>, CancellationToken, ValueTask> handler,
        ZLinkRuntimeTaskRunner taskRunner
    )
    {
        _pump.SetNodeRouteHandler(handler, taskRunner);
    }

    public SubmitResult SendBoundSessionToNode(
        RoutingId target,
        ulong generation,
        IReadOnlyList<ReadOnlyMemory<byte>> wire
    ) => _node.SendBoundSessionToNode(target, generation, wire);

    public ValueTask SendBoundSessionToNodeAsync(
        RoutingId target,
        ulong generation,
        IReadOnlyList<ReadOnlyMemory<byte>> wire,
        CancellationToken cancellationToken
    ) => _node.SendBoundSessionToNodeAsync(target, generation, wire, cancellationToken);

    public ValueTask DisposeAsync() =>
        new(
            ZLinkRuntimeTaskRunner.RunDisposal(
                ref _disposeTask,
                () => DisposeCoreAsync(false, CancellationToken.None, null)
            )
        );

    public ValueTask DisposeAsync(Func<TimeSpan> getRemainingShutdownLinger) =>
        new(
            ZLinkRuntimeTaskRunner.RunDisposal(
                ref _disposeTask,
                () => DisposeCoreAsync(false, CancellationToken.None, getRemainingShutdownLinger)
            )
        );

    public void CancelApplicationWork()
    {
        _node.CloseOperations();
        // Local discard may still submit Actor destruction before transport teardown.
        _completions.FailPending(RequestResult.Terminated);
        _pump.CancelApplicationWork();
    }

    public void DisableShutdownLinger() => _node.DisableShutdownLinger();

    public ValueTask ForceStopAsync(CancellationToken cancellationToken) =>
        new(
            ZLinkRuntimeTaskRunner.RunDisposal(
                ref _disposeTask,
                () => DisposeCoreAsync(true, cancellationToken, null)
            )
        );

    private async Task DisposeCoreAsync(
        bool forceStop,
        CancellationToken cancellationToken,
        Func<TimeSpan>? getRemainingShutdownLinger
    )
    {
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                foreach (var pending in _forwardBuffers.Values)
                foreach (var part in pending)
                    part.Dispose();
                _forwardBuffers.Clear();
            })
        );

        await _pump.StopAsync(cancellationToken).ConfigureAwait(false);
        if (forceStop)
            await _node.ForceStopAsync(cancellationToken).ConfigureAwait(false);
        else
            await _node.DisposeAsync(getRemainingShutdownLinger).ConfigureAwait(false);
    }

    internal sealed class ActorMessageFollowIngressAdapter(ZLinkMeshDispatchPump pump)
        : IActorMessageFollowIngressTarget
    {
        private Func<ActorMessageFollowIngress, bool>? _admission;
        private Func<
            ActorMessageFollowIngress,
            IReadOnlyList<ZLinkBackendActorPart>,
            bool
        >? _handler;

        internal void SetAdmission(Func<ActorMessageFollowIngress, bool> admission)
        {
            ArgumentNullException.ThrowIfNull(admission);
            if (
                Interlocked.CompareExchange(ref _admission, admission, null) is { } existing
                && !ReferenceEquals(existing, admission)
            )
                throw new InvalidOperationException(
                    "An Actor Message Follow admission handler is already registered."
                );
        }

        internal void SetHandler(
            Func<ActorMessageFollowIngress, IReadOnlyList<ZLinkBackendActorPart>, bool> handler
        )
        {
            ArgumentNullException.ThrowIfNull(handler);
            if (
                Interlocked.CompareExchange(ref _handler, handler, null) is { } existing
                && !ReferenceEquals(existing, handler)
            )
                throw new InvalidOperationException(
                    "An Actor Message Follow ingress handler is already registered."
                );
        }

        public bool TryFollow(ActorMessageFollowIngress ingress)
        {
            var handler = Volatile.Read(ref _handler);
            if (handler is null)
                return false;
            IReadOnlyList<Message> parts = ingress.Parts;
            var payload = parts.Count == 0 ? ingress.PayloadView : null;
            if (payload.HasValue || ingress.EarlyAdmission is not null)
            {
                var admission = Volatile.Read(ref _admission);
                if (admission is not null && !admission(ingress))
                    return false;
            }

            var ownsParts = false;
            if (payload is { } view)
            {
                parts = view.RetainMessages();
                ownsParts = true;
            }
            else if (ingress.EarlyAdmission is not null)
            {
                parts = ZLinkMessageParts.CopyAll(parts);
                ownsParts = true;
            }
            if (parts.Count == 0)
                return false;
            var actor = ingress.TargetActor.ToBackend();
            var flags = ingress.Reply is null ? 0u : 1u;
            var requestSource = pump.ResolveRequestSourceFence(
                ingress.SourceNodeRid,
                ingress.SourceNodeGeneration
            );
            var route = new ZLinkBackendActorRouteContext(
                ingress.OperationId,
                ingress.MessageFollowHopCount,
                ingress.TargetNodeGeneration,
                ingress.AuthorityOwnerGeneration,
                ingress.OwnerLeaseGeneration,
                ingress.ReplyRouteId,
                flags,
                DeadlineUnixMs: ingress.DeadlineUnixMs,
                IsBoundSessionRoute: ingress.BoundSession is not null,
                BoundSession: ingress.BoundSession
            )
            {
                WireMetadata = ingress.WireMetadata,
            };
            var backendParts = new ZLinkBackendActorPart[parts.Count];
            for (var index = 0; index < backendParts.Length; index++)
                backendParts[index] = new ZLinkBackendActorPart(
                    actor,
                    ingress.SourceNodeRid,
                    ingress.BoundSession is { } bound
                        ? RoutingId.From(bound.SourceSessionRid.Span)
                        : default,
                    ingress.ReplyRouteId,
                    flags,
                    parts[index],
                    index + 1 < backendParts.Length,
                    RouteContext: route,
                    SourceNodeGeneration: ingress.SourceNodeGeneration,
                    RequestSource: requestSource,
                    DirectReply: index == 0 ? ingress.Reply : null,
                    ApplicationMetadata: ingress.ApplicationMetadata
                );
            try
            {
                var accepted = handler(ingress, backendParts);
                if (!accepted && ownsParts)
                    ZLinkMessageParts.DisposeAll(parts);
                return accepted;
            }
            catch
            {
                if (ownsParts)
                    ZLinkMessageParts.DisposeAll(parts);
                throw;
            }
        }
    }

    //  Spec 32-framework-error-model:91-92 — an Ok terminal whose reply lacks
    //  the operation-specific completion cannot be processed: ProtocolError,
    //  never the coarse terminal map (MapTerminalResult(Ok) would land on
    //  InternalFailure). Only non-OK records use terminal/fine mapping.
    internal static ZLinkFrameworkErrorKind MapLifecycleFailure(
        int terminalResult,
        int failureErrno
    )
    {
        return terminalResult == (int)RequestResult.Ok
            ? ZLinkFrameworkErrorKind.ProtocolError
            : MapFrameworkErrorCode(terminalResult, failureErrno);
    }

    //  Shared ownership-aware remote-reply translator for spot/actor command
    //  replies. A remote target's owner/queue state (ActorLocationStale,
    //  RouteNotConnected, WorkerQueueFull, SpotMoving) is Unavailable; a fine
    //  failure code is classified precisely instead of collapsing into InternalFailure.
    private static ZLinkFrameworkErrorKind MapFrameworkErrorCode(
        int terminalResult,
        int failureErrno
    )
    {
        //  A fine failure code wins; otherwise the coarse remote terminal
        //  classifies (spec 32:81-118, 99-103).
        return MapFineFailureCode(failureErrno) ?? MapTerminalResult(terminalResult);
    }

    //  Single source of truth for the fine failure-code table lives in
    //  ZLinkRequestFailureMapper so the join/create/close classification
    //  here and the remote request-reply classification there cannot drift
    //  (spec 32-framework-error-model).
    private static ZLinkFrameworkErrorKind? MapFineFailureCode(int failureErrno) =>
        Messaging.ZLinkRequestFailureMapper.ClassifyFineFailure(failureErrno);

    //  Coarse remote-reply terminal fallback (spec 32:99-103): a terminal-only
    //  conflict/busy is the remote target's owner/queue state -> Unavailable.
    private static ZLinkFrameworkErrorKind MapTerminalResult(int terminalResult)
    {
        return (RequestResult)terminalResult switch
        {
            RequestResult.TimedOut => ZLinkFrameworkErrorKind.DeadlineExceeded,
            RequestResult.NotFound => ZLinkFrameworkErrorKind.NotFound,
            RequestResult.Terminated => ZLinkFrameworkErrorKind.ShuttingDown,
            RequestResult.ProtocolError => ZLinkFrameworkErrorKind.ProtocolError,
            RequestResult.Rejected => ZLinkFrameworkErrorKind.Rejected,
            RequestResult.Backpressured => ZLinkFrameworkErrorKind.DeadlineExceeded,
            RequestResult.Conflict or RequestResult.Busy or RequestResult.NotConnected =>
                ZLinkFrameworkErrorKind.Unavailable,
            RequestResult.InvalidArgument or RequestResult.InvalidState =>
                ZLinkFrameworkErrorKind.InvalidOperation,
            _ => ZLinkFrameworkErrorKind.InternalFailure,
        };
    }
}
