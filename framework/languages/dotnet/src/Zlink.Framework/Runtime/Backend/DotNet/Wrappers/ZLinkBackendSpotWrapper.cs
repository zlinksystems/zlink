using Zlink.Framework.Runtime.Backend.DotNet.Mappings;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Backend.DotNet.Wrappers;

// RouteMesh 10.0.0 spot seam over the binding ISpot plus the node dispatch pump.
// Inbound route/subscribe/actor-join/lifecycle records are pulled from the pump's
// per-spot queues (fed by the node DrainReady loop); outbound requests register
// their reply correlation before managed submit.
internal sealed class ZLinkBackendSpotWrapper
    : IZLinkBackendSpot,
        IZLinkBackendSpotMessageFollower,
        IZLinkBackendAuthorityObserver
{
    private readonly IMeshNode _node;
    private readonly ISpot _spot;
    private readonly ZLinkMeshDispatchPump _pump;
    private readonly ZLinkMeshCompletionTable _completions;

    // Replaced once, when the next incarnation takes over this registration.
    private volatile ZLinkMeshDispatchPump.SpotDispatchState _state;

    public ZLinkBackendSpotWrapper(
        IMeshNode node,
        ISpot spot,
        ZLinkMeshDispatchPump pump,
        ZLinkMeshCompletionTable completions,
        ZLinkSpotSubscriptionTracker? subscriptions = null
    )
    {
        _node = node;
        _spot = spot;
        _pump = pump;
        _completions = completions;
        _subscriptions = subscriptions;
        _state = pump.RegisterSpot(ZLinkSpotId.FromNativeRoutingId(spot.RoutingId));
    }

    private readonly ZLinkSpotSubscriptionTracker? _subscriptions;

    public RoutingId RoutingId => _spot.RoutingId;

    private string SpotId => ZLinkSpotId.FromNativeRoutingId(_spot.RoutingId);

    public ulong LifecycleGeneration => _spot.Status().LifecycleGeneration;

    public void SetLocalOwnerLeaseGeneration(ulong ownerLeaseGeneration) =>
        RequireManagedNode().SetLocalOwnerLeaseGeneration(ownerLeaseGeneration);

    public void ObserveActorAuthority(
        ZLinkBackendActorRef actor,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration
    )
    {
        RequireManagedNode()
            .ObserveActorAuthority(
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
        RequireManagedNode()
            .ObserveSpotAuthority(
                nodeRid,
                spotId,
                objectGeneration,
                targetNodeGeneration,
                authorityOwnerGeneration,
                ownerLeaseGeneration
            );
    }

    private ZLinkManagedMeshNode RequireManagedNode() =>
        _node as ZLinkManagedMeshNode
        ?? throw new InvalidOperationException(
            "Authority fencing requires the Framework managed MeshNode."
        );

    private ActorRef ToNativeActor(ZLinkBackendActorRef actor) =>
        actor.ToNative(RequireManagedNode().MeshName);

    internal ISpot NativeSpot => _spot;

    internal void SetAuthorityOwnerGeneration(ulong authorityOwnerGeneration) =>
        ((ZLinkManagedSpot)_spot).AuthorityOwnerGeneration = authorityOwnerGeneration;

    internal void SetInstanceSpotFollowRoute(
        Func<ZLinkServiceWireCodec.StatefulRecord, ZLinkSpotMessageFollow?> lookup
    ) => ((ZLinkManagedSpot)_spot).SetInstanceSpotFollowRoute(lookup);

    internal bool TryForwardInstanceSpot(
        ZLinkBackendRouteReceived received,
        RoutingId sourceRid,
        ZLinkSpotMessageFollow route
    ) =>
        RequireManagedNode()
            .TryForwardInstanceSpot(
                sourceRid,
                received.SourceNodeGeneration,
                received.SpotId,
                SpotId,
                received.MessageFollowHopCount,
                received.WireMetadata,
                ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload(received.Parts),
                route
            );

    // The next incarnation takes over this registration and what waits in it (spec
    // 06-spot-address-messaging §7 step 3). Later messages wait there until it attaches its
    // dispatch. This wrapper keeps an unregistered state, so its disposal releases nothing
    // of the next incarnation.
    internal ZLinkBackendSpotWrapper Reincarnate(
        ulong objectGeneration,
        ulong authorityOwnerGeneration
    )
    {
        var next = new ZLinkBackendSpotWrapper(
            _node,
            RequireManagedNode()
                .ReincarnateSpot(
                    (ZLinkManagedSpot)_spot,
                    objectGeneration,
                    authorityOwnerGeneration
                ),
            _pump,
            _completions,
            _subscriptions
        );
        _state = new ZLinkMeshDispatchPump.SpotDispatchState();
        return next;
    }

    // Entry Spot identity is assigned after the MeshNode creates its reserved
    // node-rid key. The managed ISpot owns the catalog rekey, so the backend
    // wrapper must forward this lifecycle operation instead of dropping it.
    public void SetRoutingId(RoutingId routingId)
    {
        var previousSpotId = SpotId;
        var currentSpotId = ZLinkSpotId.FromNativeRoutingId(routingId);
        ZLinkSpotId.Require(currentSpotId, nameof(routingId));
        _pump.RekeySpot(previousSpotId, currentSpotId, _state);
        try
        {
            _spot.SetRoutingId(routingId);
        }
        catch
        {
            _pump.RekeySpot(currentSpotId, previousSpotId, _state);
            throw;
        }
    }

    public void SetSubscription(string channelName, string topic)
    {
        _spot.SetSubscription(channelName, topic);
        _subscriptions?.Add(SpotId, channelName, topic);
    }

    public void ClearSubscriptions()
    {
        _subscriptions?.RemoveSpot(SpotId);
        ((ZLinkManagedSpot)_spot).ClearSubscriptions();
    }

    public ZLinkBackendSubscribeMessage? Subscribe(RecvFlags flags)
    {
        return _state.Subscriptions.TryDequeue(out var message) ? message : null;
    }

    public ZLinkBackendRouteReceived? RecvRoute(RecvFlags flags)
    {
        return _state.Routes.TryDequeue(out var route) ? route : null;
    }

    public void OnDispatchEvent(
        Func<
            ZLinkBackendSpotDispatchInfo,
            (ValueTask Completion, Func<CancellationToken, ValueTask>? Drain)
        > handler
    )
    {
        _pump.SetDispatchHandler(SpotId, handler);
    }

    public bool RequestToChannel(
        string channelName,
        Message message,
        ZLinkBackendRequestCallback callback,
        SendFlags flags,
        TimeSpan? timeout,
        Pb.MetadataFrame? metadata
    )
    {
        return RequestToChannel(channelName, new[] { message }, callback, flags, timeout, metadata);
    }

    public bool RequestToChannel(
        string channelName,
        IReadOnlyList<Message> parts,
        ZLinkBackendRequestCallback callback,
        SendFlags flags,
        TimeSpan? timeout,
        Pb.MetadataFrame? metadata
    )
    {
        var submit = _spot.RequestToChannel(
            channelName,
            parts,
            callback,
            timeout ?? default,
            flags,
            metadata
        );
        return AcceptChannelRequestSubmit(submit, $"channel '{channelName}'");
    }

    public SubmitResult SendToChannel(
        string channelName,
        Message message,
        SendFlags flags,
        Pb.MetadataFrame? metadata
    )
    {
        return _spot.SendToChannel(channelName, new[] { message }, flags, metadata);
    }

    public SubmitResult SendToChannel(
        string channelName,
        IReadOnlyList<Message> parts,
        SendFlags flags,
        Pb.MetadataFrame? metadata
    )
    {
        return _spot.SendToChannel(channelName, parts, flags, metadata);
    }

    public ValueTask SendToChannelAsync(
        string channelName,
        IReadOnlyList<Message> parts,
        SendFlags flags,
        CancellationToken cancellationToken,
        Pb.MetadataFrame? metadata = default
    ) =>
        RequireManagedNode()
            .SendToChannelDirectAsync(
                SpotId,
                channelName,
                parts,
                flags,
                metadata,
                cancellationToken
            );

    public ValueTask<ZLinkBackendRouteReceived> RequestToChannelAsync(
        string channelName,
        IReadOnlyList<Message> parts,
        SendFlags flags,
        TimeSpan timeout,
        CancellationToken cancellationToken,
        Pb.MetadataFrame? metadata = default,
        ZLinkRequestAdmission? requestAdmission = null
    ) =>
        RequireManagedNode()
            .RequestToChannelDirectAsync(
                SpotId,
                channelName,
                parts,
                flags,
                metadata,
                timeout,
                cancellationToken,
                requestAdmission: requestAdmission
            );

    public void Publish(
        string channelName,
        string topic,
        Message message,
        SendFlags flags,
        Pb.MetadataFrame? metadata
    )
    {
        _spot.Publish(channelName, topic, new[] { message }, flags, metadata);
    }

    public void Publish(
        string channelName,
        string topic,
        IReadOnlyList<Message> parts,
        SendFlags flags,
        Pb.MetadataFrame? metadata
    )
    {
        _spot.Publish(channelName, topic, parts, flags, metadata);
    }

    public SubmitResult SendToSpot(
        RoutingId targetRid,
        string spotId,
        ulong spotGeneration,
        Message message,
        SendFlags flags,
        Pb.MetadataFrame? metadata
    )
    {
        return _spot.SendToSpot(
            targetRid,
            spotId,
            spotGeneration,
            new[] { message },
            flags,
            metadata
        );
    }

    public SubmitResult SendToSpot(
        RoutingId targetRid,
        string spotId,
        ulong spotGeneration,
        IReadOnlyList<Message> parts,
        SendFlags flags,
        Pb.MetadataFrame? metadata
    )
    {
        return _spot.SendToSpot(targetRid, spotId, spotGeneration, parts, flags, metadata);
    }

    public ValueTask SendToSpotAsync(
        RoutingId targetRid,
        string spotId,
        ulong spotGeneration,
        IReadOnlyList<Message> parts,
        SendFlags flags,
        CancellationToken cancellationToken,
        Pb.MetadataFrame? metadata = default,
        Pb.InstanceRouteV1.Types.Case1? readyRoute = null
    ) =>
        RequireManagedNode()
            .SendToSpotDirectAsync(
                SpotId,
                targetRid,
                spotId,
                spotGeneration,
                parts,
                flags,
                metadata,
                cancellationToken,
                readyRoute
            );

    public ValueTask<ZLinkBackendRouteReceived> RequestToSpotAsync(
        RoutingId targetRid,
        string spotId,
        ulong spotGeneration,
        IReadOnlyList<Message> parts,
        SendFlags flags,
        TimeSpan timeout,
        CancellationToken cancellationToken,
        Pb.MetadataFrame? metadata = default,
        Pb.InstanceRouteV1.Types.Case1? readyRoute = null,
        ZLinkRequestAdmission? requestAdmission = null
    ) =>
        RequireManagedNode()
            .RequestToSpotDirectAsync(
                SpotId,
                targetRid,
                spotId,
                spotGeneration,
                parts,
                flags,
                metadata,
                timeout,
                cancellationToken,
                readyRoute,
                requestAdmission: requestAdmission
            );

    public bool RequestToSpot(
        RoutingId targetRid,
        string spotId,
        ulong spotGeneration,
        Message message,
        ZLinkBackendRequestCallback callback,
        SendFlags flags,
        TimeSpan? timeout,
        Pb.MetadataFrame? metadata
    )
    {
        return RequestToSpot(
            targetRid,
            spotId,
            spotGeneration,
            new[] { message },
            callback,
            flags,
            timeout,
            metadata
        );
    }

    public bool RequestToSpot(
        RoutingId targetRid,
        string spotId,
        ulong spotGeneration,
        IReadOnlyList<Message> parts,
        ZLinkBackendRequestCallback callback,
        SendFlags flags,
        TimeSpan? timeout,
        Pb.MetadataFrame? metadata
    )
    {
        var correlationId = _node.AllocateOperationId();
        var submit = _completions.RegisterRequestBeforeSubmit(
            correlationId,
            callback,
            id =>
                _spot.RequestToSpot(
                    targetRid,
                    spotId,
                    spotGeneration,
                    parts,
                    id,
                    timeout ?? default,
                    flags,
                    metadata
                )
        );
        return AcceptRequestSubmit(submit, $"SPOT '{spotId}' on node '{targetRid}'");
    }

    public ValueTask MessageFollowSendToSpotAsync(
        RoutingId targetRid,
        string spotId,
        ulong spotGeneration,
        MeshOperationId operationId,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration,
        byte messageFollowHopCount,
        IReadOnlyList<Message> parts,
        Pb.MetadataFrame? metadata,
        CancellationToken cancellationToken
    ) =>
        RequireManagedNode()
            .MessageFollowSendToSpotAsync(
                SpotId,
                targetRid,
                spotId,
                spotGeneration,
                operationId,
                targetNodeGeneration,
                authorityOwnerGeneration,
                ownerLeaseGeneration,
                messageFollowHopCount,
                parts,
                metadata,
                cancellationToken
            );

    public bool MessageFollowRequestToSpot(
        RoutingId targetRid,
        string spotId,
        ulong spotGeneration,
        MeshOperationId operationId,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration,
        byte messageFollowHopCount,
        ulong deadlineUnixMs,
        IReadOnlyList<Message> parts,
        ZLinkBackendRequestCallback callback,
        SendFlags flags,
        TimeSpan? timeout,
        Pb.MetadataFrame? metadata
    )
    {
        var correlationId = _node.AllocateOperationId();
        var submit = _completions.RegisterRequestBeforeSubmit(
            correlationId,
            callback,
            id =>
                RequireManagedNode()
                    .MessageFollowRequestToSpot(
                        SpotId,
                        targetRid,
                        spotId,
                        spotGeneration,
                        operationId,
                        targetNodeGeneration,
                        authorityOwnerGeneration,
                        ownerLeaseGeneration,
                        messageFollowHopCount,
                        deadlineUnixMs,
                        parts,
                        id,
                        timeout ?? default,
                        flags,
                        metadata
                    )
        );
        return AcceptRequestSubmit(
            submit,
            $"Message Follow for Spot '{spotId}' on node '{targetRid}'"
        );
    }

    // Terminal admission failures (NotFound, InvalidState, ...) surface to the
    // caller. Backpressured remains non-terminal only for the binding's accepted
    // async operation; its completion is owned by the binding.
    private static bool AcceptRequestSubmit(SubmitResult submit, string targetDescription)
    {
        return submit switch
        {
            SubmitResult.Ok => true,
            SubmitResult.Backpressured => false,
            SubmitResult.NotConnected => throw new ZlinkSubmitException(
                ZlinkSubmitException.ErrorCode.NotConnected
            ),
            _ => throw ZLinkSubmitFailureMapper.CreateException(submit, targetDescription),
        };
    }

    private static bool AcceptChannelRequestSubmit(SubmitResult submit, string targetDescription)
    {
        return submit switch
        {
            SubmitResult.Ok => true,
            SubmitResult.Backpressured => false,
            SubmitResult.NotConnected => throw ZLinkSubmitFailureMapper.CreateChannelException(
                submit,
                targetDescription
            ),
            _ => throw ZLinkSubmitFailureMapper.CreateChannelException(submit, targetDescription),
        };
    }

    public ZLinkBackendActorJoinRequest? RecvActorJoin(RecvFlags flags)
    {
        return _state.ActorJoins.TryDequeue(out var request) ? request : null;
    }

    public ZLinkBackendSpotActorLifecycleEvent? RecvActorLifecycle(RecvFlags flags)
    {
        return _state.Lifecycles.TryDequeue(out var lifecycle) ? lifecycle : null;
    }

    public void ReplyActorJoin(
        ZLinkBackendActorJoinRequest request,
        int joinResultCode,
        Message reply
    )
    {
        RequireMeshRequest(request).ReplyJoin(joinResultCode, new[] { reply });
    }

    public void ReplyActorJoin(
        ZLinkBackendActorJoinRequest request,
        int joinResultCode,
        IReadOnlyList<Message> parts
    )
    {
        RequireMeshRequest(request).ReplyJoin(joinResultCode, parts);
    }

    private static ZLinkMeshActorJoinRequest RequireMeshRequest(
        ZLinkBackendActorJoinRequest request
    ) =>
        request as ZLinkMeshActorJoinRequest
        ?? throw new InvalidOperationException("Expected a MeshNode actor join request.");

    public async ValueTask DisposeAsync()
    {
        var spotId = SpotId;
        var failures = new ZLinkFailureCollector();
        await failures.CaptureAsync(_spot.DisposeAsync).ConfigureAwait(false);
        await failures
            .CaptureAsync(() => _pump.UnregisterSpotAsync(spotId, _state))
            .ConfigureAwait(false);
        failures.ThrowIfAny();
    }
}
