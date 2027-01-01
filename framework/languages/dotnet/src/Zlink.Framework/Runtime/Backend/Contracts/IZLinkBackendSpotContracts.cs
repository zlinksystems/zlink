using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Backend.Contracts;

internal delegate void ZLinkBackendRequestCallback(
    RequestResult result,
    IReadOnlyList<Message> reply
);

internal delegate void ZLinkBackendTerminalRequestCallback(
    RequestResult result,
    int failureErrno,
    IReadOnlyList<Message> reply
);

internal interface IZLinkBackendSpotNode : IAsyncDisposable
{
    Zlink.Framework.Runtime.Service.ZLinkManagedMeshNode RequestOperations { get; }

    void CancelApplicationWork() { }

    ValueTask ForceStopAsync(CancellationToken cancellationToken) => DisposeAsync();

    ValueTask DisposeAsync(Func<TimeSpan> getRemainingShutdownLinger) => DisposeAsync();

    void DisableShutdownLinger() { }

    // Observation-only: the existing tracer owns the live gate (spec 26/27).
    // Backends that re-encode relayed envelopes consult it so an Off host neither
    // validates nor copies inbound flow fields forward. Default keeps fakes
    // and gate-less standalone nodes on the historical always-on behavior.
    void SetFlowTracer(ZLinkMessageFlowTracer flow) { }

    // Logical Multicast target failures are observed at the MeshNode, where
    // the target RID and Core submit result are still available. Backends
    // without routed MeshNode support keep the default no-op.
    void SetDefaultRequestTimeout(TimeSpan timeout) { }

    void SetLogicalMulticastDispatchErrors(ZLinkDispatchErrorReporter reporter, string meshName) { }

    // Spec 30 §14 step 1: the host's shutdown admission seal is followed by
    // the mesh node, which then starts no new peer admission (Hello). Default
    // keeps fakes and gate-less standalone nodes admitting peers.
    void SetPeerAdmissionSealGate(Func<bool> sealedForShutdown) { }

    RoutingId RoutingId { get; }

    ZLinkPeerRouteObservation ObservePeerRoute(RoutingId target, ulong lifecycleGeneration = 0);

    void SetRoutingId(RoutingId routingId);

    void SetObjectRole(ZLinkMeshNodeObjectRole objectRole);

    void SetPublisherRoutingId(RoutingId routingId);

    void SetSubscriberRoutingId(RoutingId routingId);

    void SetRouterBind(string endpoint);

    void SetRouterAdvertisedEndpoint(string endpoint);

    void SetPubBind(string endpoint);

    // Adds a logical channel membership. Per spec 21-mesh-node §3 and the
    // IMeshNode contract, routing id + bind + at least one channel must be
    // configured before Start; call this before Start.
    void AddChannel(string channelName);

    // Sets a channel's load-balancing weight. Startup wiring calls this before
    // Start; the live runtime path (IZLinkRouteMeshRuntimeOptions, S8-02A) reuses
    // it after start (descriptor-revision bump, spec 21 §4).
    void SetChannelWeight(string channelName, uint weight);

    void PublishDraining();

    void ApplyRouterSocketConfig(ZLinkSocketConfig config) { }

    void SetRouterReceiveTimeout(TimeSpan? value) { }

    // Starts the node explicitly at the host-startup point after routing id,
    // bind and channels are applied (spec 21 §3). Idempotent.
    void Start();

    // Activates pull dispatch only after the framework has installed every
    // node, spot, Actor, and service-operation ingress owner. Idempotent.
    void ActivateIngress() { }

    void ConnectPeer(string endpoint);

    void ConnectPeer(
        RoutingId peerRid,
        string endpoint,
        string expectedSecurityIdentity =
            global::Zlink.Framework.Runtime.Service.ZLinkServiceSecurityIdentity.Plaintext
    );

    void SetPeerExpectation(
        RoutingId peerRid,
        string endpoint,
        string expectedSecurityIdentity,
        ulong expectedLifecycleGeneration
    );

    bool TryConnectPeerAuto(
        RoutingId? peerRid,
        string endpoint,
        string expectedSecurityIdentity,
        ulong? expectedLifecycleGeneration
    );

    void RemovePeerExpectation(RoutingId peerRid, string endpoint);

    void DisconnectPeer(string endpoint);

    // Removes a matching peer only while admission has not completed. This is
    // used when discovery removes a non-initiating target; an already admitted
    // transport remains subject to its own liveness and lifecycle rules.
    bool DisconnectPeerBeforeAdmission(
        RoutingId peerRid,
        string endpoint,
        ulong lifecycleGeneration
    )
    {
        return false;
    }

    // Retires an admitted peer lifetime by (RID, lifecycle generation). Core
    // queues a successor admission of the same RID behind this explicit
    // predecessor disconnect on every member that admitted the old lifetime.
    void DisconnectPeerLifetime(RoutingId peerRid, string endpoint, ulong lifecycleGeneration);

    IZLinkBackendSpot CreateSpot();

    IZLinkBackendSpot GetOrCreateSpot(string spotId, out bool created);

    IZLinkBackendSpot GetOrCreateReservedSpot(
        string spotId,
        ulong objectGeneration,
        ulong authorityOwnerGeneration,
        out bool created
    );

    void SetLocalActorAuthority(
        ZLinkBackendActorRef actor,
        ulong authorityOwnerGeneration,
        ZLinkRelocationOrigin? origin = null
    );

    ZLinkSpotNodeStatus Status();

    IReadOnlyList<ZLinkSpotNodePeerEntry> Peers();

    // Raw MeshNode status/peer snapshots (rid, generations, admission state)
    // backing the IZLinkRouteMeshRuntime monitoring surface (spec 50 §2).
    ulong LifecycleGeneration { get; }

    (
        MeshNodeState State,
        RoutingId RoutingId,
        IReadOnlyList<MeshNodePeer> Peers,
        IReadOnlyList<MeshPeerChannel>[] PeerChannels
    ) MeshTopology();

    MeshNodeStatus MeshStatus();

    MeshOperationId AllocateOperationId();

    IReadOnlyList<MeshNodePeer> MeshPeers();

    ZLinkRouteMeshTargetClassification ClassifyLiveRouterTarget(RoutingId targetRid);

    IReadOnlyList<MeshPeerChannel> MeshPeerChannels(RoutingId peerRid, ulong lifecycleGeneration);

    IMeshNodeMonitor OpenMeshMonitor(MeshMonitorEventMask events = MeshMonitorEventMask.All);

    IReadOnlyList<ZLinkSpotNodeSubjectEntry> Subjects();

    IZLinkBackendSpot EntrySpot();

    SubmitResult SendToNode(RoutingId targetNodeRid, IReadOnlyList<Message> parts, SendFlags flags);

    SubmitResult SendToNode(
        RoutingId targetNodeRid,
        IReadOnlyList<Message> parts,
        SendFlags flags,
        Pb.MetadataFrame? metadata,
        Action<Exception>? failureObserver = null
    )
    {
        if (failureObserver is not null)
            throw new NotSupportedException(
                "This MeshNode backend does not support node send failure observation."
            );
        if (metadata is not null)
            throw new NotSupportedException(
                "This MeshNode backend does not support node metadata."
            );
        return SendToNode(targetNodeRid, parts, flags);
    }

    ValueTask SendToNodeAsync(
        RoutingId targetNodeRid,
        IReadOnlyList<Message> parts,
        SendFlags flags,
        CancellationToken cancellationToken,
        Pb.MetadataFrame? metadata = default
    ) =>
        ValueTask.FromException(
            new NotSupportedException("This MeshNode backend does not support direct node sends.")
        );

    bool RequestToNode(
        RoutingId targetNodeRid,
        IReadOnlyList<Message> parts,
        ZLinkBackendRequestCallback callback,
        SendFlags flags,
        TimeSpan timeout,
        Pb.MetadataFrame? metadata = default
    )
    {
        throw new NotSupportedException("This MeshNode backend does not support node requests.");
    }

    ValueTask<ZLinkBackendRouteReceived> RequestToOwnerNodeAsync(
        RoutingId targetNodeRid,
        IReadOnlyList<Message> parts,
        TimeSpan timeout,
        CancellationToken cancellationToken
    ) =>
        ValueTask.FromException<ZLinkBackendRouteReceived>(
            new NotSupportedException("This MeshNode backend does not support owner node requests.")
        );

    ValueTask<TReply> RequestToNodeDirectAsync<TReply>(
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
        ValueTask.FromException<TReply>(
            receive(
                new NotSupportedException(
                    "This MeshNode backend does not support direct node requests."
                )
            )!
        );

    ZLinkBackendActorRef CreateActor(string actorId, Message createRequest);

    ZLinkBackendActorRef CreateReservedActor(
        string actorId,
        ulong objectGeneration,
        ulong authorityOwnerGeneration,
        Message createRequest
    ) =>
        throw new NotSupportedException(
            "This MeshNode backend does not support reservation-fenced Actor creation."
        );

    ZLinkBackendActorRef? ActorLookup(string actorId);

    bool JoinActor(
        ZLinkBackendActorRef actor,
        RoutingId destNodeRid,
        string destSpotId,
        Message message,
        ZLinkBackendRequestCallback callback,
        TimeSpan? timeout
    );

    bool JoinActor(
        ZLinkBackendActorRef actor,
        RoutingId destNodeRid,
        string destSpotId,
        IReadOnlyList<Message> parts,
        ActorJoinCallback callback,
        TimeSpan? timeout
    );

    bool JoinActorEntrySpot(
        ZLinkBackendActorRef actor,
        RoutingId destNodeRid,
        Message request,
        ActorJoinEntrySpotCallback callback,
        TimeSpan? timeout
    );

    ValueTask DestroyActorAsync(
        ZLinkBackendActorRef actor,
        TimeSpan timeout,
        CancellationToken cancellationToken
    );

    bool SendActorBoundSession(ZLinkBackendActorRef actor, IReadOnlyList<Message> parts);

    ValueTask SendActorBoundSessionAsync(
        ZLinkBackendActorRef actor,
        ulong expectedBindingGeneration,
        IReadOnlyList<Message> parts,
        CancellationToken cancellationToken
    ) =>
        ValueTask.FromException(
            new NotSupportedException(
                "This MeshNode backend does not support async bound-session sends."
            )
        );

    SubmitResult SendToActor(
        ZLinkBackendActorRef actor,
        IReadOnlyList<Message> parts,
        SendFlags flags
    );

    /// <summary>Consumes the original parts on success and failure.</summary>
    ValueTask SubmitActorPacketAsync(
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
    ) => throw new NotSupportedException("The backend does not support Actor packet submission.");

    ValueTask SendToActorAsync(
        ZLinkBackendActorRef actor,
        IReadOnlyList<Message> parts,
        SendFlags flags,
        CancellationToken cancellationToken
    )
    {
        ZLinkMessageParts.DisposeAll(parts);
        return ValueTask.FromException(
            new NotSupportedException("This MeshNode backend does not support direct Actor sends.")
        );
    }

    ValueTask<TReply> RequestToActorAsync<TReply>(
        ZLinkBackendActorRef actor,
        IReadOnlyList<Message> parts,
        TimeSpan? timeout,
        CancellationToken cancellationToken,
        Func<IReadOnlyList<Message>, TReply> decodeReply,
        Func<Exception, Exception> mapFailure,
        ZLinkRequestAdmission? requestAdmission = null,
        Action<Exception>? physicalFailure = null,
        Zlink.Framework.Runtime.Service.ZLinkManagedMeshNode.PendingOperation<TReply>? operation =
            null,
        Zlink.Framework.Runtime.Service.ZLinkManagedMeshNode? operationOwner = null
    );

    bool ReplyActorNoBind(
        ZLinkBackendActorRef actor,
        RoutingId sourceNodeRid,
        RoutingId sourceSessionRid,
        ulong requestId,
        uint flags,
        IReadOnlyList<Message> parts
    );

    bool ForwardActorBoundSessionPart(
        ZLinkBackendActorRef actor,
        RoutingId sourceNodeRid,
        RoutingId sourceSessionRid,
        Message message,
        bool hasMore
    );

    void CloseActorBoundSession(
        ZLinkBackendActorRef actor,
        TimeSpan timeout,
        CancellationToken cancellationToken
    );

    // Framework service command 47/48 target. Startup installs the production
    // Spot catalog + Location Store adapter before the MeshNode begins
    // receiving traffic.
    void SetUserSpotOperationTarget(IUserSpotOperationTarget target) =>
        throw new NotSupportedException(
            "This MeshNode backend does not support User Spot service operations."
        );

    void SetActorCreateOperationTarget(IActorCreateOperationTarget target) =>
        throw new NotSupportedException(
            "This MeshNode backend does not support Actor create service operations."
        );

    void SetActorDestroyOperationTarget(IActorDestroyOperationTarget target) =>
        throw new NotSupportedException(
            "This MeshNode backend does not support Actor destroy service operations."
        );

    void SetInstanceSpotActivationTarget(IInstanceSpotActivationTarget target) =>
        throw new NotSupportedException(
            "This MeshNode backend does not support Instance Spot activation."
        );

    ValueTask<IReadOnlyList<Message>> ActivateInstanceSpotAsync(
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
        throw new NotSupportedException(
            "This MeshNode backend does not support Instance Spot activation."
        );

    ValueTask<(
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
    ) => throw new NotSupportedException();

    ValueTask<(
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
    ) => throw new NotSupportedException();

    ValueTask<UserSpotCloseCompletion> CloseUserSpotAsync(
        RoutingId targetNodeRid,
        UserSpotCloseFence target,
        ulong deadlineUnixMs,
        TimeSpan timeout,
        CancellationToken cancellationToken
    ) => throw new NotSupportedException();

    ValueTask SendActorDestroyAsync(
        ZLinkBackendActorRef actor,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration,
        CancellationToken cancellationToken
    ) => throw new NotSupportedException();

    // Registers the handler the node dispatch pump invokes for node-addressed
    // (NodeSend/NodeRequest) and channel-addressed (ChannelSend/ChannelRequest)
    // records, so the MeshNode builder's registered route/channel handlers receiver
    // inbound traffic. Requests reply through the record's held reply token.
    void OnNodeRoute(
        Func<IReadOnlyList<ZLinkBackendRouteReceived>, CancellationToken, ValueTask> handler,
        ZLinkRuntimeTaskRunner taskRunner
    );

    SubmitResult SendBoundSessionToNode(
        RoutingId target,
        ulong generation,
        IReadOnlyList<ReadOnlyMemory<byte>> wire
    ) => throw new NotSupportedException();

    ValueTask SendBoundSessionToNodeAsync(
        RoutingId target,
        ulong generation,
        IReadOnlyList<ReadOnlyMemory<byte>> wire,
        CancellationToken cancellationToken
    ) => throw new NotSupportedException();
}

internal interface IZLinkBackendRelocationReplyRelay
{
    void SetRelocationReplyRelayTarget(IRelocationReplyRelayTarget target);

    ZLinkRelocationReplyCompletion TryCompleteRelocationReply(
        ZLinkServiceWireCodec.ReplyRelayRecord relay,
        IReadOnlyList<Message> payload
    );

    ValueTask<ZLinkServiceWireCodec.ReplyRelayAckRecord> RelayRelocationReplyAsync(
        RoutingId targetNodeRid,
        ZLinkServiceWireCodec.ReplyRelayRecord relay,
        ZLinkServiceWireCodec.RequestSourceFence expectedSource,
        IReadOnlyList<Message> payload,
        TimeSpan timeout,
        CancellationToken cancellationToken
    );
}

internal interface IZLinkBackendCanonicalRelocation
{
    void SetCanonicalRelocationTarget(ICanonicalRelocationTarget target);

    ValueTask<ZLinkServiceWireCodec.RelocationReadyRecord> PrepareCanonicalRelocationAsync(
        RoutingId targetNodeRid,
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        ZLinkRelocationTransferPayload payload,
        TimeSpan timeout,
        CancellationToken cancellationToken,
        ZLinkRequestAdmission? requestAdmission = null
    );

    ValueTask SendCanonicalActorLeftAsync(
        RoutingId targetNodeRid,
        Pb.ActorLeft command,
        CancellationToken cancellationToken
    );

    ValueTask SendCanonicalRelocationDataAsync(
        RoutingId targetNodeRid,
        ZLinkServiceWireCodec.RelocationDataRecord data,
        CancellationToken cancellationToken
    );

    ValueTask SendCanonicalRelocationCutoverAsync(
        RoutingId targetNodeRid,
        ZLinkServiceWireCodec.RelocationCutoverRecord cutover,
        CancellationToken cancellationToken
    );
}

internal interface IZLinkBackendSessionRelocationBarrier
{
    void SetSessionRelocationBarrierTarget(ISessionRelocationBarrierTarget target);

    void CompleteSessionRelocation(Guid relocationId);

    ValueTask<ZLinkServiceWireCodec.SessionRelocationSealedRecord> SealSessionRelocationAsync(
        RoutingId sessionOwnerNodeRid,
        ZLinkServiceWireCodec.SessionRelocationSealRecord seal,
        TimeSpan timeout,
        CancellationToken cancellationToken
    );

    ValueTask RouteSessionRelocationAsync(
        RoutingId sessionOwnerNodeRid,
        ZLinkServiceWireCodec.SessionRelocationRouteRecord route,
        CancellationToken cancellationToken
    );
}

internal interface IZLinkBackendSpot : IAsyncDisposable
{
    RoutingId RoutingId { get; }

    // Core lifecycle generation of this spot activation — the value peers
    // must present on spot-addressed submits, published through the spot's
    // location row.
    ulong LifecycleGeneration { get; }

    void SetRoutingId(RoutingId routingId);

    void SetSubscription(string channelName, string topic);

    ZLinkBackendSubscribeMessage? Subscribe(RecvFlags flags);

    ZLinkBackendRouteReceived? RecvRoute(RecvFlags flags);

    void OnDispatchEvent(
        Func<
            ZLinkBackendSpotDispatchInfo,
            (ValueTask Completion, Func<CancellationToken, ValueTask>? Drain)
        > handler
    );

    //  Submit surfaces return the binding SubmitResult (not a flattened bool)
    //  so the exact call contract can report Backpressured, TargetNotFound and
    //  RouteNotConnected distinctly; `metadata` is the canonical application
    //  metadata frame (05-route-mesh §6), empty when the call set none.
    bool RequestToChannel(
        string channelName,
        Message message,
        ZLinkBackendRequestCallback callback,
        SendFlags flags,
        TimeSpan? timeout,
        Pb.MetadataFrame? metadata
    );

    bool RequestToChannel(
        string channelName,
        IReadOnlyList<Message> parts,
        ZLinkBackendRequestCallback callback,
        SendFlags flags,
        TimeSpan? timeout,
        Pb.MetadataFrame? metadata
    );

    SubmitResult SendToChannel(
        string channelName,
        Message message,
        SendFlags flags,
        Pb.MetadataFrame? metadata
    );

    SubmitResult SendToChannel(
        string channelName,
        IReadOnlyList<Message> parts,
        SendFlags flags,
        Pb.MetadataFrame? metadata
    );

    ValueTask SendToChannelAsync(
        string channelName,
        IReadOnlyList<Message> parts,
        SendFlags flags,
        CancellationToken cancellationToken,
        Pb.MetadataFrame? metadata = default
    ) =>
        ValueTask.FromException(
            new NotSupportedException("This Spot backend does not support direct channel sends.")
        );

    ValueTask<ZLinkBackendRouteReceived> RequestToChannelAsync(
        string channelName,
        IReadOnlyList<Message> parts,
        SendFlags flags,
        TimeSpan timeout,
        CancellationToken cancellationToken,
        Pb.MetadataFrame? metadata = default,
        ZLinkRequestAdmission? requestAdmission = null
    ) =>
        ValueTask.FromException<ZLinkBackendRouteReceived>(
            new NotSupportedException("This Spot backend does not support direct channel requests.")
        );

    void Publish(
        string channelName,
        string topic,
        Message message,
        SendFlags flags,
        Pb.MetadataFrame? metadata
    );

    void Publish(
        string channelName,
        string topic,
        IReadOnlyList<Message> parts,
        SendFlags flags,
        Pb.MetadataFrame? metadata
    );

    //  `spotGeneration` is the target Spot lifecycle generation from the
    //  resolved handle snapshot; the Core contract rejects 0 (03-spot §5).
    SubmitResult SendToSpot(
        RoutingId targetRid,
        string spotId,
        ulong spotGeneration,
        Message message,
        SendFlags flags,
        Pb.MetadataFrame? metadata
    );

    SubmitResult SendToSpot(
        RoutingId targetRid,
        string spotId,
        ulong spotGeneration,
        IReadOnlyList<Message> parts,
        SendFlags flags,
        Pb.MetadataFrame? metadata
    );

    ValueTask SendToSpotAsync(
        RoutingId targetRid,
        string spotId,
        ulong spotGeneration,
        IReadOnlyList<Message> parts,
        SendFlags flags,
        CancellationToken cancellationToken,
        Pb.MetadataFrame? metadata = default,
        Pb.InstanceRouteV1.Types.Case1? readyRoute = null
    ) =>
        ValueTask.FromException(
            new NotSupportedException("This Spot backend does not support direct Spot sends.")
        );

    ValueTask<ZLinkBackendRouteReceived> RequestToSpotAsync(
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
        ValueTask.FromException<ZLinkBackendRouteReceived>(
            new NotSupportedException("This Spot backend does not support direct Spot requests.")
        );

    bool RequestToSpot(
        RoutingId targetRid,
        string spotId,
        ulong spotGeneration,
        Message message,
        ZLinkBackendRequestCallback callback,
        SendFlags flags,
        TimeSpan? timeout,
        Pb.MetadataFrame? metadata
    );

    bool RequestToSpot(
        RoutingId targetRid,
        string spotId,
        ulong spotGeneration,
        IReadOnlyList<Message> parts,
        ZLinkBackendRequestCallback callback,
        SendFlags flags,
        TimeSpan? timeout,
        Pb.MetadataFrame? metadata
    );

    ZLinkBackendActorJoinRequest? RecvActorJoin(RecvFlags flags);

    ZLinkBackendSpotActorLifecycleEvent? RecvActorLifecycle(RecvFlags flags);

    void ReplyActorJoin(ZLinkBackendActorJoinRequest request, int joinResultCode, Message reply);

    void ReplyActorJoin(
        ZLinkBackendActorJoinRequest request,
        int joinResultCode,
        IReadOnlyList<Message> parts
    );
}

internal interface IZLinkBackendSpotMessageFollower
{
    ValueTask MessageFollowSendToSpotAsync(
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
    );

    bool MessageFollowRequestToSpot(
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
        ZLinkBackendTerminalRequestCallback callback,
        SendFlags flags,
        TimeSpan? timeout,
        Pb.MetadataFrame? metadata
    );
}
