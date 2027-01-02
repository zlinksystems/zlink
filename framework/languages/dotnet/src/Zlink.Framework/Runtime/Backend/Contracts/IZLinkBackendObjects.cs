using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Service;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Backend.Contracts;

internal enum ZLinkBackendSpotDispatchEvent
{
    Internal = 0,
    RouteReadable = 1,
    ChannelReplyReadable = 2,
    ActorJoinReadable = 3,
    ActorReadable = 4,
    SubscribeReadable = 5,
    ActorLifecycleReadable = 6,
}

internal enum ZLinkBackendActorLifecycleEventKind
{
    Joined = 1,
    Left = 2,
    Disconnected = 3,
}

internal readonly record struct ZLinkBackendActorRef(
    RoutingId NodeRid,
    string ActorId,
    ulong Generation
);

internal interface IZLinkBackendAuthorityObserver
{
    void SetLocalOwnerLeaseGeneration(ulong ownerLeaseGeneration);

    void ObserveActorAuthority(
        ZLinkBackendActorRef actor,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration
    );

    void ObserveSpotAuthority(
        RoutingId nodeRid,
        string spotId,
        ulong objectGeneration,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration
    );
}

internal interface IZLinkBackendRequestSourceFenceObserver
{
    void SetLocalRequestSourceFence(ZLinkServiceWireCodec.RequestSourceFence source);

    void ObserveRequestSourceFence(ZLinkServiceWireCodec.RequestSourceFence source);

    ZLinkServiceWireCodec.RequestSourceFence? ResolveRequestSourceFence(
        RoutingId sourceNodeRid,
        ulong sourceNodeGeneration
    );

    bool HasRequestSourceAcceptance => false;

    void SetRequestSourceAcceptance(IZLinkBackendRequestSourceAcceptance acceptance);

    /// <summary>
    /// Reads the source request owner values once when this owner first accepts a request
    /// (Location runtime §9.3). Returns null when the admitted sender has no live descriptor.
    /// </summary>
    ValueTask<ZLinkServiceWireCodec.RequestSourceFence?> AcceptRequestSourceAsync(
        RoutingId sourceNodeRid,
        ulong sourceNodeGeneration,
        CancellationToken cancellationToken
    );
}

/// <summary>
/// Validates a polled source descriptor, or reads the Store once when the polled descriptors do not
/// contain the sender (Session·Actor binding §4, Location runtime §4.1).
/// </summary>
internal interface IZLinkBackendRequestSourceAcceptance
{
    bool UsesRememberedPeerOwners => false;

    ZLinkServiceWireCodec.RequestSourceFence? TryGetRemembered(
        RoutingId sourceNodeRid,
        ulong sourceNodeGeneration
    ) => null;

    ValueTask<ZLinkServiceWireCodec.RequestSourceFence?> AcceptAsync(
        ZLinkServiceWireCodec.RequestSourceFence? polled,
        RoutingId sourceNodeRid,
        ulong sourceNodeGeneration,
        CancellationToken cancellationToken
    );
}

internal interface IZLinkBackendLocalActorAuthorityReader
{
    bool TryGetLocalActorAuthority(
        ZLinkBackendActorRef actor,
        out ulong authorityOwnerGeneration,
        out ulong ownerLeaseGeneration
    );
}

// The canonical command-28 transport is deliberately narrower than the
// relocation workflow.  Its candidate contains only the schema body and the
// optional application payload; transfer and completion identities remain in
// the host's local relocation bookkeeping.
internal readonly record struct ZLinkBackendCanonicalActorJoinRequest(
    ZLinkBackendActorRef Actor,
    ulong ActorNodeGeneration,
    ulong ActorAuthorityOwnerGeneration,
    ulong ActorOwnerLeaseGeneration,
    bool Entry,
    RoutingId TargetNodeRid,
    string TargetSpotId,
    ulong TargetSpotGeneration,
    ulong TargetNodeGeneration,
    ulong TargetAuthorityOwnerGeneration,
    ulong TargetOwnerLeaseGeneration,
    string PacketName,
    string ContentType,
    ReadOnlyMemory<byte> ApplicationPayload
);

internal interface IZLinkBackendCanonicalActorJoin
{
    // False is an ordinary capability/authority fallback decision.  The
    // caller retains the established JSON admission path in that case.
    bool CanRequestCanonicalActorJoin(ZLinkBackendCanonicalActorJoinRequest request);

    bool RequestCanonicalActorJoin(
        ZLinkBackendCanonicalActorJoinRequest request,
        ActorJoinCallback callback,
        TimeSpan? timeout,
        out ulong correlation
    );
}

internal readonly record struct ZLinkBackendActorJoinResult(
    RequestResult Result,
    int JoinResultCode,
    ZLinkBackendActorRef Actor,
    string JoinedSpotId,
    ulong JoinEpoch,
    uint Flags,
    //  Fine failure code (Pb.FrameworkErrorCode) from the join
    //  reply header, 0 (None) on success or when the reply carried no fine code.
    //  Defaulted so existing/test constructors need not thread it.
    int FailureErrno = 0,
    ulong JoinedSpotGeneration = 0,
    string ReplyContentType = ""
);

internal readonly record struct ZLinkBackendActorJoinEntrySpotResult(
    RequestResult Result,
    int JoinResultCode,
    ZLinkBackendActorRef Actor,
    RoutingId TargetNodeRid,
    string JoinedSpotId,
    ulong JoinEpoch,
    uint Flags,
    int FailureErrno = 0
);

internal delegate void ActorJoinCallback(
    ZLinkBackendActorJoinResult result,
    IReadOnlyList<Message> parts
);

internal delegate void ActorJoinEntrySpotCallback(
    ZLinkBackendActorJoinEntrySpotResult result,
    IReadOnlyList<Message> parts
);

internal readonly record struct ZLinkBackendSpotActorLifecycleInfo(
    ZLinkBackendActorRef? PreviousActor,
    ZLinkBackendActorRef? CurrentActor,
    string? PreviousSpotId,
    string? CurrentSpotId,
    ulong JoinEpoch,
    uint Flags
);

internal readonly record struct ZLinkBackendSpotActorLifecycleEvent(
    ZLinkBackendActorLifecycleEventKind Kind,
    ZLinkBackendSpotActorLifecycleInfo Info,
    ZLinkApplicationJobQueueLease? ApplicationJobAdmission = null
);

internal readonly record struct ZLinkBackendActorRouteContext(
    MeshOperationId OperationId,
    byte MessageFollowHopCount,
    ulong TargetNodeGeneration,
    ulong AuthorityOwnerGeneration,
    ulong OwnerLeaseGeneration,
    ulong ReplyRequestId = 0,
    uint ReplyFlags = 0,
    string? ReplyCapability = null,
    ulong DeadlineUnixMs = 0,
    bool IsBoundSessionRoute = false,
    Protocol.ServiceWireV1.BoundSessionTail? BoundSession = null
)
{
    internal Protocol.ServiceWireV1.MetadataFrame? WireMetadata { get; init; }

    internal bool IsDisconnectNotification { get; init; }

    internal ZLinkServiceWireCodec.ReceivedWireDeadline? RequestDeadline { get; init; }

    internal bool HasResolvedRequestDeadline { get; init; }

    internal bool IsDirectRoute => OperationId != default && !IsBoundSessionRoute;
}

internal sealed record ZLinkBackendActorPart(
    ZLinkBackendActorRef Actor,
    RoutingId SourceNodeRid,
    RoutingId SourceSessionRid,
    ulong RequestId,
    uint Flags,
    Message Message,
    bool More,
    ZLinkBackendActorRef? ReplyActor = null,
    ZLinkBackendActorRouteContext RouteContext = default,
    ulong SourceNodeGeneration = 0,
    ZLinkServiceWireCodec.RequestSourceFence? RequestSource = null,
    Func<IReadOnlyList<Message>, SubmitResult>? DirectReply = null,
    ReadOnlyMemory<byte> ApplicationMetadata = default
);

internal interface IZLinkBackendActorMessageFollowIngress
{
    void SetActorMessageFollowIngressAdmission(Func<ActorMessageFollowIngress, bool> admission);

    void SetActorMessageFollowIngressHandler(
        Func<ActorMessageFollowIngress, IReadOnlyList<ZLinkBackendActorPart>, bool> handler
    );
}

internal interface IZLinkBackendMessageFollowNotifications
{
    void SetMessageFollowNotificationHandler(
        Action<RoutingId, ZLinkServiceWireCodec.MessageFollowRecord> handler
    );

    bool TrySendMessageFollowNotification(
        RoutingId targetNodeRid,
        ZLinkServiceWireCodec.MessageFollowRecord record
    );
}

internal interface IZLinkBackendBoundSessionReplacementNotifications
{
    void SetBoundSessionReplacedNotificationHandler(
        Action<RoutingId, ZLinkServiceWireCodec.BoundSessionReplacedRecord> handler
    );

    bool TrySendBoundSessionReplacedNotification(
        RoutingId targetNodeRid,
        ZLinkServiceWireCodec.BoundSessionReplacedRecord record
    );
}

internal class ZLinkBackendActorJoinRequest(
    ZLinkBackendActorRef sourceActor,
    ZLinkBackendActorRef targetActor,
    RoutingId sourceNodeRid,
    string targetSpotId,
    ulong joinEpoch,
    Message message,
    IReadOnlyList<Message> parts,
    ZLinkCanonicalActorJoin? canonical = null
) : IDisposable
{
    private IDisposable? _payloadOwner;
    public ZLinkBackendActorRef SourceActor { get; } = sourceActor;

    public ZLinkBackendActorRef TargetActor { get; } = targetActor;

    public RoutingId SourceNodeRid { get; } = sourceNodeRid;

    public string TargetSpotId { get; } = targetSpotId;

    public ulong JoinEpoch { get; } = joinEpoch;

    public Message Message { get; } = message;

    public IReadOnlyList<Message> Parts { get; } = parts;

    // Present only when the raw transport recognized schema command 28 with
    // the generated decoder.  Private relocation records share command 28;
    // they deliberately leave this null and continue through their legacy
    // lifecycle path.
    internal ZLinkCanonicalActorJoin? Canonical { get; } = canonical;

    internal void AttachPayloadOwner(IDisposable payloadOwner)
    {
        ArgumentNullException.ThrowIfNull(payloadOwner);
        if (Interlocked.CompareExchange(ref _payloadOwner, payloadOwner, null) is not null)
            throw new InvalidOperationException("Actor join already owns its payload envelope.");
    }

    internal ZLinkApplicationJobQueueLease? ApplicationJobAdmission =>
        (_payloadOwner as ZLinkApplicationJobQueueRecordOwner)?.Admission;

    public void Dispose()
    {
        try
        {
            ZLinkMessageParts.DisposeAll(Parts);
        }
        finally
        {
            Interlocked.Exchange(ref _payloadOwner, null)?.Dispose();
        }
    }
}

// The generated command-28 decoder is the wire authority.  This is only the
// framework-owned adapter used by Store admission and typed Spot dispatch.
internal sealed record ZLinkCanonicalActorJoin(
    ZLinkServiceWireCodec.ActorJoinRequestRecord Request,
    ZLinkApplicationPayloadEnvelope? Payload
);

internal readonly record struct ZLinkBackendSpotDispatchInfo(
    Zlink.Framework.Runtime.Dispatch.ZLinkApplicationJobOrigin? ApplicationJobOrigin,
    ZLinkBackendSpotDispatchEvent Event,
    Action? DrainChannelReply = null,
    IReadOnlyList<ZLinkBackendActorPart>? ActorParts = null,
    IReadOnlyList<ZLinkBackendRouteReceived>? RoutedMessages = null,
    IDisposable? ActorPayloadOwner = null
);

internal readonly record struct ZLinkBackendSocketMonitorEvent(
    ZLinkSocketNativeEventType NativeEvent,
    RoutingId? RoutingId,
    string LocalAddr,
    string RemoteAddr,
    ulong Value,
    MonitorEventFlags Flags = MonitorEventFlags.None,
    ulong ConnectionId = 0
);

internal interface IZLinkBackendBoundSessionClose
{
    void SetBoundSessionCloseHandler(
        Func<Pb.BoundSessionClose, CancellationToken, ValueTask> handler
    );
    ValueTask CloseBoundSessionAsync(
        Pb.BoundSessionClose request,
        TimeSpan timeout,
        CancellationToken cancellationToken
    );
    void SetBoundSessionUnboundHandler(
        Func<Pb.BoundSessionUnbound, CancellationToken, ValueTask> handler
    );
    ValueTask SendBoundSessionUnboundAsync(
        Pb.BoundSessionUnbound request,
        CancellationToken cancellationToken
    );
}

internal interface IZLinkBackendBoundSessionBind
{
    void SetBoundSessionBindHandler(
        Func<
            RoutingId,
            ulong,
            Pb.BoundSessionBind,
            Action<RequestResult, uint, string?>,
            CancellationToken,
            ValueTask
        > handler
    );
    ValueTask<Pb.RequestSpecificTail.Types.Case3?> BindBoundSessionAsync(
        Pb.BoundSessionBind request,
        TimeSpan timeout,
        CancellationToken cancellationToken
    );
}

internal interface IZLinkBackendBoundSessionSend
{
    void SetBoundSessionSendHandler(
        Func<RoutingId, Pb.BoundSessionSend, byte[], ValueTask> handler
    );
    SubmitResult SendBoundSession(
        RoutingId sessionNodeRid,
        Pb.BoundSessionSend record,
        byte[] frame,
        CancellationToken cancellationToken,
        RoutingId sessionRid
    );
    ValueTask SendBoundSessionAsync(
        RoutingId sessionNodeRid,
        Pb.BoundSessionSend record,
        byte[] frame,
        CancellationToken cancellationToken,
        RoutingId sessionRid
    );
}
