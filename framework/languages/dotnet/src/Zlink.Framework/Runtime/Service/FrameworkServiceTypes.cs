using System.Runtime.InteropServices;
using Systems.Zlink;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Messaging;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Service;

internal static class ZLinkServiceSecurityIdentity
{
    internal const string Plaintext = "default";
}

internal enum MeshNodeState
{
    Created = 1,
    Started,
    PartialReady,
    Ready,
    Draining,
    Stopped,
    Error,
}

internal enum ZLinkRelocationRole
{
    Unspecified,
    Source,
    Target,
    Coordinator,
}

internal enum MeshPeerSource
{
    Manual = 1,
    Discovery,
    Mixed,
}

internal enum MeshPeerState
{
    Configured = 1,
    Connecting,
    Admitted,
    Draining,
    Closed,
    Error,
    NotRequired,
}

internal sealed record MeshNodeStatus(
    MeshNodeState State,
    RoutingId RoutingId,
    string MeshName,
    string LocalEndpoint,
    ulong LifecycleGeneration,
    ulong DescriptorRevision,
    uint ChannelCount,
    uint ConfiguredPeerCount,
    uint AdmittedPeerCount,
    uint DrainingPeerCount,
    ulong PendingApplicationMessages,
    ulong PendingInfrastructureMessages,
    ulong PendingBytes,
    int LastError,
    ulong LastChangedMs
);

internal sealed record MeshNodePeer(
    ulong ConnectionIntentId,
    MeshPeerSource Source,
    MeshPeerState State,
    RoutingId RoutingId,
    ulong LifecycleGeneration,
    ulong DescriptorRevision,
    string Endpoint,
    uint ChannelCount,
    int LastError,
    ulong LastChangedMs
)
{
    internal ZLinkMeshNodeObjectRole ObjectRole { get; init; }

    // A draining peer stays admitted: drain removes it from new route
    // selection but keeps its admitted identity and connection (host
    // relocation §14 step 1, glossary "Drain").
    internal bool IsAdmitted => State is MeshPeerState.Admitted or MeshPeerState.Draining;
}

internal sealed record MeshPeerChannel(string Name, uint Weight);

internal readonly record struct MeshOperationId(ulong High, ulong Low);

[Flags]
internal enum MeshReadyDomains : uint
{
    None = 0,
    Application = 1,
    Infrastructure = 2,
    All = Application | Infrastructure,
}

internal enum MeshOwnerKind
{
    Node = 1,
    Spot,
    Actor,
}

internal enum MeshRecordKind
{
    NodeSend = 1,
    NodeRequest,
    ChannelSend,
    ChannelRequest,
    SpotSend,
    SpotRequest,
    SpotMulticast,
    SpotControl,
    ActorSend,
    ActorRequest,
    Completion,
    SendReady,
    InstanceSpotActivation,
}

internal enum MeshOperationKind
{
    NodeRequest = 1,
    ChannelRequest,
    SpotRequest,
    ActorRequest,
    ActorLookup,
    ActorDestroy,
    ActorJoin,
    ActorLeave,
    StreamBind,
    StreamUnbind,
    StreamClose,
    InstanceSpotRequest,
    UserSpotCreate,
    UserSpotClose,
    ActorCreate,
}

internal enum ActorLifecycleKind
{
    Created = 1,
    Joined,
    Left,
    Disconnected,
    Destroyed,
}

internal enum ActorJoinResult
{
    Accepted = 0,
    Rejected = 1,
}

internal enum MeshDestinationKind
{
    Node = 1,
    Channel,
    Spot,
    Actor,
    BoundSession,
}

internal abstract record MeshRecordPayload;

internal sealed record ActorControlRecord(
    ActorLifecycleKind Kind,
    ActorRef PreviousActor,
    ActorRef CurrentActor,
    string PreviousSpotId,
    string CurrentSpotId,
    ulong PreviousSpotGeneration,
    ulong CurrentSpotGeneration,
    ulong PreviousMembershipEpoch,
    ulong CurrentMembershipEpoch,
    int ResultCode
) : MeshRecordPayload;

internal sealed record ActorLocation(
    ActorRef Actor,
    string SpotId,
    ulong SpotGeneration,
    ulong MembershipEpoch
);

internal sealed record ActorJoinCompletion(
    ActorJoinResult JoinResult,
    ActorRef Actor,
    ActorLocation Location,
    uint ReceiveChunkLimitBytes = 0,
    string ReplyContentType = ""
) : MeshRecordPayload;

//  service-wire-v1.schema.json actor-join-reply-tail (reply(20),
//  originalOperationKind actorJoin): the SPOT the joining Actor now belongs
//  to, distinct from ActorLocation which additionally carries the Actor
//  identity used by the in-process managed-mesh join path.
internal readonly record struct ActorJoinReplySpot(string SpotId, ulong SpotGeneration);

// service-wire-v1 actorJoin(28) request: the actor and target Spot are each
// carried with their route fences.  This remains internal because the public
// Framework join API continues to use the normal JSON admission envelope.
internal readonly record struct ActorJoinRequest(
    ulong Correlation,
    ActorRef Actor,
    ulong ActorNodeGeneration,
    ulong ActorAuthorityOwnerGeneration,
    ulong ActorOwnerLeaseGeneration,
    bool Entry,
    string TargetSpotId,
    ulong TargetSpotGeneration,
    RoutingId TargetNodeRid,
    ulong TargetNodeGeneration,
    ulong TargetAuthorityOwnerGeneration,
    ulong TargetOwnerLeaseGeneration
);

// Canonical command 28 has no private ActorType or handoff identifier.  This
// context lets the established target admission derive those values from the
// Authority row without making the service-wire receiver a second admission
// owner.
internal sealed record ZLinkCanonicalActorJoinAdmission(ActorJoinRequest Request);

internal sealed record ActorJoinReplyCompletion(
    ActorJoinResult JoinResult,
    ActorJoinReplySpot? Spot,
    ulong MembershipEpoch,
    uint ReceiveChunkLimitBytes
) : MeshRecordPayload;

internal sealed record MeshSendReadyData(
    MeshDestinationKind DestinationKind,
    RoutingId TargetNodeRid,
    string TargetSpotId,
    ActorRef TargetActor,
    string? ChannelName
) : MeshRecordPayload;

internal readonly record struct UserSpotCloseFence(
    string SpotId,
    ulong ObjectGeneration,
    RoutingId TargetNodeRid,
    ulong TargetNodeGeneration,
    ulong AuthorityOwnerGeneration,
    string ExpectedStoreVersion
);

internal readonly record struct UserSpotCreateOperation(
    ulong Correlation,
    MeshOperationId OperationId,
    RoutingId SourceNodeRid,
    ulong SourceNodeGeneration,
    string SpotId,
    string StableType,
    ulong DeadlineUnixMs,
    RoutingId TargetNodeRid,
    ulong TargetNodeGeneration,
    string ContentType,
    ReadOnlyMemory<byte> Payload
);

internal readonly record struct UserSpotCloseOperation(
    ulong Correlation,
    MeshOperationId OperationId,
    RoutingId SourceNodeRid,
    ulong SourceNodeGeneration,
    UserSpotCloseFence Target,
    ulong DeadlineUnixMs
);

internal enum UserSpotCreateResult : byte
{
    Existing = 1,
    Created = 2,
    Rejected = 3,
}

internal sealed record UserSpotCreateCompletion(
    UserSpotCreateResult Result,
    string SpotId,
    ulong ObjectGeneration
) : MeshRecordPayload;

internal sealed record UserSpotCloseCompletion(bool Closed) : MeshRecordPayload;

internal readonly record struct ActorCreateOperation(
    ulong Correlation,
    MeshOperationId OperationId,
    RoutingId SourceNodeRid,
    ulong SourceNodeGeneration,
    string ActorId,
    string StableType,
    ulong DeadlineUnixMs,
    RoutingId TargetNodeRid,
    ulong TargetNodeGeneration,
    string ContentType,
    ReadOnlyMemory<byte> Payload
);

internal enum ActorCreateResult : byte
{
    Existing = 1,
    Created = 2,
    Rejected = 3,
}

internal sealed record ActorCreateCompletion(ActorCreateResult Result, ActorRef Actor)
    : MeshRecordPayload;

internal sealed record ActorCreateOperationTerminal(
    RequestResult Result,
    Pb.FrameworkErrorCode FailureCode,
    ActorCreateCompletion? Completion = null,
    (Pb.PayloadDescriptor Descriptor, Google.Protobuf.ByteString Bytes)? Reply = null
);

internal interface IActorCreateOperationTarget
{
    ValueTask<ActorCreateOperationTerminal> CreateAsync(
        ActorCreateOperation operation,
        CancellationToken cancellationToken
    );

    ValueTask<ActorCreateOperationTerminal> CreateAsync(
        ActorCreateOperation operation,
        CancellationToken cancellationToken,
        ZLinkDrainAdmissionGate.ActorAdmissionLease? replyAdmissionLease
    ) => CreateAsync(operation, cancellationToken);

    ValueTask<ActorCreateOperationTerminal> CreateAcceptedAsync(
        ActorCreateOperation operation,
        long creationTerm,
        CancellationToken cancellationToken
    ) => CreateAsync(operation, cancellationToken);
}

internal readonly record struct ActorDestroyOperation(
    ulong Correlation,
    ActorRef Actor,
    RoutingId TargetNodeRid,
    ulong TargetNodeGeneration,
    ulong AuthorityOwnerGeneration,
    ulong OwnerLeaseGeneration
);

internal interface IActorDestroyOperationTarget
{
    ValueTask<bool> DestroyAsync(
        ActorDestroyOperation operation,
        CancellationToken cancellationToken
    );
}

internal readonly record struct ActorMessageFollowIngress(
    RoutingId SourceNodeRid,
    ulong SourceNodeGeneration,
    string SourceSpotId,
    ActorRef TargetActor,
    MeshOperationId OperationId,
    ulong ReplyRouteId,
    ulong TargetNodeGeneration,
    ulong AuthorityOwnerGeneration,
    ulong OwnerLeaseGeneration,
    byte MessageFollowHopCount,
    ulong DeadlineUnixMs,
    ReadOnlyMemory<byte> ApplicationMetadata,
    IReadOnlyList<Message> Parts,
    Func<IReadOnlyList<Message>, SubmitResult>? Reply
)
{
    // The receive turn owns the payload; the follow adapter retains parts after admission.
    internal ZLinkMultipartPayloadView? PayloadView { get; init; }
    internal Pb.MetadataFrame? WireMetadata { get; init; }
    internal EarlyActorIngressAdmission? EarlyAdmission { get; init; }
    internal Protocol.ServiceWireV1.BoundSessionTail? BoundSession { get; init; }
}

internal sealed record EarlyActorIngressAdmission(
    Func<bool> IsCurrent,
    Action Reject,
    Action? OnAccepted,
    CancellationToken CancellationToken,
    Func<ZLinkRelocationOrigin?, DeliveryDecision> TryReceive
);

internal interface IActorMessageFollowIngressTarget
{
    bool TryFollow(ActorMessageFollowIngress ingress);
}

internal readonly record struct InstanceSpotActivationTarget(
    string MeshName,
    RoutingId TargetNodeRid,
    ulong TargetNodeGeneration,
    string TargetSpotId,
    string StableType,
    string DescriptorVersion
)
{
    // Local submission state. The command already has an operation ID.
    internal MeshOperationId? SourceOperation { get; init; }
}

internal readonly record struct InstanceSpotIntentAddress(
    string MeshName,
    string InstanceSpotType,
    string SpotId,
    ZLinkMeshNodeDescriptor? PendingCreationTarget = null
);

internal readonly record struct InstanceSpotActivationOperation(
    InstanceSpotActivationTarget Target,
    RoutingId SourceNodeRid,
    ulong SourceNodeGeneration,
    string SourceSpotId,
    MeshOperationId OperationId,
    bool IsRequest,
    ulong ReplyRouteId,
    ulong DeadlineUnixMs
);

internal sealed record InstanceSpotActivationTerminal(
    RequestResult Result,
    Pb.FrameworkErrorCode FailureCode,
    IReadOnlyList<ReadOnlyMemory<byte>> ReplyParts
);

/// <summary>The place of one message among those that arrive for the same Instance Spot.</summary>
internal interface IInstanceSpotTurn : IDisposable;

internal interface IInstanceSpotActivationTarget
{
    /// <summary>
    /// Takes the next place for a message that needs the authority before it can enter the Spot.
    /// The caller passes it to <see cref="ActivateAsync"/> and disposes it.
    /// </summary>
    IInstanceSpotTurn? Enter(string spotId) => null;

    /// <summary>
    /// Ends when the messages that took a place so far have entered the Spot or failed. Null when
    /// there is none.
    /// </summary>
    Task? Entering(string spotId) => null;

    /// <summary>Returns null for a repeated operation, which gets no answer.</summary>
    ValueTask<InstanceSpotActivationTerminal?> ActivateAsync(
        InstanceSpotActivationOperation operation,
        Pb.MetadataFrame? metadata,
        IReadOnlyList<ReadOnlyMemory<byte>> payload,
        CancellationToken cancellationToken,
        IInstanceSpotTurn? turn = null
    );
}

internal sealed record UserSpotOperationTerminal(
    RequestResult Result,
    Pb.FrameworkErrorCode FailureCode,
    MeshRecordPayload? Completion = null,
    IReadOnlyList<ReadOnlyMemory<byte>>? ReplyParts = null
);

internal interface IUserSpotOperationTarget
{
    ValueTask<UserSpotOperationTerminal> CreateAsync(
        UserSpotCreateOperation operation,
        CancellationToken cancellationToken
    );

    ValueTask<UserSpotOperationTerminal> CreateAsync(
        UserSpotCreateOperation operation,
        CancellationToken cancellationToken,
        ZLinkDrainAdmissionGate.ActorAdmissionLease? replyAdmissionLease
    ) => CreateAsync(operation, cancellationToken);

    ValueTask<UserSpotOperationTerminal> CloseAsync(
        UserSpotCloseOperation operation,
        CancellationToken cancellationToken
    );
}

internal interface IRelocationReplyRelayTarget
{
    // The target owns payload for every completion path. It either transfers
    // the messages to the pending operation or disposes them before returning.
    ValueTask<ZLinkServiceWireCodec.ReplyRelayAckRecord?> RelayAsync(
        ZLinkServiceWireCodec.ReplyRelayRecord relay,
        RoutingId sourceNodeRid,
        ulong sourceNodeGeneration,
        IReadOnlyList<Message> payload,
        CancellationToken cancellationToken
    );
}

internal enum ZLinkRelocationReplyCompletionState : byte
{
    NotFound = 0,
    TerminalReceived = 1,
    AlreadyTerminal = 2,
}

internal readonly record struct ZLinkRelocationReplyCompletion(
    ZLinkRelocationReplyCompletionState State,
    ZLinkServiceWireCodec.RequestSourceFence RequestSource,
    Task? Completion = null
);

internal sealed class ZLinkCanonicalRelocationPreparationLease(TimeProvider? clock = null)
{
    internal TimeProvider Clock { get; } = clock ?? TimeProvider.System;

    private int _prepared;

    internal bool IsPrepared => Volatile.Read(ref _prepared) != 0;

    internal Task? StageTerminal { get; private set; }

    internal void MarkPrepared(Task? stageTerminal = null)
    {
        StageTerminal = stageTerminal;
        Volatile.Write(ref _prepared, 1);
    }
}

internal readonly record struct ObservedAuthority(
    ulong TargetNodeGeneration,
    ulong AuthorityOwnerGeneration,
    ulong OwnerLeaseGeneration,
    RoutingId SourceNodeRid = default,
    ulong SourceNodeGeneration = 0,
    MeshOperationId OperationId = default,
    bool Request = false,
    ulong? ObjectGeneration = null,
    bool Follow = false
);

internal sealed record SpotRelocationIngress(
    ZLinkPlacementObjectKind ObjectKind,
    string SpotId,
    ulong SpotGeneration,
    ulong NodeGeneration,
    ulong AuthorityOwnerGeneration,
    ulong OwnerLeaseGeneration,
    RoutingId SourceNodeRid,
    ulong SourceNodeGeneration
)
{
    internal ZLinkRelocationOrigin? ConfirmedOrigin { get; set; }
}

internal sealed record ActorRequestKindData(
    Google.Protobuf.IMessage? Packet,
    ZLinkServiceWireCodec.ReceivedWireDeadline? RequestDeadline
);

/// <param name="Reject">
/// Refuses the record in its own way. Null when it fails as a record without this admission does.
/// </param>
internal sealed record SpotTargetAdmission(
    Func<Task<DeliveryDecision>> Confirm,
    Action<Exception?>? Reject,
    ZLinkRequestAdmission? Admission = null,
    Pb.InstanceRouteV1.Types.Case1? ReadyInstanceRoute = null
) : MeshRecordPayload;

internal interface ICanonicalRelocationTarget
{
    void RetireSourceMembershipNotices(RoutingId sender, ulong senderGeneration);

    bool TrySubmitSourceMembershipLeave(
        RoutingId sender,
        ulong senderGeneration,
        Pb.ActorLeft command
    );

    Func<Task<bool>>? ConfirmSpotIngress(
        SpotRelocationIngress request,
        CancellationToken cancellationToken
    ) => null;

    ValueTask<Func<ValueTask>?> ClaimJoinPreparationAsync(
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        RoutingId authenticatedSourceNodeRid,
        Func<TimeProvider, TimeSpan> captureArrival
    ) => ValueTask.FromResult<Func<ValueTask>?>(null);

    ValueTask<ZLinkServiceWireCodec.RelocationReadyRecord> PrepareAsync(
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        ZLinkRelocationEnvelope envelope,
        RoutingId authenticatedSourceNodeRid,
        ZLinkCanonicalRelocationPreparationLease lease,
        CancellationToken cancellationToken
    );

    void ReadySubmitted(
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        RoutingId authenticatedSourceNodeRid
    );

    void ReadySubmissionFailed(
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        RoutingId authenticatedSourceNodeRid
    );

    ValueTask AbortPreparedAsync(
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        RoutingId authenticatedSourceNodeRid
    );

    ValueTask StageDataAsync(
        ZLinkServiceWireCodec.RelocationDataRecord data,
        RoutingId authenticatedSourceNodeRid,
        CancellationToken cancellationToken
    );

    ValueTask CutoverAsync(
        ZLinkServiceWireCodec.RelocationCutoverRecord cutover,
        RoutingId authenticatedSourceNodeRid,
        CancellationToken cancellationToken
    );
}

internal interface ISessionRelocationBarrierTarget
{
    ValueTask<ZLinkServiceWireCodec.SessionRelocationSealedRecord?> SealAsync(
        ZLinkServiceWireCodec.SessionRelocationSealRecord seal,
        RoutingId authenticatedSourceNodeRid,
        CancellationToken cancellationToken
    );

    ValueTask RouteAsync(
        ZLinkServiceWireCodec.SessionRelocationRouteRecord route,
        ZLinkSessionRelocationAuthenticatedRoute authenticatedRoute,
        CancellationToken cancellationToken
    );
}

internal readonly record struct ZLinkSessionRelocationAuthenticatedRoute(
    RoutingId NodeRid,
    ulong NodeGeneration,
    string MeshName,
    ulong AuthorityOwnerGeneration,
    ulong OwnerLeaseGeneration
);

[Flags]
internal enum MeshMonitorEventMask : ulong
{
    None = 0,
    StateChanged = 1UL << 0,
    PeerConnecting = 1UL << 1,
    PeerAdmitted = 1UL << 2,
    PeerDraining = 1UL << 3,
    PeerClosed = 1UL << 4,
    PeerRejected = 1UL << 5,
    ChannelChanged = 1UL << 6,
    MessageSubmitted = 1UL << 7,
    Backpressured = 1UL << 8,
    OperationCompleted = 1UL << 9,
    ProtocolError = 1UL << 10,
    ClaimRevoked = 1UL << 11,
    PeerNotRequired = 1UL << 12,
    All = (1UL << 13) - 1,
}

internal enum MeshMonitorEventKind
{
    StateChanged = 1,
    PeerConnecting,
    PeerAdmitted,
    PeerDraining,
    PeerClosed,
    PeerRejected,
    ChannelChanged,
    MessageSubmitted,
    Backpressured,
    OperationCompleted,
    ProtocolError,
    ClaimRevoked,
    PeerNotRequired,
}

internal sealed record MeshMonitorEvent(
    MeshMonitorEventKind Kind,
    ulong TimestampMs,
    ulong MeshLifecycleGeneration,
    ulong MeshDescriptorRevision,
    MeshNodeState MeshState,
    RoutingId PeerRid,
    ulong PeerLifecycleGeneration,
    ulong PeerDescriptorRevision,
    MeshOwnerKind OwnerKind,
    string SpotId,
    ActorRef Actor,
    string ChannelName,
    MeshOperationId OperationId,
    int ResultCode,
    int FailureErrno
);

internal sealed record MeshMonitorStatus(
    MeshNodeState State,
    ulong PeerAdmitted,
    ulong PeerRejected,
    ulong SubmittedMessages,
    ulong CompletedOperations,
    ulong ProtocolErrors,
    ulong BackpressuredSubmits,
    ulong LastSequence
);

internal interface IMeshNodeMonitor : IDisposable, IAsyncDisposable
{
    ValueTask<bool> WaitAsync(CancellationToken cancellationToken);

    MeshMonitorStatus Status();
    MeshMonitorEvent? Recv(RecvFlags flags = RecvFlags.None);
}

internal readonly record struct MeshReadyRecord(
    MeshOwnerKind OwnerKind,
    MeshReadyDomains Domain,
    string SpotId,
    ActorRef Actor
);

internal readonly record struct MeshMailboxKey(
    MeshOwnerKind OwnerKind,
    string Identity,
    ulong Generation,
    MeshReadyDomains Domain,
    string SpotId,
    ActorRef Actor
)
{
    internal static MeshMailboxKey ForNode(MeshReadyDomains domain, string? channelName = null) =>
        new(MeshOwnerKind.Node, channelName ?? string.Empty, 0, domain, string.Empty, default);

    internal static MeshMailboxKey ForSpot(ZLinkManagedSpot spot, MeshReadyDomains domain) =>
        new(
            MeshOwnerKind.Spot,
            spot.SpotId,
            spot.LifecycleGeneration,
            domain,
            spot.SpotId,
            default
        );

    internal static MeshMailboxKey ForActor(ActorRef actor, MeshReadyDomains domain) =>
        new(
            MeshOwnerKind.Actor,
            actor.ActorId,
            actor.ObjectGeneration,
            domain,
            string.Empty,
            actor
        );
}

internal sealed class MeshReadyBatch : IDisposable
{
    internal readonly record struct Entry(MeshMailboxKey Key, MeshClaim? Claim, int Order)
        : IComparable<Entry>
    {
        public int CompareTo(Entry other)
        {
            var domainOrder = (Key.Domain == MeshReadyDomains.Infrastructure ? 0 : 1).CompareTo(
                other.Key.Domain == MeshReadyDomains.Infrastructure ? 0 : 1
            );
            if (domainOrder != 0)
                return domainOrder;
            var ownerOrder = ((int)Key.OwnerKind).CompareTo((int)other.Key.OwnerKind);
            if (ownerOrder != 0)
                return ownerOrder;
            var identityOrder = StringComparer.Ordinal.Compare(Key.Identity, other.Key.Identity);
            return identityOrder != 0 ? identityOrder : Order.CompareTo(other.Order);
        }
    }

    internal int MaximumRecords { get; set; } = int.MaxValue;
    private readonly List<Entry> _entries = new();
    public int Count => _entries.Count;
    public MeshReadyRecord this[int index]
    {
        get
        {
            var key = _entries[index].Key;
            return new(key.OwnerKind, key.Domain, key.SpotId, key.Actor);
        }
    }

    public MeshClaim TakeClaim(int index) => _entries[index].Claim!;

    internal void Add(MeshReadyRecord record, MeshClaim claim) =>
        _entries.Add(
            new(
                new(record.OwnerKind, string.Empty, 0, record.Domain, record.SpotId, record.Actor),
                claim,
                _entries.Count
            )
        );

    internal void AddCandidate(MeshMailboxKey key) => _entries.Add(new(key, null, _entries.Count));

    internal Span<Entry> Entries => CollectionsMarshal.AsSpan(_entries);

    internal void Truncate(int count) => _entries.RemoveRange(count, _entries.Count - count);

    internal void Reset()
    {
        foreach (var entry in _entries)
            entry.Claim?.Dispose();
        _entries.Clear();
    }

    public void Dispose() => Reset();
}

internal sealed class MeshReceiveBatch : IDisposable
{
    private readonly List<(
        MeshReceiveRecord Record,
        IReadOnlyList<Message> Parts,
        IDisposable? PayloadOwner
    )> _entries = new();
    internal int MaximumRecords { get; set; } = int.MaxValue;
    internal long MaximumBytes { get; set; } = long.MaxValue;
    internal long StartedAt { get; set; }
    internal long Bytes { get; private set; }
    public int Count => _entries.Count;
    public ref readonly MeshReceiveRecord this[int index] =>
        ref CollectionsMarshal.AsSpan(_entries)[index].Record;

    internal int GetMessageCount(int index)
    {
        ref var entry = ref CollectionsMarshal.AsSpan(_entries)[index];
        return entry.Record.ApplicationPayloadView?.Count ?? entry.Parts.Count;
    }

    public IReadOnlyList<Message> RetainMessage(int index)
    {
        ref var entry = ref CollectionsMarshal.AsSpan(_entries)[index];
        return entry.Record.ApplicationPayloadView is { } view
            ? view.RetainMessages()
            : ZLinkRawRouterServicePort.CreateMessages(
                entry.Parts,
                static part => Message.From(part)
            );
    }

    internal IReadOnlyList<Message> TakeMessage(int index)
    {
        ref var entry = ref CollectionsMarshal.AsSpan(_entries)[index];
        if (entry.Record.ApplicationPayloadView is { } view)
            return view.RetainMessages();
        var parts = entry.Parts;
        entry.Parts = Array.Empty<Message>();
        return parts;
    }

    internal bool CanAdd(long bytes)
    {
        if (Count == 0)
            return true;
        if (Count >= MaximumRecords || Bytes >= MaximumBytes)
            return false;
        if (
            StartedAt != 0
            && (System.Diagnostics.Stopwatch.GetTimestamp() - StartedAt)
                * 1000L
                / System.Diagnostics.Stopwatch.Frequency
                >= Zlink.Framework.Runtime.Dispatch.ZLinkReceiveBatchBudget.MaximumMilliseconds
        )
            return false;
        return bytes <= MaximumBytes - Math.Min(Bytes, MaximumBytes);
    }

    internal void Add(
        MeshReceiveRecord record,
        IReadOnlyList<Message> parts,
        IDisposable? payloadOwner = null
    )
    {
        _entries.Add((record, parts, payloadOwner));
        Bytes = checked(Bytes + parts.Sum(static part => Math.Max(part.Size, 0)));
    }

    public void Reset()
    {
        foreach (var (record, parts, payloadOwner) in _entries)
        {
            try
            {
                foreach (var part in parts)
                    part.Dispose();
            }
            finally
            {
                payloadOwner?.Dispose();
            }
        }
        _entries.Clear();
        Bytes = 0;
    }

    internal IDisposable? TakePayloadOwner(int index)
    {
        ref var entry = ref CollectionsMarshal.AsSpan(_entries)[index];
        var owner = entry.PayloadOwner;
        entry.PayloadOwner = null;
        return owner;
    }

    internal ZLinkApplicationJobQueueLease? GetApplicationJobAdmission(int index) =>
        CollectionsMarshal.AsSpan(_entries)[index].PayloadOwner
            is ZLinkApplicationJobQueueRecordOwner owner
            ? owner.Admission
            : null;

    internal ulong? GetApplicationPayloadBytes(int index) =>
        CollectionsMarshal.AsSpan(_entries)[index].Record.ApplicationPayloadBytes;

    public void Dispose() => Reset();
}

internal sealed class MeshClaim(bool singleReceive = false) : IDisposable
{
    internal Func<MeshReceiveBatch, RecvFlags, ValueTask<bool>>? Receiver { get; init; }
    internal Action? Releaser { get; init; }

    // -1 permits one receive, 0 a reusable prefix, 1 a consumed or disposed claim.
    // The existing disposal state also arbitrates a single-record receive.
    private int _disposed = singleReceive ? -1 : 0;

    public ValueTask<bool> ReceiveAsync(MeshReceiveBatch batch, RecvFlags flags = RecvFlags.None)
    {
        var state = Volatile.Read(ref _disposed);
        if (state == -1)
            state = Interlocked.CompareExchange(ref _disposed, 1, -1) == -1 ? 0 : 1;
        return state == 0 && Receiver is { } receiver
            ? receiver(batch, flags)
            : ValueTask.FromResult(false);
    }

    // Blocking compatibility surface for callers outside a framework execution context.
    public bool Receive(MeshReceiveBatch batch, RecvFlags flags = RecvFlags.None) =>
        AwaitStateLane(ReceiveAsync(batch, flags));

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 1)
            Releaser?.Invoke();
    }
}

internal struct MeshReceiveRecord
{
    // An application reply has either a local callback or a captured native route.
    private readonly object? _replyRoute;
    private readonly object? _destination;

    private readonly object? _kindData;
    private readonly Func<RequestResult, uint, SubmitResult>? _terminalReply;
    private readonly Func<
        ActorJoinResult,
        IReadOnlyList<Message>,
        SendFlags,
        SubmitResult
    >? _joinReply;

    internal MeshReceiveRecord(
        MeshRecordKind kind,
        MeshReadyDomains domain,
        RoutingId sourceNodeRid,
        string sourceSpotId,
        ulong sourceBindingGeneration,
        ActorRef sourceActor,
        MeshOperationId operationId,
        MeshOperationKind operationKind,
        string? channelName,
        string? topic,
        Pb.MetadataFrame? applicationMetadata,
        int partOffset,
        int partCount,
        int terminalResult,
        int failureErrno,
        MeshRecordPayload? kindData,
        Func<IReadOnlyList<Message>, SubmitResult>? reply = null,
        Func<ActorJoinResult, IReadOnlyList<Message>, SendFlags, SubmitResult>? joinReply = null,
        ulong targetNodeGeneration = 0,
        ulong authorityOwnerGeneration = 0,
        ulong ownerLeaseGeneration = 0,
        byte messageFollowHopCount = 0,
        ulong replyRouteId = 0,
        ulong deadlineUnixMs = 0,
        Func<RequestResult, uint, SubmitResult>? terminalReply = null,
        ZLinkMultipartPayloadView? applicationPayloadView = null,
        bool instanceIntent = false,
        Pb.InstanceRouteV1.Types.Case1? readyInstanceRoute = null,
        ZlinkSubmitException? submitFailure = null,
        ZLinkManagedMeshNode.NativeApplicationReply? nativeApplicationReply = null,
        Google.Protobuf.IMessage? actorPacket = null,
        ZLinkManagedSpot? targetSpot = null,
        ZLinkServiceWireCodec.ReceivedWireDeadline? requestDeadline = null,
        bool hasResolvedRequestDeadline = false
    )
    {
        Kind = kind;
        Domain = domain;
        SourceNodeRid = sourceNodeRid;
        SourceSpotId = sourceSpotId;
        SourceBindingGeneration = sourceBindingGeneration;
        SourceActor = sourceActor;
        OperationId = operationId;
        OperationKind = operationKind;
        _destination = (object?)targetSpot ?? channelName;
        Topic = topic;
        ApplicationMetadata = applicationMetadata;
        PartOffset = partOffset;
        PartCount = partCount;
        TerminalResult = terminalResult;
        FailureErrno = failureErrno;
        _kindData = hasResolvedRequestDeadline
            ? new ActorRequestKindData(actorPacket, requestDeadline)
            : readyInstanceRoute ?? (object?)actorPacket ?? kindData;
        InstanceIntent = instanceIntent;
        _replyRoute = reply ?? (object?)nativeApplicationReply;
        _terminalReply = terminalReply;
        _joinReply = joinReply;
        TargetNodeGeneration = targetNodeGeneration;
        AuthorityOwnerGeneration = authorityOwnerGeneration;
        OwnerLeaseGeneration = ownerLeaseGeneration;
        MessageFollowHopCount = messageFollowHopCount;
        ReplyRouteId = replyRouteId;
        DeadlineUnixMs = deadlineUnixMs;
        ApplicationPayloadView = applicationPayloadView;
        SubmitFailure = submitFailure;
    }

    public MeshRecordKind Kind { get; }
    public MeshReadyDomains Domain { get; }
    public RoutingId SourceNodeRid { get; }
    public string SourceSpotId { get; }
    public ulong SourceBindingGeneration { get; }
    public ActorRef SourceActor { get; }
    public MeshOperationId OperationId { get; }
    public MeshOperationKind OperationKind { get; }
    public string? ChannelName => _destination as string;
    public string? Topic { get; }
    internal Pb.MetadataFrame? ApplicationMetadata { get; }
    public int PartOffset { get; }
    public int PartCount { get; }
    public int TerminalResult { get; }
    public int FailureErrno { get; }
    internal ZlinkSubmitException? SubmitFailure { get; }
    public ulong TargetNodeGeneration { get; }
    public ulong AuthorityOwnerGeneration { get; }
    public ulong OwnerLeaseGeneration { get; }
    public byte MessageFollowHopCount { get; }
    public ulong ReplyRouteId { get; }
    public ulong DeadlineUnixMs { get; }
    internal bool InstanceIntent { get; }
    internal readonly ZLinkManagedSpot? TargetSpot => _destination as ZLinkManagedSpot;
    internal readonly Pb.InstanceRouteV1.Types.Case1? ReadyInstanceRoute =>
        _kindData as Pb.InstanceRouteV1.Types.Case1 ?? SpotTargetAdmission?.ReadyInstanceRoute;
    public MeshRecordPayload? KindData => _kindData as MeshRecordPayload;
    internal ZLinkMultipartPayloadView? ApplicationPayloadView { get; }

    // Ingress records carry the payload size once it is known. This keeps the
    // mailbox and dispatch pump from rediscovering envelope boundaries.
    internal ulong? ApplicationPayloadBytes { get; set; }
    internal Google.Protobuf.IMessage? ActorPacket =>
        _kindData as Google.Protobuf.IMessage ?? (_kindData as ActorRequestKindData)?.Packet;
    internal ZLinkServiceWireCodec.ReceivedWireDeadline? RequestDeadline =>
        (_kindData as ActorRequestKindData)?.RequestDeadline;
    internal bool HasResolvedRequestDeadline => _kindData is ActorRequestKindData;
    internal readonly SpotTargetAdmission? SpotTargetAdmission => _kindData as SpotTargetAdmission;

    public ActorControlRecord? ActorControl => KindData as ActorControlRecord;
    public ActorJoinCompletion? JoinCompletion => KindData as ActorJoinCompletion;
    public UserSpotCreateCompletion? UserSpotCreateCompletion =>
        KindData as UserSpotCreateCompletion;
    public UserSpotCloseCompletion? UserSpotCloseCompletion => KindData as UserSpotCloseCompletion;
    public ActorCreateCompletion? ActorCreateCompletion => KindData as ActorCreateCompletion;
    public MeshSendReadyData? SendReady => KindData as MeshSendReadyData;

    internal ZLinkManagedMeshNode.NativeApplicationReply? NativeApplicationReply =>
        _replyRoute as ZLinkManagedMeshNode.NativeApplicationReply;

    internal readonly Func<IReadOnlyList<Message>, SubmitResult>? CaptureReplyRoute() =>
        _replyRoute switch
        {
            Func<IReadOnlyList<Message>, SubmitResult> callback => callback,
            ZLinkManagedMeshNode.NativeApplicationReply native => native.SubmitParts,
            _ => null,
        };

    internal readonly Func<RequestResult, uint, SubmitResult>? CaptureTerminalReplyRoute() =>
        _terminalReply;

    public SubmitResult Reply(IReadOnlyList<Message> parts) =>
        _replyRoute switch
        {
            Func<IReadOnlyList<Message>, SubmitResult> callback => callback(parts),
            ZLinkManagedMeshNode.NativeApplicationReply native => native.SubmitParts(parts),
            _ => SubmitResult.Terminated,
        };

    public SubmitResult ReplyTerminal(RequestResult result, uint failureCode) =>
        _terminalReply?.Invoke(result, failureCode) ?? SubmitResult.Terminated;

    public SubmitResult ReplyJoin(
        ActorJoinResult result,
        IReadOnlyList<Message> parts,
        SendFlags flags = SendFlags.None
    ) => _joinReply?.Invoke(result, parts, flags) ?? Reply(parts);

    internal static MeshReceiveRecord CompletionFailure(
        MeshOperationId operationId,
        RequestResult result
    ) => CompletionFailure(operationId, MeshOperationKind.NodeRequest, result, failureErrno: 0);

    internal static MeshReceiveRecord CompletionFailure(
        MeshOperationId operationId,
        MeshOperationKind operationKind,
        RequestResult result,
        int failureErrno = 0
    ) =>
        new(
            MeshRecordKind.Completion,
            MeshReadyDomains.Infrastructure,
            default,
            string.Empty,
            0,
            default,
            operationId,
            operationKind,
            null,
            null,
            null,
            0,
            0,
            (int)result,
            failureErrno,
            null
        );
}

internal interface IMeshNode : IDisposable, IAsyncDisposable
{
    void CloseSubmissions();
    ValueTask ForceStopAsync(CancellationToken cancellationToken);
    RoutingId RoutingId { get; }
    MeshOperationId AllocateOperationId();
    ulong RouterHighWaterMark { get; set; }
    ulong RouterReceiveHighWaterMark { get; set; }
    TimeSpan? ReceiveTimeout { get; set; }
    void SetRoutingId(RoutingId routingId);
    void SetObjectRole(ZLinkMeshNodeObjectRole objectRole);
    void SetBind(string endpoint);
    void SetAdvertisedEndpoint(string endpoint);
    void Start();
    ulong ConnectPeer(
        string endpoint,
        RoutingId? expectedRid = null,
        string expectedSecurityIdentity = ZLinkServiceSecurityIdentity.Plaintext
    );
    void SetPeerExpectation(
        RoutingId peerRid,
        string endpoint,
        string expectedSecurityIdentity,
        ulong expectedLifecycleGeneration
    );
    void RemovePeerExpectation(RoutingId peerRid, string endpoint);
    void RemovePeerConnection(ulong connectionIntentId);
    bool RemovePeerConnectionIfNotAdmitted(ulong connectionIntentId);
    void DisconnectPeer(RoutingId peerRid, ulong lifecycleGeneration = 0, string? endpoint = null);
    void AddChannel(string channelName);
    void SetChannelWeight(string channelName, uint weight);

    void PublishDraining();
    MeshNodeStatus Status();
    MeshNodePeer[] Peers();
    MeshPeerChannel[] PeerChannels(RoutingId peerRid, ulong lifecycleGeneration);
    IMeshNodeMonitor OpenMonitor(MeshMonitorEventMask events = MeshMonitorEventMask.All);
    void SetReadyHandler(Func<MeshReadyDomains, MeshReadyDomains> handler);
    void SetCompletionHandler(Func<MeshReceiveRecord, IReadOnlyList<Message>, bool> handler) { }
    ValueTask<bool> DrainReadyAsync(
        MeshReadyDomains domains,
        MeshReadyBatch batch,
        RecvFlags flags = RecvFlags.None
    );
    ISpot CreateSpot();
    ISpot EntrySpot();
    ISpot GetOrCreateSpot(string spotId, out bool created);
    ISpot GetOrCreateReservedSpot(
        string spotId,
        ulong objectGeneration,
        ulong authorityOwnerGeneration,
        out bool created
    );
    ActorRef CreateActor(
        string actorId,
        IReadOnlyList<Message>? creationParts = null,
        TimeSpan timeout = default
    );
    ActorRef CreateReservedActor(
        string actorId,
        ulong objectGeneration,
        ulong authorityOwnerGeneration,
        IReadOnlyList<Message>? creationParts = null,
        TimeSpan timeout = default
    );
    void SetActorAuthority(
        ActorRef actor,
        ulong authorityOwnerGeneration,
        ZLinkRelocationOrigin? origin = null
    );
    bool ActorLookup(string actorId, out ActorLocation location);
    MeshOperationId DestroyActor(ActorRef actor, TimeSpan timeout = default);
    MeshOperationId JoinSpot(
        ActorRef actor,
        RoutingId targetNodeRid,
        string targetSpotId,
        ulong targetSpotGeneration,
        IReadOnlyList<Message>? creationParts = null,
        TimeSpan timeout = default
    );
    MeshOperationId JoinEntrySpot(
        ActorRef actor,
        RoutingId targetNodeRid,
        IReadOnlyList<Message>? creationParts = null,
        TimeSpan timeout = default
    );
    SubmitResult SendToNode(
        RoutingId targetRid,
        IReadOnlyList<Message> parts,
        SendFlags flags = SendFlags.None,
        Pb.MetadataFrame? metadata = default
    );
    SubmitResult RequestToNode(
        RoutingId targetRid,
        IReadOnlyList<Message> parts,
        out MeshOperationId operationId,
        TimeSpan timeout = default,
        SendFlags flags = SendFlags.None,
        Pb.MetadataFrame? metadata = default
    );
    SubmitResult RequestToNode(
        RoutingId targetRid,
        IReadOnlyList<Message> parts,
        ZLinkBackendRequestCallback callback,
        TimeSpan timeout = default,
        SendFlags flags = SendFlags.None,
        Pb.MetadataFrame? metadata = default
    );
    SubmitResult SendToActor(
        ActorRef actor,
        IReadOnlyList<Message> parts,
        SendFlags flags = SendFlags.None
    );
    SubmitResult RequestToActor(
        ActorRef actor,
        IReadOnlyList<Message> parts,
        out MeshOperationId operationId,
        TimeSpan timeout = default
    );
    SubmitResult SendBoundSession(ActorRef actor, IReadOnlyList<Message> parts);
    MeshOperationId CloseBoundSession(
        ActorRef actor,
        ulong expectedBindingGeneration,
        TimeSpan timeout = default
    );
    void SetUserSpotOperationTarget(IUserSpotOperationTarget target);
    void SetActorCreateOperationTarget(IActorCreateOperationTarget target);
    void SetActorDestroyOperationTarget(IActorDestroyOperationTarget target);
    void SetActorMessageFollowIngressTarget(IActorMessageFollowIngressTarget target);
    void SetInstanceSpotActivationTarget(IInstanceSpotActivationTarget target);
    void SetRelocationReplyRelayTarget(IRelocationReplyRelayTarget target);
    void SetCanonicalRelocationTarget(ICanonicalRelocationTarget target);
    void SetSessionRelocationBarrierTarget(ISessionRelocationBarrierTarget target);
    ValueTask<ZLinkServiceWireCodec.ReplyRelayAckRecord> RelayRelocationReplyAsync(
        RoutingId targetNodeRid,
        ZLinkServiceWireCodec.ReplyRelayRecord relay,
        ZLinkServiceWireCodec.RequestSourceFence expectedSource,
        IReadOnlyList<Message> payload,
        TimeSpan timeout,
        CancellationToken cancellationToken
    );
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
    SubmitResult ActivateInstanceSpot(
        InstanceSpotActivationTarget target,
        string sourceSpotId,
        IReadOnlyList<Message> parts,
        bool request,
        out MeshOperationId operationId,
        ulong deadlineUnixMs,
        TimeSpan timeout = default,
        SendFlags flags = SendFlags.None,
        Pb.MetadataFrame? metadata = default
    );
    SubmitResult CreateUserSpot(
        RoutingId targetNodeRid,
        ulong targetNodeGeneration,
        string spotId,
        string stableType,
        string contentType,
        ReadOnlyMemory<byte> payload,
        ulong deadlineUnixMs,
        out MeshOperationId operationId,
        TimeSpan timeout = default
    );
    SubmitResult CloseUserSpot(
        RoutingId targetNodeRid,
        UserSpotCloseFence target,
        ulong deadlineUnixMs,
        out MeshOperationId operationId,
        TimeSpan timeout = default
    );
    SubmitResult CreateActorRemote(
        RoutingId targetNodeRid,
        ulong targetNodeGeneration,
        string actorId,
        string stableType,
        string contentType,
        ReadOnlyMemory<byte> payload,
        ulong deadlineUnixMs,
        out MeshOperationId operationId,
        TimeSpan timeout = default
    );
    IStreamSessionService CreateStreamSessionService(IStreamSocket stream);
}

internal interface ISpot : IDisposable, IAsyncDisposable
{
    RoutingId RoutingId { get; }
    ulong LifecycleGeneration { get; }
    void SetRoutingId(RoutingId routingId);
    SpotStatus Status();
    void SetSubscription(string channelName, string topic);
    SubmitResult SendToChannel(
        string channelName,
        IReadOnlyList<Message> parts,
        SendFlags flags = SendFlags.None,
        Pb.MetadataFrame? metadata = default
    );
    SubmitResult RequestToChannel(
        string channelName,
        IReadOnlyList<Message> parts,
        out MeshOperationId operationId,
        TimeSpan timeout = default,
        SendFlags flags = SendFlags.None,
        Pb.MetadataFrame? metadata = default
    );
    SubmitResult RequestToChannel(
        string channelName,
        IReadOnlyList<Message> parts,
        ZLinkBackendRequestCallback callback,
        TimeSpan timeout = default,
        SendFlags flags = SendFlags.None,
        Pb.MetadataFrame? metadata = default
    );
    void Publish(
        string channelName,
        string topic,
        IReadOnlyList<Message> parts,
        SendFlags flags = SendFlags.None,
        Pb.MetadataFrame? metadata = default
    );
    SubmitResult SendToSpot(
        RoutingId targetNodeRid,
        string targetSpotId,
        ulong targetSpotGeneration,
        IReadOnlyList<Message> parts,
        SendFlags flags = SendFlags.None,
        Pb.MetadataFrame? metadata = default
    );
    SubmitResult RequestToSpot(
        RoutingId targetNodeRid,
        string targetSpotId,
        ulong targetSpotGeneration,
        IReadOnlyList<Message> parts,
        out MeshOperationId operationId,
        TimeSpan timeout = default,
        SendFlags flags = SendFlags.None,
        Pb.MetadataFrame? metadata = default
    );
    SubmitResult RequestToSpot(
        RoutingId targetNodeRid,
        string targetSpotId,
        ulong targetSpotGeneration,
        IReadOnlyList<Message> parts,
        MeshOperationId correlationId,
        TimeSpan timeout = default,
        SendFlags flags = SendFlags.None,
        Pb.MetadataFrame? metadata = default
    );
}

internal readonly record struct SpotStatus(ulong LifecycleGeneration);

internal sealed record StreamSessionBinding(
    RoutingId SessionRid,
    ActorRef Actor,
    ulong BindingGeneration,
    ulong MembershipEpoch
);

internal interface IStreamSessionService : IDisposable, IAsyncDisposable
{
    void Start();
    SubmitResult BindActor(
        RoutingId sessionRid,
        ActorRef actor,
        out MeshOperationId operationId,
        TimeSpan timeout = default
    );
    SubmitResult BindActor(
        RoutingId sessionRid,
        ActorRef actor,
        MeshOperationId correlationId,
        TimeSpan timeout = default
    );
    SubmitResult UnbindActor(
        RoutingId sessionRid,
        ActorRef actor,
        ulong expectedBindingGeneration,
        out MeshOperationId operationId,
        TimeSpan timeout = default
    );
    SubmitResult UnbindActor(
        RoutingId sessionRid,
        ActorRef actor,
        ulong expectedBindingGeneration,
        MeshOperationId correlationId,
        TimeSpan timeout = default
    );
    StreamSessionBinding[] Bindings(RoutingId sessionRid);
    SubmitResult SendToActor(
        RoutingId sessionRid,
        ActorRef actor,
        IReadOnlyList<Message> parts,
        SendFlags flags = SendFlags.None
    );
}
