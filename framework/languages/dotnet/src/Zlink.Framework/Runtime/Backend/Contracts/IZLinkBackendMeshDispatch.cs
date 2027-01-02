using Zlink.Framework.Contracts.Streams;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Messaging;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Backend.Contracts;

// Framework-owned dispatch records (RouteMesh 10.0.0 Option B).
//
// In 9.x the framework drove the route/subscribe/reply plane with the bindings'
// Received/TopicMessage raw-socket receive types. 10.0.0 delivers pull dispatch
// via MeshReceiveRecord and does not expose a way to populate a Received from a
// record. Per the framework spec the framework itself drains claims to typed
// handlers and holds the reply token, route envelope and Core claim. These
// framework-owned records carry the retained message parts and a reply callback
// bound to the record's held reply token, so consumers reply without the binding
// Received type.

/// <summary>
///     A framework-owned inbound route/spot/channel message. Mirrors the subset
///     of the binding <c>Received</c> surface the route dispatch plane consumes
///     (parts, spot rid, request seq) and carries a reply delegate bound to the
///     originating pull-dispatch reply token.
/// </summary>
internal sealed class ZLinkBackendRouteReceived : IDisposable
{
    // The dispatch record carries one application reply capability.
    private readonly object? _replyRoute;
    private readonly IDisposable? _payloadOwner;
    private int _disposed;
    private long _started;
    private volatile string? _handler;

    internal void StartHandler(string name)
    {
        _started = Environment.TickCount64;
        _handler = name;
    }

    internal void CollectRunning(List<string> items)
    {
        if (_handler is { } name)
            items.Add($"host handler {name} {Environment.TickCount64 - _started}ms");
    }

    public ZLinkBackendRouteReceived(
        IReadOnlyList<Message> parts,
        RoutingId? sourceNodeRid,
        string? spotId,
        ulong? requestSeq,
        Func<IReadOnlyList<Message>, SubmitResult>? reply,
        string? channelName = null,
        Protocol.ServiceWireV1.MetadataFrame? wireMetadata = null,
        MeshOperationId operationId = default,
        ulong targetNodeGeneration = 0,
        ulong authorityOwnerGeneration = 0,
        ulong ownerLeaseGeneration = 0,
        byte messageFollowHopCount = 0,
        ulong sourceNodeGeneration = 0,
        ZLinkServiceWireCodec.RequestSourceFence? requestSource = null,
        ulong deadlineUnixMs = 0,
        IDisposable? payloadOwner = null,
        ZLinkMultipartPayloadView? applicationPayloadView = null,
        bool instanceIntent = false,
        Pb.InstanceRouteV1.Types.Case1? readyInstanceRoute = null,
        DateTimeOffset? receivedAt = null,
        TimeProvider? timeProvider = null,
        ZLinkManagedMeshNode.NativeApplicationReply? nativeApplicationReply = null,
        Func<RequestResult, uint, SubmitResult>? terminalReply = null
    )
    {
        Parts = parts;
        SourceNodeRid = sourceNodeRid;
        SpotId = spotId;
        RequestSeq = requestSeq;
        _replyRoute = reply ?? (object?)nativeApplicationReply;
        ChannelName = channelName;
        WireMetadata = wireMetadata;
        Metadata = ZLinkMeshMetadataCodec.ProjectWireMetadata(wireMetadata);
        OperationId = operationId;
        TargetNodeGeneration = targetNodeGeneration;
        AuthorityOwnerGeneration = authorityOwnerGeneration;
        OwnerLeaseGeneration = ownerLeaseGeneration;
        MessageFollowHopCount = messageFollowHopCount;
        SourceNodeGeneration = sourceNodeGeneration;
        RequestSource = requestSource;
        DeadlineUnixMs = deadlineUnixMs;
        ApplicationPayloadView = applicationPayloadView;
        ReadyInstanceRoute = readyInstanceRoute;
        InstanceIntent = readyInstanceRoute is null
            ? instanceIntent
            : readyInstanceRoute.InstanceIntent;
        ReceivedAt = (
            receivedAt ?? (timeProvider ?? TimeProvider.System).GetUtcNow()
        ).ToUniversalTime();
        _payloadOwner = payloadOwner;
        _terminalReply = terminalReply;
    }

    private readonly Func<RequestResult, uint, SubmitResult>? _terminalReply;

    public IReadOnlyList<Message> Parts { get; }

    internal ZLinkMultipartPayloadView? ApplicationPayloadView { get; }

    internal int PartCount => ApplicationPayloadView?.Count ?? Parts.Count;

    // The immutable application-metadata snapshot decoded from the record's
    // application-metadata frame (S8-06A). Empty when the sender attached none.
    public ZLinkMessageMetadata Metadata { get; }

    internal Protocol.ServiceWireV1.MetadataFrame? WireMetadata { get; }

    internal Pb.InstanceRouteV1.Types.Case1? ReadyInstanceRoute { get; }

    public RoutingId? SourceNodeRid { get; }

    public string? SpotId { get; }

    // The addressed channel name for node-level channel records
    // (ChannelSend/ChannelRequest). Null for RID-direct node route records
    // (NodeSend/NodeRequest) and for per-spot route records.
    public string? ChannelName { get; }

    public ulong? RequestSeq { get; }

    public DateTimeOffset ReceivedAt { get; }

    public MeshOperationId OperationId { get; }

    public ulong TargetNodeGeneration { get; private set; }

    public ulong AuthorityOwnerGeneration { get; private set; }

    public ulong OwnerLeaseGeneration { get; private set; }

    internal void RebindAuthority(
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration
    )
    {
        TargetNodeGeneration = targetNodeGeneration;
        AuthorityOwnerGeneration = authorityOwnerGeneration;
        OwnerLeaseGeneration = ownerLeaseGeneration;
    }

    public byte MessageFollowHopCount { get; }

    public ulong SourceNodeGeneration { get; }

    public ZLinkServiceWireCodec.RequestSourceFence? RequestSource { get; }

    internal TimeSpan? RequestDeadline { get; set; }

    public ulong DeadlineUnixMs { get; }
    internal bool InstanceIntent { get; }

    internal ZLinkApplicationJobQueueLease? ApplicationJobAdmission =>
        (_payloadOwner as ZLinkApplicationJobQueueRecordOwner)?.Admission;

    internal ZLinkManagedMeshNode.NativeApplicationReply? NativeApplicationReply =>
        _replyRoute as ZLinkManagedMeshNode.NativeApplicationReply;

    public bool CanReply => _replyRoute is not null;

    public SubmitResult Reply(IReadOnlyList<Message> parts) =>
        _replyRoute switch
        {
            Func<IReadOnlyList<Message>, SubmitResult> callback => callback(parts),
            ZLinkManagedMeshNode.NativeApplicationReply native => native.SubmitParts(parts),
            _ => throw new InvalidOperationException(
                "This route record does not carry a reply token."
            ),
        };

    internal bool TryReplyTerminal(
        RequestResult result,
        uint failureCode,
        out SubmitResult submitResult
    )
    {
        if (_terminalReply is null)
        {
            submitResult = SubmitResult.InvalidState;
            return false;
        }
        submitResult = _terminalReply(result, failureCode);
        return true;
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;
        try
        {
            _handler = null;
            ZLinkMessageParts.DisposeAll(Parts);
        }
        finally
        {
            _payloadOwner?.Dispose();
        }
    }
}

/// <summary>
///     A framework-owned inbound subscription (logical multicast) message.
///     Mirrors the subset of the binding <c>TopicMessage</c> surface the
///     subscription drain consumes (topic, parts).
/// </summary>
internal sealed class ZLinkBackendSubscribeMessage : IDisposable
{
    private readonly IDisposable? _payloadOwner;
    private int _disposed;

    public ZLinkBackendSubscribeMessage(
        string channelName,
        string topic,
        IReadOnlyList<Message> parts,
        ZLinkMessageMetadata? metadata = null,
        IDisposable? payloadOwner = null,
        DateTimeOffset? receivedAt = null,
        TimeProvider? timeProvider = null
    )
    {
        ChannelName = channelName;
        Topic = topic;
        Parts = parts;
        Metadata = metadata ?? ZLinkMessageMetadata.Empty;
        ReceivedAt = (
            receivedAt ?? (timeProvider ?? TimeProvider.System).GetUtcNow()
        ).ToUniversalTime();
        _payloadOwner = payloadOwner;
    }

    public string ChannelName { get; }

    public string Topic { get; }

    public IReadOnlyList<Message> Parts { get; }

    // The immutable application-metadata snapshot decoded from the logical
    // multicast record's application-metadata frame (S8-06A). Empty when none.
    public ZLinkMessageMetadata Metadata { get; }

    public DateTimeOffset ReceivedAt { get; }

    internal ZLinkApplicationJobQueueLease? ApplicationJobAdmission =>
        (_payloadOwner as ZLinkApplicationJobQueueRecordOwner)?.Admission;

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;
        try
        {
            ZLinkMessageParts.DisposeAll(Parts);
        }
        finally
        {
            _payloadOwner?.Dispose();
        }
    }
}
