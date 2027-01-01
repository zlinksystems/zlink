using Zlink.Framework.Runtime.Dispatch;

namespace Zlink.Framework.Runtime.Spots;

internal sealed class ZLinkAcceptedSessionFrameCompletion(Action complete)
{
    private Action? _complete = complete;
    private int _inHandoff;

    internal void MarkCaptured() => Volatile.Write(ref _inHandoff, 1);

    internal ZLinkAcceptedSessionFrameCompletion MarkRestored()
    {
        Volatile.Write(ref _inHandoff, 0);
        return this;
    }

    internal void CompleteIfInHandoff()
    {
        if (Volatile.Read(ref _inHandoff) != 0)
            Complete();
    }

    internal void Complete() => Interlocked.Exchange(ref _complete, null)?.Invoke();
}

internal sealed class ZLinkSpotActorFrame(
    ZLinkApplicationJobOrigin origin,
    ZLinkBackendActorRef actor,
    ZLinkBackendActorRef replyActor,
    RoutingId sourceNodeRid,
    RoutingId sourceSessionRid,
    ulong requestId,
    uint flags,
    ZLinkBackendActorRouteContext routeContext,
    ZlinkStreamHeader header,
    Message body,
    ulong sourceNodeGeneration = 0,
    ZLinkServiceWireCodec.RequestSourceFence? requestSource = null,
    Func<IReadOnlyList<Message>, SubmitResult>? directReply = null,
    ReadOnlyMemory<byte> applicationMetadata = default,
    long? handoffArrivalIndex = null,
    ZLinkAcceptedSessionFrameCompletion? acceptedSessionCompletion = null
) : IDisposable
{
    private Message? _body = body;
    private ZLinkAcceptedSessionFrameCompletion? _acceptedSessionCompletion =
        acceptedSessionCompletion;

    public ZLinkApplicationJobOrigin Origin { get; } = origin;

    public ZLinkBackendActorRef Actor { get; } = actor;

    public ZLinkBackendActorRef ReplyActor { get; } = replyActor;

    public RoutingId SourceNodeRid { get; private set; } = sourceNodeRid;

    public RoutingId SourceSessionRid { get; } = sourceSessionRid;

    internal TimeSpan? RequestDeadline { get; set; }

    public ulong RequestId { get; } = requestId;

    public uint Flags { get; } = flags;

    public ZLinkBackendActorRouteContext RouteContext { get; private set; } = routeContext;

    public ulong SourceNodeGeneration { get; private set; } = sourceNodeGeneration;

    public ZLinkServiceWireCodec.RequestSourceFence? RequestSource { get; private set; } =
        requestSource;

    public Func<IReadOnlyList<Message>, SubmitResult>? DirectReply { get; private set; } =
        directReply;

    public ReadOnlyMemory<byte> ApplicationMetadata { get; private set; } = applicationMetadata;

    // A restored handoff frame must acknowledge the exact journal entry that
    // produced it. Live ingress frames do not have this identity.
    internal long? HandoffArrivalIndex { get; } = handoffArrivalIndex;

    internal ZLinkActorRuntimeState? AcceptedState { get; set; }
    internal Task<bool>? TargetAdmission { get; set; }

    internal void PreserveFollowedDisconnect()
    {
        RouteContext = RouteContext with { IsBoundSessionRoute = false, BoundSession = null };
        ApplicationMetadata = default;
    }

    // The capturing Actor host owns the frozen relay and its reply capability.
    // Keep the original Session identity in the body for the destination Actor turn.
    internal void BindDisconnectRelay(ZLinkServiceWireCodec.RequestSourceFence local)
    {
        if (!RouteContext.IsDisconnectNotification || local.NodeRid != Actor.NodeRid)
            throw new InvalidOperationException("A disconnect relay needs the local Actor owner.");
        PreserveFollowedDisconnect();
        RequestSource = local;
        SourceNodeRid = local.NodeRid;
        SourceNodeGeneration = local.NodeGeneration;
    }

    internal void BindSessionIngress(ZLinkActorBoundSession binding, ulong sequence)
    {
        SourceNodeRid = binding.SessionNodeRid ?? Actor.NodeRid;
        SourceNodeGeneration = binding.SessionOwnerNodeGeneration;
        if (
            RequestSource is not { } source
            || source.NodeRid != SourceNodeRid
            || source.NodeGeneration != SourceNodeGeneration
        )
            RequestSource = new(
                binding.SessionOwnerId,
                binding.SessionOwnerLeaseGeneration,
                SourceNodeRid,
                SourceNodeGeneration
            );
        ApplicationMetadata = ZLinkActorBoundSessionHandoffMetadata.Encode(
            new(
                Actor.ActorId,
                Actor.Generation,
                SourceSessionRid,
                binding.BindingToken,
                binding.BindingGeneration,
                sequence
            )
        );
    }

    public ulong RelocationReplyRouteId { get; private set; }

    internal void BindRelocationReplyRoute(ulong replyRouteId)
    {
        if (replyRouteId == 0 || RelocationReplyRouteId != 0)
            throw new InvalidOperationException(
                "The Actor frame relocation reply route is invalid."
            );
        RelocationReplyRouteId = replyRouteId;
        RouteContext = RouteContext with { ReplyRequestId = replyRouteId };
    }

    internal void BindRelocationReplyCapability(
        string replyCapability,
        Func<IReadOnlyList<Message>, SubmitResult> directReply
    )
    {
        if (string.IsNullOrWhiteSpace(replyCapability) || RouteContext.ReplyCapability is not null)
            throw new InvalidOperationException(
                "The Actor frame relocation reply capability is invalid."
            );
        RouteContext = RouteContext with { ReplyCapability = replyCapability };
        DirectReply = directReply;
    }

    public ZlinkStreamHeader Header { get; } = header;

    public Message Body => _body ?? throw new ObjectDisposedException(nameof(ZLinkSpotActorFrame));

    internal ZLinkAcceptedSessionFrameCompletion? DetachAcceptedSessionCompletion() =>
        Interlocked.Exchange(ref _acceptedSessionCompletion, null);

    public void Dispose()
    {
        Interlocked.Exchange(ref _body, null)?.Dispose();
        Interlocked.Exchange(ref _acceptedSessionCompletion, null)?.Complete();
    }
}

internal sealed class ZLinkSpotActorFrameBatch(
    IReadOnlyList<ZLinkSpotActorFrame> frames,
    Action? completion = null,
    IDisposable? payloadOwner = null,
    ZLinkApplicationJobQueueLease? applicationJobAdmission = null
) : IDisposable
{
    private int _disposed;

    public int Count => frames.Count;

    public ZLinkSpotActorFrame this[int index] => frames[index];

    internal ZLinkApplicationJobQueueLease? ApplicationJobAdmission =>
        applicationJobAdmission ?? (payloadOwner as ZLinkApplicationJobQueueRecordOwner)?.Admission;

    public long RetainedBytes
    {
        get
        {
            long bytes = 0;
            foreach (var frame in frames)
                bytes = checked(bytes + frame.Body.Size + frame.ApplicationMetadata.Length);
            return bytes;
        }
    }

    public ZLinkSpotActorFrameBatch WithCompletion(Action onCompleted) =>
        new(
            frames,
            completion is null
                ? onCompleted
                : () =>
                {
                    try
                    {
                        completion();
                    }
                    finally
                    {
                        onCompleted();
                    }
                },
            payloadOwner,
            applicationJobAdmission
        );

    internal (ZLinkSpotActorFrameBatch? Matching, ZLinkSpotActorFrameBatch? Remaining) Partition(
        Func<ZLinkSpotActorFrame, bool> predicate
    )
    {
        var matchCount = 0;
        for (var index = 0; index < frames.Count; index++)
            if (predicate(frames[index]))
                matchCount++;

        if (matchCount == frames.Count)
            return (this, null);
        if (matchCount == 0)
            return (null, this);

        var matching = new List<ZLinkSpotActorFrame>(matchCount);
        var remaining = new List<ZLinkSpotActorFrame>(frames.Count - matchCount);
        for (var index = 0; index < frames.Count; index++)
        {
            var frame = frames[index];
            if (predicate(frame))
                matching.Add(frame);
            else
                remaining.Add(frame);
        }

        var inheritedAdmission = ApplicationJobAdmission;
        var pendingPartitions = 2;
        void ReleaseSharedOwner()
        {
            if (Interlocked.Decrement(ref pendingPartitions) != 0)
                return;
            try
            {
                completion?.Invoke();
            }
            finally
            {
                payloadOwner?.Dispose();
            }
        }

        return (
            new ZLinkSpotActorFrameBatch(
                matching,
                ReleaseSharedOwner,
                applicationJobAdmission: inheritedAdmission
            ),
            new ZLinkSpotActorFrameBatch(
                remaining,
                ReleaseSharedOwner,
                applicationJobAdmission: inheritedAdmission
            )
        );
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;

        try
        {
            foreach (var frame in frames)
                frame.Dispose();
        }
        finally
        {
            try
            {
                completion?.Invoke();
            }
            finally
            {
                payloadOwner?.Dispose();
            }
        }
    }
}

internal static class ZLinkSpotActorFrameReader
{
    public static bool TryRead(
        ZLinkApplicationJobOrigin origin,
        IReadOnlyList<ZLinkBackendActorPart> parts,
        ref int index,
        ZLinkBackendActorPart headerPart,
        bool captureFlow,
        out ZLinkSpotActorFrame frame
    )
    {
        ZlinkStreamHeader header;
        try
        {
            header = ZLinkStreamProtocolDefaults.DecodeHeader(
                headerPart.Message.AsReadOnlyMemory(),
                captureFlow
            );
        }
        catch
        {
            DisposeContinuationParts(parts, ref index, headerPart.More);
            frame = null!;
            return false;
        }
        finally
        {
            headerPart.Message.Dispose();
        }

        var body = TakeBodyPart(parts, ref index, headerPart.More);
        if (body is null)
        {
            frame = null!;
            return false;
        }

        frame = new ZLinkSpotActorFrame(
            origin,
            headerPart.Actor,
            headerPart.ReplyActor ?? headerPart.Actor,
            headerPart.SourceNodeRid,
            headerPart.SourceSessionRid,
            headerPart.RequestId,
            headerPart.Flags,
            headerPart.RouteContext,
            header,
            body,
            headerPart.SourceNodeGeneration,
            headerPart.RequestSource,
            headerPart.DirectReply,
            headerPart.ApplicationMetadata
        );
        return true;
    }

    private static Message? TakeBodyPart(
        IReadOnlyList<ZLinkBackendActorPart> parts,
        ref int index,
        bool hasBody
    )
    {
        if (!hasBody)
            return Message.From(ReadOnlySpan<byte>.Empty);

        if (index >= parts.Count)
            return null;

        return parts[index++].Message;
    }

    private static void DisposeContinuationParts(
        IReadOnlyList<ZLinkBackendActorPart> parts,
        ref int index,
        bool hasMore
    )
    {
        while (hasMore && index < parts.Count)
        {
            var part = parts[index++];
            hasMore = part.More;
            part.Message.Dispose();
        }
    }
}
