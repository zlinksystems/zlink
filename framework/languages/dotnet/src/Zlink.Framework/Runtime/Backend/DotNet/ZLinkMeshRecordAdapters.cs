using Google.Protobuf;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Backend.DotNet.Mappings;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Zlink.Framework.Runtime.Spots;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Backend.DotNet;

// Adapts 10.0.0 MeshReceiveRecord payloads into the framework-owned seam objects
// the actor/lifecycle/join plane already consumes.
internal static class ZLinkMeshRecordAdapters
{
    // Session binding §7 permits forwarded notifications after the owner exits.
    internal static bool IsDisconnectNotification(MeshReceiveBatch batch, int index)
    {
        var record = batch[index];
        if (
            record.Kind != MeshRecordKind.ActorRequest
            || record.ActorPacket
                is not Pb.ActorRequest
                {
                    SourceActor: null,
                    PayloadDescriptor: { } descriptor
                } request
            || !ZLinkServiceWireCodec.IsFrameworkMultipartDescriptor(descriptor)
            || batch.GetMessageCount(index) != 2
        )
            return false;

        var parts = batch.RetainMessage(index);
        try
        {
            var header = Streams.ZLinkStreamProtocolDefaults.DecodeHeader(
                parts[0].AsReadOnlyMemory(),
                false
            );
            return header.Kind == ZlinkStreamMessageKind.Request
                && ZLinkActorBoundSessionRelay.IsSessionDisconnectedRelay(
                    header,
                    parts[1].AsReadOnlySpan(),
                    record.MessageFollowHopCount == 0 ? record.SourceNodeRid : default,
                    record.SourceBindingGeneration,
                    request.BoundSessionTail?.SourceBindingGeneration
                );
        }
        catch (Exception)
        {
            return false;
        }
        finally
        {
            foreach (var part in parts)
                part.Dispose();
        }
    }

    internal static IReadOnlyList<Message> EncodeCanonicalActorJoinFrames(
        ActorJoinRequest request,
        ZLinkApplicationPayloadEnvelope? application
    )
    {
        var head = EncodeCanonicalActorJoinHead(request, application);
        return application is { } payload
            ? [Message.From(head), Message.From(payload.Payload)]
            : [Message.From(head)];
    }

    internal static byte[] EncodeCanonicalActorJoinHead(
        ActorJoinRequest request,
        ZLinkApplicationPayloadEnvelope? application = null
    ) =>
        EncodeCanonicalActorJoinHead(
            request,
            application is { } payload
                ? new Pb.PayloadDescriptor
                {
                    PacketName = payload.PacketName,
                    ContentType = payload.ContentType,
                }
                : null,
            application?.Payload.Length ?? 0
        );

    internal static byte[] EncodeCanonicalActorJoinHead(
        ActorJoinRequest request,
        Pb.PayloadDescriptor? descriptor,
        long payloadBytes
    )
    {
        var wire = new Pb.ServiceRecord
        {
            ActorJoin = new()
            {
                Correlation = request.Correlation,
                Actor = new()
                {
                    ActorId = request.Actor.ActorId,
                    ActorObjectGeneration = request.Actor.ObjectGeneration,
                    TargetNodeRid = ByteString.CopyFrom(request.Actor.NodeRid.ToBytes()),
                    TargetNodeGeneration = request.ActorNodeGeneration,
                    ExpectedAuthorityOwnerGeneration = request.ActorAuthorityOwnerGeneration,
                    ExpectedOwnerLeaseGeneration = request.ActorOwnerLeaseGeneration,
                },
                Entry = request.Entry,
                TargetSpot = new()
                {
                    SpotId = request.TargetSpotId,
                    SpotObjectGeneration = request.TargetSpotGeneration,
                    TargetNodeRid = ByteString.CopyFrom(request.TargetNodeRid.ToBytes()),
                    TargetNodeGeneration = request.TargetNodeGeneration,
                    ExpectedAuthorityOwnerGeneration = request.TargetAuthorityOwnerGeneration,
                    ExpectedOwnerLeaseGeneration = request.TargetOwnerLeaseGeneration,
                },
                PayloadDescriptor = descriptor,
            },
        };
        var context = new ValidatorContext { PayloadBytes = payloadBytes };
        if (ServiceWireValidator.Validate(wire, context) is { } error)
            throw new ArgumentException($"Invalid Actor Join at {error.Field} ({error.Rule}).");
        return wire.ToByteArray();
    }

    public static ZLinkBackendActorJoinRequest ToActorJoinRequest(
        MeshReceiveBatch batch,
        int index,
        MeshReceiveRecord record
    )
    {
        IReadOnlyList<Message> parts = batch.RetainMessage(index);
        if (parts.Count == 0)
            parts = new[] { Message.From(ReadOnlySpan<byte>.Empty) };
        var canonical = TryDecodeCanonicalActorJoin(
            parts,
            record.ActorControl?.CurrentActor.MeshName ?? string.Empty
        );
        var message = parts[0];
        var epoch = record.ActorControl?.CurrentMembershipEpoch ?? 0;
        // Locally submitted joins leave the record's SourceActor zero-filled;
        // the control payload names the joining actor.
        var joiningActor = record.SourceActor.ActorId is { Length: > 0 }
            ? record.SourceActor
            : record.ActorControl?.CurrentActor ?? record.SourceActor;
        return new ZLinkMeshActorJoinRequest(
            joiningActor.ToBackend(),
            joiningActor.ToBackend(),
            record.SourceNodeRid,
            record.SourceSpotId,
            epoch,
            message,
            parts,
            record,
            canonical
        );
    }

    internal static ZLinkCanonicalActorJoin? TryDecodeCanonicalActorJoin(
        IReadOnlyList<Message> parts,
        string meshName
    )
    {
        if (
            !ZLinkServiceWireCodec.TryDecodeWireRecord(parts, out var wire, out var record, out _)
            || wire.ActorJoin is not { } body
            || !TryProjectCanonicalActorJoin(body, meshName, out var request)
        )
            return null;

        ZLinkApplicationPayloadEnvelope? application = body.PayloadDescriptor is { } descriptor
            ? new(descriptor.PacketName, descriptor.ContentType, record.Payload.ToArray())
            : null;
        return new(request, application);
    }

    internal static bool TryProjectCanonicalActorJoin(
        Pb.ActorJoin body,
        string meshName,
        out ZLinkServiceWireCodec.ActorJoinRequestRecord request
    )
    {
        request = default;
        try
        {
            request = new(
                new ActorJoinRequest(
                    body.Correlation,
                    new ActorRef(
                        body.Actor.ActorId,
                        body.Actor.ActorObjectGeneration,
                        meshName,
                        RoutingId.From(body.Actor.TargetNodeRid.Span)
                    ),
                    body.Actor.TargetNodeGeneration,
                    body.Actor.ExpectedAuthorityOwnerGeneration,
                    body.Actor.ExpectedOwnerLeaseGeneration,
                    body.Entry,
                    body.TargetSpot.SpotId,
                    body.TargetSpot.SpotObjectGeneration,
                    RoutingId.From(body.TargetSpot.TargetNodeRid.Span),
                    body.TargetSpot.TargetNodeGeneration,
                    body.TargetSpot.ExpectedAuthorityOwnerGeneration,
                    body.TargetSpot.ExpectedOwnerLeaseGeneration
                )
            );
            return true;
        }
        catch (ArgumentException)
        {
            return false;
        }
    }

    public static ZLinkBackendSpotActorLifecycleEvent? ToLifecycleEvent(ActorControlRecord control)
    {
        var kind = control.Kind switch
        {
            ActorLifecycleKind.Joined => ZLinkBackendActorLifecycleEventKind.Joined,
            ActorLifecycleKind.Left => ZLinkBackendActorLifecycleEventKind.Left,
            ActorLifecycleKind.Disconnected => ZLinkBackendActorLifecycleEventKind.Disconnected,
            _ => (ZLinkBackendActorLifecycleEventKind?)null,
        };
        if (kind is not { } lifecycleKind)
            return null;

        var info = new ZLinkBackendSpotActorLifecycleInfo(
            control.PreviousActor.ActorId is { Length: > 0 }
                ? control.PreviousActor.ToBackend()
                : null,
            control.CurrentActor.ActorId is { Length: > 0 }
                ? control.CurrentActor.ToBackend()
                : null,
            control.PreviousSpotId,
            control.CurrentSpotId,
            control.CurrentMembershipEpoch,
            0
        );
        return new ZLinkBackendSpotActorLifecycleEvent(lifecycleKind, info);
    }

    public static IReadOnlyList<ZLinkBackendActorPart> ToActorParts(
        MeshReceiveBatch batch,
        int index,
        MeshReceiveRecord record,
        ActorRef ownerActor = default,
        ulong requestId = 0,
        ZLinkServiceWireCodec.RequestSourceFence? requestSource = null,
        Func<IReadOnlyList<Message>, SubmitResult>? directReply = null
    )
    {
        var partCount = batch.GetMessageCount(index);
        if (partCount == 0)
            return Array.Empty<ZLinkBackendActorPart>();

        var packet = record.ActorPacket;
        var send = packet as Pb.ActorSend;
        var request = packet as Pb.ActorRequest;
        var boundSession = send?.BoundSessionTail ?? request?.BoundSessionTail;
        // A first-hop Actor client addresses the current mailbox. Bound
        // Session and followed packets retain the exact incoming incarnation.
        var target =
            boundSession is not null || record.MessageFollowHopCount != 0
                ? send?.TargetActor ?? request?.TargetActor
                : null;
        var actorRef =
            target is not null
                ? new ActorRef(
                    target.ActorId,
                    target.ActorObjectGeneration,
                    ownerActor.MeshName,
                    ownerActor.NodeRid
                )
            : packet is null && record.SourceActor.ActorId is { Length: > 0 } ? record.SourceActor
            : ownerActor;
        if (actorRef.ActorId is not { Length: > 0 })
            return Array.Empty<ZLinkBackendActorPart>();

        var actor = actorRef.ToBackend();
        // RequestId is the source-allocated reply route (wire correlation).
        // OperationId remains the independent durable dedupe identity.
        var flags = record.Kind == MeshRecordKind.ActorRequest ? 1u : 0u;
        var sourceSession =
            boundSession is not null ? RoutingId.From(boundSession.SourceSessionRid.Span)
            : string.IsNullOrEmpty(record.SourceSpotId) ? default
            : ZLinkSpotId.ToNativeRoutingId(record.SourceSpotId);
        var routeContext = new ZLinkBackendActorRouteContext(
            record.OperationId,
            record.MessageFollowHopCount,
            record.TargetNodeGeneration,
            record.AuthorityOwnerGeneration,
            record.OwnerLeaseGeneration,
            requestId,
            flags,
            // Core uses ulong.MaxValue for an unbounded operation.
            // Framework wire contracts use 0 for the same meaning.
            DeadlineUnixMs: NormalizeDeadline(record.DeadlineUnixMs),
            IsBoundSessionRoute: boundSession is not null,
            BoundSession: boundSession
        )
        {
            IsDisconnectNotification =
                requestSource is null && IsDisconnectNotification(batch, index),
            WireMetadata = record.ApplicationMetadata ?? send?.Metadata ?? request?.Metadata,
            RequestDeadline = record.RequestDeadline,
            HasResolvedRequestDeadline = record.HasResolvedRequestDeadline,
        };
        var parts = new ZLinkBackendActorPart[partCount];
        var messages = batch.TakeMessage(index);
        for (var i = 0; i < parts.Length; i++)
            parts[i] = new ZLinkBackendActorPart(
                actor,
                record.SourceNodeRid,
                sourceSession,
                requestId,
                flags,
                messages[i],
                i + 1 < parts.Length,
                RouteContext: routeContext,
                SourceNodeGeneration: record.SourceBindingGeneration,
                RequestSource: requestSource,
                DirectReply: i == 0 ? directReply : null
            );
        return parts;
    }

    internal static ulong NormalizeDeadline(ulong deadlineUnixMs)
    {
        if (deadlineUnixMs <= long.MaxValue)
            return deadlineUnixMs;
        if (deadlineUnixMs == ulong.MaxValue)
            return 0;
        throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.ProtocolError,
            $"Actor message deadline '{deadlineUnixMs}' is outside the supported range."
        );
    }
}

// Framework actor-join request that carries the originating pull-dispatch record
// so ReplyActorJoin can route the admission reply through MeshReceiveRecord.
internal sealed class ZLinkMeshActorJoinRequest(
    ZLinkBackendActorRef sourceActor,
    ZLinkBackendActorRef targetActor,
    RoutingId sourceNodeRid,
    string targetSpotId,
    ulong joinEpoch,
    Message message,
    IReadOnlyList<Message> parts,
    MeshReceiveRecord record,
    ZLinkCanonicalActorJoin? canonical
)
    : ZLinkBackendActorJoinRequest(
        sourceActor,
        targetActor,
        sourceNodeRid,
        targetSpotId,
        joinEpoch,
        message,
        parts,
        canonical
    )
{
    private readonly MeshReceiveRecord _record = record;

    public SubmitResult ReplyJoin(int joinResultCode, IReadOnlyList<Message> parts)
    {
        var result = joinResultCode == 0 ? ActorJoinResult.Accepted : ActorJoinResult.Rejected;
        return _record.ReplyJoin(result, parts);
    }

    public SubmitResult ReplyTerminal(RequestResult result, uint failureCode) =>
        _record.ReplyTerminal(result, failureCode);
}
