using Google.Protobuf;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Zlink.Framework.Runtime.Spots;
using Command = Zlink.Framework.Runtime.Protocol.ServiceWireV1.ServiceRecord.CommandOneofCase;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Service;

internal static partial class ZLinkServiceWireCodec
{
    [ThreadStatic]
    private static ApplicationHeadWriter? _applicationHeadWriter;

    internal static byte[] EncodeApplicationRecord(
        Command command,
        ulong correlation,
        string? channel,
        Pb.MetadataFrame? metadata,
        long payloadBytes
    ) =>
        WriteApplicationHead(
            command,
            correlation,
            channel,
            metadata,
            payloadBytes,
            WriteServiceHeadBytes
        );

    internal static Message EncodeNativeApplicationHead(
        Command command,
        ulong correlation,
        string? channel,
        Pb.MetadataFrame? metadata,
        long payloadBytes
    ) =>
        WriteApplicationHead(
            command,
            correlation,
            channel,
            metadata,
            payloadBytes,
            WriteNativeServiceHead
        );

    private static T WriteApplicationHead<T>(
        Command command,
        ulong correlation,
        string? channel,
        Pb.MetadataFrame? metadata,
        long payloadBytes,
        Func<Pb.ServiceRecord, T> write
    ) =>
        (_applicationHeadWriter ??= new()).Write(
            command,
            correlation,
            channel,
            metadata,
            payloadBytes,
            write
        );

    internal static byte[] EncodeApplicationRecord(
        Pb.ServiceRecord wire,
        long payloadBytes,
        long? maxPayloadBytes = null
    )
    {
        ValidateApplicationRecord(wire, payloadBytes, maxPayloadBytes);
        return WriteServiceHeadBytes(wire);
    }

    internal static ReadOnlyMemory<byte>[] EncodeApplicationFrames(
        Pb.ServiceRecord wire,
        ReadOnlyMemory<byte> payload,
        long? maxPayloadBytes = null
    ) => [EncodeApplicationRecord(wire, payload.Length, maxPayloadBytes), payload];

    private static void ValidateApplicationRecord(
        Pb.ServiceRecord wire,
        long payloadBytes,
        long? maxPayloadBytes = null
    )
    {
        var context = new ValidatorContext
        {
            PayloadBytes = payloadBytes,
            MaxPayloadBytes = maxPayloadBytes,
        };
        if (ServiceWireValidator.Validate(wire, context) is { } error)
            throw new ArgumentException(
                $"Invalid application record at {error.Field} ({error.Rule})."
            );
    }

    internal static byte[] WriteServiceHeadBytes(Pb.ServiceRecord wire)
    {
        var encoded = new byte[wire.CalculateSize()];
        wire.WriteTo(encoded.AsSpan());
        return encoded;
    }

    private static Message WriteNativeServiceHead(Pb.ServiceRecord wire)
    {
        var encoded = Message.Allocate(wire.CalculateSize());
        try
        {
            wire.WriteTo(encoded.AsSpan());
            return encoded;
        }
        catch
        {
            encoded.Dispose();
            throw;
        }
    }

    // Generated messages are scratch for synchronous validation and writing.
    // Only the encoded head crosses the call boundary.
    private sealed class ApplicationHeadWriter
    {
        private readonly Pb.ServiceRecord _wire = new();
        private readonly Pb.NodeSend _nodeSend;
        private readonly Pb.NodeRequest _nodeRequest;
        private readonly Pb.ChannelSend _channelSend;
        private readonly Pb.ChannelRequest _channelRequest;

        internal ApplicationHeadWriter()
        {
            var descriptor = FrameworkMultipartDescriptor();
            _nodeSend = new() { PayloadDescriptor = descriptor };
            _nodeRequest = new() { PayloadDescriptor = descriptor };
            _channelSend = new() { PayloadDescriptor = descriptor };
            _channelRequest = new() { PayloadDescriptor = descriptor };
        }

        internal T Write<T>(
            Command command,
            ulong correlation,
            string? channel,
            Pb.MetadataFrame? metadata,
            long payloadBytes,
            Func<Pb.ServiceRecord, T> write
        )
        {
            switch (command)
            {
                case Command.NodeSend:
                    _nodeSend.Metadata = metadata;
                    _wire.NodeSend = _nodeSend;
                    break;
                case Command.NodeRequest:
                    _nodeRequest.Correlation = correlation;
                    _nodeRequest.Metadata = metadata;
                    _wire.NodeRequest = _nodeRequest;
                    break;
                case Command.ChannelSend:
                    _channelSend.ChannelName = channel!;
                    _wire.ChannelSend = _channelSend;
                    break;
                case Command.ChannelRequest:
                    _channelRequest.Correlation = correlation;
                    _channelRequest.ChannelName = channel!;
                    _wire.ChannelRequest = _channelRequest;
                    break;
                default:
                    throw new ArgumentOutOfRangeException(nameof(command));
            }

            try
            {
                ValidateApplicationRecord(_wire, payloadBytes);
                return write(_wire);
            }
            finally
            {
                _nodeSend.Metadata = null;
                _nodeRequest.Metadata = null;
                _channelSend.ChannelName = string.Empty;
                _channelRequest.ChannelName = string.Empty;
            }
        }
    }

    internal static byte[] EncodeLogicalMulticastRecord(
        string channel,
        string topic,
        string sourceSpot,
        Pb.MetadataFrame? metadata,
        long payloadBytes
    ) =>
        EncodeApplicationRecord(
            new Pb.ServiceRecord
            {
                LogicalMulticast = new()
                {
                    ChannelName = channel,
                    Topic = topic,
                    SourceSpotId = sourceSpot,
                    Metadata = metadata,
                    PayloadDescriptor = FrameworkMultipartDescriptor(),
                },
            },
            payloadBytes
        );

    internal static byte[] EncodeSpotRecord(
        bool request,
        ulong correlation,
        MeshOperationId operation,
        string sourceSpot,
        string targetSpot,
        ulong targetSpotGeneration,
        RoutingId targetNode,
        ulong targetGeneration,
        ulong authorityGeneration,
        ulong leaseGeneration,
        byte hop,
        long payloadBytes
    ) =>
        EncodeApplicationRecord(
            CreateSpotRecord(
                request,
                correlation,
                operation,
                sourceSpot,
                targetSpot,
                targetSpotGeneration,
                targetNode,
                targetGeneration,
                authorityGeneration,
                leaseGeneration,
                hop
            ),
            payloadBytes
        );

    private static Pb.ServiceRecord CreateSpotRecord(
        bool request,
        ulong correlation,
        MeshOperationId operation,
        string sourceSpot,
        string targetSpot,
        ulong targetSpotGeneration,
        RoutingId targetNode,
        ulong targetGeneration,
        ulong authorityGeneration,
        ulong leaseGeneration,
        byte hop
    )
    {
        var fence = new Pb.SpotRouteFence
        {
            SpotId = targetSpot,
            SpotObjectGeneration = targetSpotGeneration,
            TargetNodeRid = ByteString.CopyFrom(targetNode.ToBytes()),
            TargetNodeGeneration = targetGeneration,
            ExpectedAuthorityOwnerGeneration = authorityGeneration,
            ExpectedOwnerLeaseGeneration = leaseGeneration,
        };
        var id = new Pb.OperationId { High = operation.High, Low = operation.Low };
        var descriptor = FrameworkMultipartDescriptor();
        return request
            ? new Pb.ServiceRecord
            {
                SpotRequest = new()
                {
                    Correlation = correlation,
                    Operation = id,
                    MessageFollowHopCount = hop,
                    SourceSpotId = sourceSpot,
                    TargetSpot = fence,
                    PayloadDescriptor = descriptor,
                },
            }
            : new Pb.ServiceRecord
            {
                SpotSend = new()
                {
                    Operation = id,
                    MessageFollowHopCount = hop,
                    SourceSpotId = sourceSpot,
                    TargetSpot = fence,
                    PayloadDescriptor = descriptor,
                },
            };
    }

    internal static long MeasureSpotMessageFollowEncodedBytes(
        bool request,
        MeshOperationId operation,
        string sourceSpot,
        string targetSpot,
        ulong targetSpotGeneration,
        RoutingId targetNode,
        ulong targetGeneration,
        ulong authorityGeneration,
        ulong leaseGeneration,
        byte hop,
        IReadOnlyList<Message> parts,
        Pb.MetadataFrame? metadata
    )
    {
        var payloadBytes = checked(
            ZLinkApplicationPayloadEnvelopeCodec.GetMultipartPayloadLength(parts)
            + ZLinkEnvelopeCodec.MeasureRouteMetadataSizeDelta(parts, metadata)
        );
        // Admission precedes allocation of the outgoing request correlation.
        var head = CreateSpotRecord(
            request,
            request ? (ulong)ServiceWireValidator.BOUNDS.signed64Max : 0,
            operation,
            sourceSpot,
            targetSpot,
            targetSpotGeneration,
            targetNode,
            targetGeneration,
            authorityGeneration,
            leaseGeneration,
            hop
        );
        return checked(head.CalculateSize() + payloadBytes);
    }

    internal static Pb.BoundSessionTail CreateActorBoundSessionTail(
        RoutingId sessionRid,
        ulong bindingGeneration,
        ulong sessionSequence
    ) =>
        new()
        {
            SourceSessionRid = ByteString.CopyFrom(sessionRid.ToBytes()),
            SourceBindingGeneration = bindingGeneration,
            SourceSessionSequence = sessionSequence,
        };

    internal static byte[] EncodeActorRecord(
        bool request,
        ulong correlation,
        MeshOperationId operation,
        ActorRef actor,
        ulong targetGeneration,
        ulong authorityGeneration,
        ulong leaseGeneration,
        long payloadBytes,
        byte hop = 0,
        Pb.BoundSessionTail? boundSession = null,
        Pb.MetadataFrame? metadata = default,
        ulong? deadlineUnixMs = null
    ) =>
        WriteServiceHeadBytes(
            CreateActorRecord(
                request,
                correlation,
                operation,
                actor,
                targetGeneration,
                authorityGeneration,
                leaseGeneration,
                payloadBytes,
                hop,
                boundSession,
                metadata,
                deadlineUnixMs
            )
        );

    internal static Pb.ServiceRecord CreateActorRecord(
        bool request,
        ulong correlation,
        MeshOperationId operation,
        ActorRef actor,
        ulong targetGeneration,
        ulong authorityGeneration,
        ulong leaseGeneration,
        long payloadBytes,
        byte hop = 0,
        Pb.BoundSessionTail? boundSession = null,
        Pb.MetadataFrame? metadata = default,
        ulong? deadlineUnixMs = null
    )
    {
        var fence = new Pb.ActorRouteFence
        {
            ActorId = actor.ActorId,
            ActorObjectGeneration = actor.ObjectGeneration,
            TargetNodeRid = ByteString.CopyFrom(actor.NodeRid.ToBytes()),
            TargetNodeGeneration = targetGeneration,
            ExpectedAuthorityOwnerGeneration = authorityGeneration,
            ExpectedOwnerLeaseGeneration = leaseGeneration,
        };
        var id = new Pb.OperationId { High = operation.High, Low = operation.Low };
        var descriptor = FrameworkMultipartDescriptor();
        Pb.ServiceRecord wire;
        if (request)
        {
            var actorRequest = new Pb.ActorRequest
            {
                Correlation = correlation,
                Operation = id,
                MessageFollowHopCount = hop,
                TargetActor = fence,
                BoundSessionTail = boundSession,
                Metadata = metadata,
                PayloadDescriptor = descriptor,
            };
            if (deadlineUnixMs is > 0)
                actorRequest.DeadlineUnixMs = deadlineUnixMs.Value;
            wire = new Pb.ServiceRecord { ActorRequest = actorRequest };
        }
        else
        {
            wire = new Pb.ServiceRecord
            {
                ActorSend = new()
                {
                    Operation = id,
                    MessageFollowHopCount = hop,
                    TargetActor = fence,
                    BoundSessionTail = boundSession,
                    Metadata = metadata,
                    PayloadDescriptor = descriptor,
                },
            };
        }
        ValidateApplicationRecord(wire, payloadBytes);
        return wire;
    }

    internal static ReceivedWireDeadline? CaptureWireRequestDeadline(
        ulong deadlineUnixMs,
        TimeProvider clock
    )
    {
        if (deadlineUnixMs is 0 or > long.MaxValue)
            return null;
        var receivedUtcMs = clock.GetUtcNow().ToUnixTimeMilliseconds();
        var receivedTimestamp = clock.GetTimestamp();
        var remainingMs = checked((long)deadlineUnixMs) - receivedUtcMs;
        if (remainingMs <= 0)
            return null;
        const long MaxTimeSpanMilliseconds = 922_337_203_685L;
        var remaining =
            remainingMs >= MaxTimeSpanMilliseconds
                ? TimeSpan.MaxValue
                : TimeSpan.FromMilliseconds(remainingMs);
        return new ReceivedWireDeadline(remaining, receivedTimestamp, clock);
    }

    internal static IMessage? ActorCommand(Pb.ServiceRecord wire) =>
        (IMessage?)wire.ActorSend ?? wire.ActorRequest;

    internal static StatefulRecord ProjectStateful(
        Pb.ServiceRecord wire,
        string meshName,
        TimeProvider? clock = null
    )
    {
        var operation =
            wire.SpotSend?.Operation
            ?? wire.SpotRequest?.Operation
            ?? wire.ActorSend?.Operation
            ?? wire.ActorRequest!.Operation;
        var hop =
            wire.SpotSend?.MessageFollowHopCount
            ?? wire.SpotRequest?.MessageFollowHopCount
            ?? wire.ActorSend?.MessageFollowHopCount
            ?? wire.ActorRequest!.MessageFollowHopCount;
        var id = new MeshOperationId(operation.High, operation.Low);
        var command = (Command)wire.CommandCase;
        if ((wire.SpotSend?.TargetSpot ?? wire.SpotRequest?.TargetSpot) is { } spot)
            return new StatefulRecord(
                command,
                wire.SpotRequest?.Correlation ?? 0,
                id,
                wire.SpotSend?.SourceSpotId ?? wire.SpotRequest!.SourceSpotId,
                spot.SpotId,
                spot.SpotObjectGeneration,
                default,
                RoutingId.From(spot.TargetNodeRid.Span),
                spot.TargetNodeGeneration,
                spot.ExpectedAuthorityOwnerGeneration,
                spot.ExpectedOwnerLeaseGeneration,
                checked((byte)hop),
                false
            );

        var actor = wire.ActorSend?.TargetActor ?? wire.ActorRequest!.TargetActor;
        var node = RoutingId.From(actor.TargetNodeRid.Span);
        var source = wire.ActorSend?.SourceActor ?? wire.ActorRequest?.SourceActor;
        var deadlineUnixMs = wire.ActorRequest is { HasDeadlineUnixMs: true } actorRequest
            ? actorRequest.DeadlineUnixMs
            : 0;
        var receivedRequestDeadline = wire.ActorRequest is not null
            ? CaptureWireRequestDeadline(deadlineUnixMs, clock ?? TimeProvider.System)
            : null;
        return new StatefulRecord(
            command,
            wire.ActorRequest?.Correlation ?? 0,
            id,
            string.Empty,
            string.Empty,
            0,
            new ActorRef(actor.ActorId, actor.ActorObjectGeneration, meshName, node),
            node,
            actor.TargetNodeGeneration,
            actor.ExpectedAuthorityOwnerGeneration,
            actor.ExpectedOwnerLeaseGeneration,
            checked((byte)hop),
            wire.ActorSend?.Metadata is not null || wire.ActorRequest?.Metadata is not null,
            SourceActor: source is null ? null : (source.ActorId, source.Generation),
            BoundSession: wire.ActorSend?.BoundSessionTail ?? wire.ActorRequest?.BoundSessionTail,
            DeadlineUnixMs: deadlineUnixMs,
            ReceivedRequestDeadline: receivedRequestDeadline,
            HasResolvedRequestDeadline: wire.ActorRequest is not null
        );
    }
}
