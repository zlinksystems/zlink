using System.Buffers.Binary;
using System.Text;
using Google.Protobuf;
using Zlink.Framework.Contracts.Streams;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using Zlink.Framework.Runtime.Streams;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Actors;

internal sealed record ZLinkCanonicalActorAcceptedFrame(
    ZLinkActorAcceptedRecord Accepted,
    ZLinkBackendActorRef TargetActor,
    RoutingId TargetNodeRid
)
{
    internal ZLinkActorHandoffFrame Frame => Accepted.Frame;
    internal ZLinkServiceWireCodec.RequestSourceFence Source => Accepted.RequestSource;
}

internal static class ZLinkCanonicalActorAcceptedJournal
{
    private const byte FramePayloadVersion = 1;
    private const byte BoundSessionFramePayloadVersion = 2;
    private const uint RequestFlag = 1U;
    private const string ReplayFrameMetadataKey = "__zlink.actorReplayFrame";
    private const string FollowHopMetadataKey = "__zlink.messageFollowHopCount";
    private static readonly UTF8Encoding StrictUtf8 = new(false, true);

    internal static ZLinkServiceWireCodec.FrozenRecord Encode(
        ZLinkActorAcceptedRecord accepted,
        ZLinkBackendActorRef targetActor
    )
    {
        ArgumentNullException.ThrowIfNull(accepted);
        var frame = accepted.Frame;
        var source = accepted.RequestSource;
        var boundSession = frame.BoundSessionSource;
        ArgumentNullException.ThrowIfNull(frame);
        ValidateSource(source);
        if (
            !frame.SourceNodeRid.AsSpan().SequenceEqual(source.NodeRid.ToBytes())
            || frame.SourceNodeGeneration != source.NodeGeneration
        )
            throw new InvalidOperationException(
                "The accepted Actor frame does not match its request-source identity."
            );
        var operation = frame.RouteContext.OperationId;
        var request = (frame.Flags & RequestFlag) != 0;
        var replyRoute = frame.RelocationReplyRouteId;
        if (
            operation == default
            || targetActor.ActorId is not { Length: > 0 }
            || targetActor.Generation == 0
            || targetActor.NodeRid.Size == 0
            || frame.RouteContext.TargetNodeGeneration == 0
            || frame.RouteContext.AuthorityOwnerGeneration == 0
            || frame.RouteContext.OwnerLeaseGeneration == 0
            || request && replyRoute == 0
            || !request && replyRoute != 0
        )
            throw new InvalidOperationException(
                "An accepted Actor frame requires exact operation, reply and authority fences."
            );

        if (
            boundSession is { } bound
            && (
                bound.ActorId != targetActor.ActorId
                || bound.SessionRid.IsEmpty
                || string.IsNullOrWhiteSpace(bound.BindingToken)
                || bound.BindingGeneration == 0
                || bound.SessionSequence == 0
                || frame.RouteContext.IsDirectRoute
                || !frame.RouteContext.IsBoundSessionRoute
            )
        )
            throw new InvalidOperationException(
                "The accepted Actor bound-session fence is invalid."
            );

        // The application parts remain byte-exact. Local reply and Session replay
        // state that is absent from the frozen record travels in its metadata.
        var metadata = new Dictionary<string, string>(StringComparer.Ordinal);
        if (
            frame.ReplyActorNodeRid.Length != 0
            || frame.ReplyActorGeneration != 0
            || frame.SourceSessionRid.Length != 0
            || frame.RequestId != replyRoute
            || frame.Flags != (request ? RequestFlag : 0)
            || frame.RouteContext.ReplyFlags != 0
            || frame.RouteContext.ReplyCapability is not null
            || boundSession is not null
        )
            metadata[ReplayFrameMetadataKey] = Convert.ToBase64String(
                EncodeReplayFrameMetadata(frame)
            );
        if (frame.RouteContext.MessageFollowHopCount != 0)
            metadata[FollowHopMetadataKey] = frame.RouteContext.MessageFollowHopCount.ToString(
                System.Globalization.CultureInfo.InvariantCulture
            );
        var target = new Pb.ActorRouteFence
        {
            ActorId = targetActor.ActorId,
            ActorObjectGeneration = targetActor.Generation,
            TargetNodeRid = ByteString.CopyFrom(targetActor.NodeRid.ToBytes()),
            TargetNodeGeneration = frame.RouteContext.TargetNodeGeneration,
            ExpectedAuthorityOwnerGeneration = frame.RouteContext.AuthorityOwnerGeneration,
            ExpectedOwnerLeaseGeneration = frame.RouteContext.OwnerLeaseGeneration,
        };
        var sourceRid = ByteString.CopyFrom(source.NodeRid.ToBytes());
        var descriptor = ZLinkServiceWireCodec.FrameworkMultipartDescriptor();
        var head = new Pb.FrozenRecord
        {
            Source = boundSession is { } session
                ? new()
                {
                    Case4 = new()
                    {
                        SourceNodeRid = sourceRid,
                        SourceNodeGeneration = source.NodeGeneration,
                        SourceOwnerId = source.OwnerId,
                        SourceOwnerLeaseGeneration = source.LeaseGeneration,
                        SourceActorId = session.ActorId,
                        SourceActorObjectGeneration = session.ActorGeneration,
                        SourceSessionRid = ByteString.CopyFrom(session.SessionRid.ToBytes()),
                        SourceBindingGeneration = session.BindingGeneration,
                        SourceSessionSequence = session.SessionSequence,
                    },
                }
                : new()
                {
                    Case1 = new()
                    {
                        SourceNodeRid = sourceRid,
                        SourceNodeGeneration = source.NodeGeneration,
                        SourceOwnerId = source.OwnerId,
                        SourceOwnerLeaseGeneration = source.LeaseGeneration,
                    },
                },
            Metadata = ZLinkMeshMetadataCodec.CreateWireMetadata(
                new ZLinkMessageMetadata(metadata)
            ),
            OperationId = new() { High = operation.High, Low = operation.Low },
            Body = request
                ? new()
                {
                    Case10 = new() { TargetActor = target, PayloadDescriptor = descriptor },
                }
                : new()
                {
                    Case9 = new() { TargetActor = target, PayloadDescriptor = descriptor },
                },
        };
        if (request)
        {
            head.OperationKind = Pb.MeshOperationKind.ActorRequest;
            head.ReplyRoute = new() { Case4 = new() { ReplyRouteId = replyRoute } };
        }
        return new(
            head,
            ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload(
                (ReadOnlyMemory<byte>[])[frame.Header, frame.Body]
            )
        );
    }

    internal static ZLinkCanonicalActorAcceptedFrame Decode(
        ZLinkServiceWireCodec.FrozenRecord record,
        long arrivalIndex
    )
    {
        var head = record.Head;
        var target =
            head.Body.Case9?.TargetActor
            ?? head.Body.Case10?.TargetActor
            ?? throw new InvalidDataException("The accepted Actor record kind is invalid.");
        var descriptor = head.Body.Case9?.PayloadDescriptor ?? head.Body.Case10!.PayloadDescriptor;
        ZLinkActorBoundSessionHandoffFence? session = null;
        ZLinkServiceWireCodec.RequestSourceFence source;
        if (head.Source.Case1 is { } node)
            source = new(
                node.SourceOwnerId,
                node.SourceOwnerLeaseGeneration,
                RoutingId.From(node.SourceNodeRid.Span),
                node.SourceNodeGeneration
            );
        else if (head.Source.Case4 is { } bound)
        {
            source = new(
                bound.SourceOwnerId,
                bound.SourceOwnerLeaseGeneration,
                RoutingId.From(bound.SourceNodeRid.Span),
                bound.SourceNodeGeneration
            );
            session = new(
                bound.SourceActorId,
                bound.SourceActorObjectGeneration,
                RoutingId.From(bound.SourceSessionRid.Span),
                string.Empty,
                bound.SourceBindingGeneration,
                bound.SourceSessionSequence
            );
        }
        else
            throw new InvalidDataException("The accepted Actor source kind is invalid.");

        if (
            !ZLinkServiceWireCodec.IsFrameworkMultipartDescriptor(descriptor)
            || !ZLinkApplicationPayloadEnvelopeCodec.TrySliceMultipartPayload(
                record.Payload.GetValueOrDefault(),
                out var parts
            )
            || parts.Count != 2
        )
            throw new InvalidDataException(
                "The accepted Actor multipart payload must contain a header and body."
            );
        byte[][] streamParts = [parts[0].ToArray(), parts[1].ToArray()];
        var actor = new ZLinkBackendActorRef(
            RoutingId.From(target.TargetNodeRid.Span),
            target.ActorId,
            target.ActorObjectGeneration
        );
        var metadata = head.Metadata is { } entries
            ? new ZLinkMessageMetadata(
                entries.Items.ToDictionary(
                    static entry => entry.Key,
                    static entry => entry.Value,
                    StringComparer.Ordinal
                )
            )
            : ZLinkMessageMetadata.Empty;
        var frame = DecodeFramePayload(
            ReadReplayFrameMetadata(metadata),
            streamParts,
            head,
            target,
            metadata,
            record.MeasureLength(),
            source,
            session,
            arrivalIndex
        );
        return new(new(frame, source, actor), actor, actor.NodeRid);
    }

    private static byte[] EncodeReplayFrameMetadata(ZLinkActorHandoffFrame frame)
    {
        using var stream = new MemoryStream();
        stream.WriteByte(
            frame.BoundSessionSource is null ? FramePayloadVersion : BoundSessionFramePayloadVersion
        );
        Bytes8(stream, frame.ReplyActorNodeRid);
        U64(stream, frame.ReplyActorGeneration);
        Bytes8(stream, frame.SourceSessionRid);
        U64(stream, frame.RequestId);
        U32(stream, frame.Flags);
        U32(stream, frame.RouteContext.ReplyFlags);
        OptionalText8(stream, frame.RouteContext.ReplyCapability);
        if (frame.BoundSessionSource is { } boundSession)
            Text8(stream, boundSession.BindingToken);
        return stream.ToArray();
    }

    private static ZLinkActorHandoffFrame DecodeFramePayload(
        ReadOnlySpan<byte> encoded,
        byte[][] streamParts,
        Pb.FrozenRecord record,
        Pb.ActorRouteFence target,
        ZLinkMessageMetadata metadata,
        int canonicalEncodedLength,
        ZLinkServiceWireCodec.RequestSourceFence requestSource,
        ZLinkActorBoundSessionHandoffFence? boundSession,
        long arrivalIndex
    )
    {
        byte[] replyActorRid = [];
        ulong replyActorGeneration = 0;
        byte[] sessionRid = boundSession?.SessionRid.ToBytes().ToArray() ?? [];
        var replyRoute = record.ReplyRoute?.Case4?.ReplyRouteId ?? 0;
        var requestId = replyRoute;
        var flags = replyRoute == 0 ? 0 : RequestFlag;
        byte hop = 0;
        uint replyFlags = 0;
        string? capability = null;
        if (
            metadata.Find(FollowHopMetadataKey) is { } hopText
            && !byte.TryParse(
                hopText,
                System.Globalization.NumberStyles.None,
                System.Globalization.CultureInfo.InvariantCulture,
                out hop
            )
        )
            throw new InvalidDataException("The accepted Actor follow hop count is invalid.");
        var reader = new Reader(encoded);
        if (!encoded.IsEmpty)
        {
            var payloadVersion = reader.Byte();
            if (
                payloadVersion is not (FramePayloadVersion or BoundSessionFramePayloadVersion)
                || (payloadVersion == BoundSessionFramePayloadVersion) != (boundSession is not null)
            )
                throw new InvalidDataException(
                    "The accepted Actor frame payload version is invalid."
                );
            replyActorRid = reader.Bytes(reader.Byte()).ToArray();
            replyActorGeneration = reader.U64();
            sessionRid = reader.Bytes(reader.Byte()).ToArray();
            requestId = reader.U64();
            flags = reader.U32();
            replyFlags = reader.U32();
            capability = reader.Byte() == 1 ? reader.Text8() : null;
        }
        var boundSessionFence = boundSession is { } session
            ? session with
            {
                BindingToken = encoded.IsEmpty ? string.Empty : reader.Text8(),
            }
            : null;
        reader.End();
        if (
            hop > ZLinkServiceWireCodec.MessageFollowMaximumHopCount
            || ((flags & RequestFlag) != 0) != (replyRoute != 0)
        )
            throw new InvalidDataException("The accepted Actor route context is invalid.");
        return new ZLinkActorHandoffFrame(
            Zlink.Framework.Runtime.Dispatch.ZLinkApplicationJobOrigin.Remote,
            replyActorRid,
            replyActorGeneration,
            requestSource.NodeRid.ToBytes().ToArray(),
            sessionRid,
            requestId,
            flags,
            streamParts[0],
            streamParts[1],
            arrivalIndex,
            new ZLinkBackendActorRouteContext(
                new(record.OperationId.High, record.OperationId.Low),
                hop,
                target.TargetNodeGeneration,
                target.ExpectedAuthorityOwnerGeneration,
                target.ExpectedOwnerLeaseGeneration,
                replyRoute,
                replyFlags,
                capability,
                IsBoundSessionRoute: boundSession is not null
            ),
            requestSource.NodeGeneration,
            requestSource,
            replyRoute,
            canonicalEncodedLength,
            boundSessionFence
        );
    }

    private static byte[] ReadReplayFrameMetadata(ZLinkMessageMetadata metadata)
    {
        if (metadata.Find(ReplayFrameMetadataKey) is not { } encoded)
            return [];
        try
        {
            var bytes = Convert.FromBase64String(encoded);
            if (bytes.Length != 0)
                return bytes;
        }
        catch (FormatException error)
        {
            throw new InvalidDataException("The accepted Actor replay metadata is invalid.", error);
        }
        throw new InvalidDataException("The accepted Actor replay metadata is empty.");
    }

    private static void ValidateSource(ZLinkServiceWireCodec.RequestSourceFence source)
    {
        if (
            source.NodeRid.Size == 0
            || source.NodeGeneration == 0
            || string.IsNullOrWhiteSpace(source.OwnerId)
            || source.LeaseGeneration == 0
        )
            throw new ArgumentOutOfRangeException(nameof(source));
    }

    private static void OptionalText8(Stream stream, string? value)
    {
        stream.WriteByte(value is null ? (byte)0 : (byte)1);
        if (value is not null)
            Text8(stream, value);
    }

    private static void Text8(Stream stream, string value)
    {
        var bytes = StrictUtf8.GetBytes(value);
        if (bytes.Length is < 1 or > byte.MaxValue || bytes.AsSpan().Contains((byte)0))
            throw new InvalidDataException("Canonical text8 is invalid.");
        stream.WriteByte(checked((byte)bytes.Length));
        stream.Write(bytes);
    }

    private static void Bytes8(Stream stream, ReadOnlySpan<byte> value)
    {
        if (value.Length > byte.MaxValue)
            throw new InvalidDataException("bytes8 exceeds its bound.");
        stream.WriteByte(checked((byte)value.Length));
        stream.Write(value);
    }

    private static void U32(Stream stream, uint value)
    {
        Span<byte> bytes = stackalloc byte[4];
        BinaryPrimitives.WriteUInt32BigEndian(bytes, value);
        stream.Write(bytes);
    }

    private static void U64(Stream stream, ulong value)
    {
        Span<byte> bytes = stackalloc byte[8];
        BinaryPrimitives.WriteUInt64BigEndian(bytes, value);
        stream.Write(bytes);
    }

    private ref struct Reader(ReadOnlySpan<byte> bytes)
    {
        private ReadOnlySpan<byte> _bytes = bytes;
        private int _offset;

        internal byte Byte() => Bytes(1)[0];

        internal uint U32() => BinaryPrimitives.ReadUInt32BigEndian(Bytes(4));

        internal ulong U64() => BinaryPrimitives.ReadUInt64BigEndian(Bytes(8));

        internal string Text8()
        {
            try
            {
                return StrictUtf8.GetString(Bytes(Byte()));
            }
            catch (DecoderFallbackException error)
            {
                throw new InvalidDataException("Canonical text8 is invalid.", error);
            }
        }

        internal ReadOnlySpan<byte> Bytes(int count)
        {
            if (count < 0 || _offset > _bytes.Length - count)
                throw new EndOfStreamException();
            var result = _bytes.Slice(_offset, count);
            _offset += count;
            return result;
        }

        internal void End()
        {
            if (_offset != _bytes.Length)
                throw new InvalidDataException("Canonical record has trailing bytes.");
        }
    }
}
