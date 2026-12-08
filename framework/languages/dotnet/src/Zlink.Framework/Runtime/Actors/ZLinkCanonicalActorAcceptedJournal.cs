using System.Buffers.Binary;
using System.Text;
using Systems.Zlink.Framework.Runtime.Protocol;
using Zlink.Framework.Contracts.Streams;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using Zlink.Framework.Runtime.Streams;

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
    private const string LegacyFrameContentType = "application/x-zlink-actor-frame-v1";
    private const string ReplayFrameMetadataKey = "__zlink.actorReplayFrame";
    private const string FollowHopMetadataKey = "__zlink.messageFollowHopCount";
    private static readonly UTF8Encoding StrictUtf8 = new(false, true);

    internal static byte[] Encode(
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

        using var stream = new MemoryStream();
        stream.WriteByte(
            request
                ? (byte)ServiceWireCodec.MeshRecordKind.ActorRequest
                : (byte)ServiceWireCodec.MeshRecordKind.ActorSend
        );
        stream.WriteByte(
            boundSession is null
                ? (byte)ServiceWireCodec.FrozenSourceKind.Node
                : (byte)ServiceWireCodec.FrozenSourceKind.BoundSession
        );
        using (var identity = new MemoryStream())
        {
            Bytes8(identity, source.NodeRid.ToBytes());
            U64(identity, source.NodeGeneration);
            Text8(identity, source.OwnerId);
            U64(identity, source.LeaseGeneration);
            if (boundSession is { } bound)
            {
                if (
                    bound.ActorId != targetActor.ActorId
                    || bound.SessionRid.IsEmpty
                    || string.IsNullOrWhiteSpace(bound.BindingToken)
                    || bound.BindingGeneration == 0
                    || bound.SessionSequence == 0
                    || frame.RouteContext.IsDirectRoute
                    || !frame.RouteContext.IsBoundSessionRoute
                )
                    throw new InvalidOperationException(
                        "The accepted Actor bound-session fence is invalid."
                    );
                Text8(identity, bound.ActorId);
                U64(identity, bound.ActorGeneration);
                Bytes8(identity, bound.SessionRid.ToBytes());
                U64(identity, bound.BindingGeneration);
                U64(identity, bound.SessionSequence);
            }
            U16(stream, checked((ushort)identity.Length));
            identity.Position = 0;
            identity.CopyTo(stream);
        }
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
        stream.WriteByte(metadata.Count == 0 ? (byte)0 : (byte)1);
        if (metadata.Count != 0)
            stream.Write(ZLinkMeshMetadataCodec.Encode(new ZLinkMessageMetadata(metadata)).Span);
        U64(stream, operation.High);
        U64(stream, operation.Low);
        U32(
            stream,
            request
                ? (uint)ServiceWireCodec.MeshOperationKind.ActorRequest
                : (uint)ServiceWireCodec.MeshOperationKind.None
        );
        U16(stream, request ? (ushort)sizeof(ulong) : (ushort)0);
        if (request)
            U64(stream, replyRoute);

        Text8(stream, targetActor.ActorId);
        U64(stream, targetActor.Generation);
        Bytes8(stream, targetActor.NodeRid.ToBytes());
        U64(stream, frame.RouteContext.TargetNodeGeneration);
        U64(stream, frame.RouteContext.AuthorityOwnerGeneration);
        U64(stream, frame.RouteContext.OwnerLeaseGeneration);

        stream.Write(
            ZLinkApplicationPayloadEnvelopeCodec.EncodeFrameworkMultipart(
                (ReadOnlyMemory<byte>[])[frame.Header, frame.Body]
            )
        );
        var encoded = stream.ToArray();
        if (!ZLinkRelocationEnvelopeCodec.TryValidateCanonicalFrozenRecord(encoded))
            throw new InvalidOperationException(
                "The accepted Actor frame does not satisfy the canonical frozen-record contract."
            );
        return encoded;
    }

    internal static ZLinkCanonicalActorAcceptedFrame Decode(
        ReadOnlySpan<byte> encoded,
        long arrivalIndex
    )
    {
        var record = ZLinkRelocationEnvelopeCodec.DecodeActorFrozenRecord(encoded);
        if (
            record.Source.Kind
            is not (
                ServiceWireCodec.FrozenSourceKind.Node
                or ServiceWireCodec.FrozenSourceKind.BoundSession
            )
        )
            throw new InvalidDataException("The accepted Actor source kind is invalid.");
        var source = new ZLinkServiceWireCodec.RequestSourceFence(
            record.Source.OwnerId,
            record.Source.LeaseGeneration,
            RoutingId.From(record.Source.NodeRid.Span),
            record.Source.NodeGeneration
        );
        ValidateDecodedSource(source);
        var metadata = record.Metadata;
        ValidateReplayMetadata(metadata);
        var actor = new ZLinkBackendActorRef(
            RoutingId.From(record.TargetNodeRid.Span),
            record.TargetActorId,
            record.TargetActorGeneration
        );
        var sourceActor = record.Source.Actor;
        var (packetName, contentType, payload) = record.Payload;
        byte[][]? streamParts = null;
        if (contentType == LegacyFrameContentType)
        {
            source = source with { NodeRid = LegacyRid(source.NodeRid) };
            actor = actor with { NodeRid = LegacyRid(actor.NodeRid) };
            if (sourceActor is { Session: { } bound } sessionActor)
                sourceActor = sessionActor with
                {
                    Session = bound with { SessionRid = LegacyRid(bound.SessionRid) },
                };
        }
        else
        {
            if (
                packetName != ServiceWireConstants.FrameworkMultipartPacketName
                || contentType != ServiceWireConstants.FrameworkMultipartContentType
                || !ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipart(
                    payload.Span,
                    out var parts
                )
            )
                throw new InvalidDataException("The accepted Actor multipart payload is invalid.");
            try
            {
                if (parts.Length != 2)
                    throw new InvalidDataException(
                        "The accepted Actor multipart requires a header and body."
                    );
                streamParts = [parts[0].ToArray(), parts[1].ToArray()];
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(parts);
            }
        }
        var frame = DecodeFramePayload(
            streamParts is null ? payload.Span : ReadReplayFrameMetadata(metadata),
            streamParts,
            record,
            encoded.Length,
            source,
            sourceActor,
            arrivalIndex
        );
        return new ZLinkCanonicalActorAcceptedFrame(
            new ZLinkActorAcceptedRecord(frame, source, actor),
            actor,
            actor.NodeRid
        );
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
        byte[][]? streamParts,
        in ZLinkRelocationEnvelopeCodec.ActorFrozenRecord record,
        int canonicalEncodedLength,
        ZLinkServiceWireCodec.RequestSourceFence requestSource,
        ZLinkRelocationEnvelopeCodec.FrozenSourceActor? sourceActor,
        long arrivalIndex
    )
    {
        byte[] replyActorRid = [];
        ulong replyActorGeneration = 0;
        var boundSession = sourceActor?.Session;
        byte[] sessionRid = boundSession?.SessionRid.ToBytes().ToArray() ?? [];
        var replyRoute = record.ReplyRoute.GetValueOrDefault();
        var requestId = replyRoute;
        var flags = replyRoute == 0 ? 0 : RequestFlag;
        byte hop = 0;
        uint replyFlags = 0;
        string? capability = null;
        if (
            record.Metadata.Find(FollowHopMetadataKey) is { } hopText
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
            if (streamParts is null)
                hop = reader.Byte();
            replyFlags = reader.U32();
            capability = reader.Byte() == 1 ? reader.Text8() : null;
        }
        var header = streamParts?[0] ?? reader.Bytes(checked((int)reader.U32())).ToArray();
        var body = streamParts?[1] ?? reader.Bytes(checked((int)reader.U32())).ToArray();
        var boundSessionFence = sourceActor is { Session: { } bound } sessionActor
            ? new ZLinkActorBoundSessionHandoffFence(
                sessionActor.ActorId,
                sessionActor.ActorGeneration,
                bound.SessionRid,
                encoded.IsEmpty ? string.Empty : reader.Text8(),
                bound.BindingGeneration,
                bound.SessionSequence
            )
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
            header,
            body,
            arrivalIndex,
            new ZLinkBackendActorRouteContext(
                record.Operation,
                hop,
                record.TargetNodeGeneration,
                record.TargetAuthorityOwnerGeneration,
                record.TargetOwnerLeaseGeneration,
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

    private static void ValidateDecodedSource(ZLinkServiceWireCodec.RequestSourceFence source)
    {
        try
        {
            ValidateSource(source);
        }
        catch (ArgumentOutOfRangeException error)
        {
            throw new InvalidDataException(
                "The accepted Actor request-source fence is invalid.",
                error
            );
        }
    }

    // Replay applies the mesh metadata budgets to the decoded entries.
    private static void ValidateReplayMetadata(ZLinkMessageMetadata metadata)
    {
        try
        {
            if (
                ZLinkMeshMetadataCodec.MeasureEncodedLength(metadata)
                <= ServiceWireConstants.MetadataBytes
            )
                return;
        }
        catch (ArgumentException)
        {
            throw new InvalidDataException("The accepted Actor metadata is invalid.");
        }
        throw new InvalidDataException("The accepted Actor metadata is invalid.");
    }

    private static RoutingId LegacyRid(RoutingId value)
    {
        try
        {
            return RoutingId.FromHex(StrictUtf8.GetString(value.ToBytes()));
        }
        catch (Exception error) when (error is ArgumentException or FormatException)
        {
            throw new InvalidDataException("The accepted Actor RID is invalid.", error);
        }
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

    private static void U16(Stream stream, ushort value)
    {
        Span<byte> bytes = stackalloc byte[2];
        BinaryPrimitives.WriteUInt16BigEndian(bytes, value);
        stream.Write(bytes);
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
