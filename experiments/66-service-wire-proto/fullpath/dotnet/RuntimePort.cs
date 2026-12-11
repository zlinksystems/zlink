using System.Buffers.Binary;
using System.Text;
using Google.Protobuf;
using Systems.Zlink;
using Systems.Zlink.Framework.Runtime.Protocol;
using Wire = Systems.Zlink.Framework.Runtime.Protocol.ServiceWireCodec;

// Faithful port of the .NET runtime receive-time decode work, used by the "today" side of the harness.
// The runtime classes (ZLinkServiceWireCodec, ZLinkMeshRecordAdapters, ZLinkApplicationPayloadEnvelopeCodec,
// ZLinkMeshMetadataCodec) cannot be linked: they are internal and pull in ~25 runtime types (ActorRef,
// MeshOperationId, Message, RelocationWireId, ...; first build error list in dotnet-link-try.log).
// Every function below names its runtime origin (paths under framework/languages/dotnet/src/Zlink.Framework/Runtime/,
// identical in /home/ulalax/wt/p66c main 5a5ee62607).
// The generated codecs it calls (ServiceWireCodec.g.cs, ServiceWirePilotCodec.g.cs) are the same files the runtime compiles.
static class RuntimePort
{
    internal const string MeshName = "mesh";
    static readonly UTF8Encoding StrictUtf8 = new(false, true);
    static readonly byte[] MultipartPacketNameUtf8 = StrictUtf8.GetBytes(ServiceWireConstants.FrameworkMultipartPacketName);
    static readonly byte[] MultipartContentTypeUtf8 = StrictUtf8.GetBytes(ServiceWireConstants.FrameworkMultipartContentType);
    // Keeps the discarded decode results observable so the JIT cannot drop the calls (both sides write it).
    internal static bool Sink;

    internal readonly record struct ActorRefRec(string ActorId, ulong Generation, string Mesh, RoutingId NodeRid);
    internal readonly record struct StatefulRec(int Command, ulong Correlation, ulong OperationHigh, ulong OperationLow,
        ActorRefRec TargetActor, RoutingId TargetNodeRid, ulong TargetNodeGeneration, ulong AuthorityOwnerGeneration,
        ulong OwnerLeaseGeneration, byte Hop, bool HasMetadata, (string, ulong)? SourceActor);
    internal readonly record struct ReplyRec(ulong Correlation, int TerminalResult, uint FailureCode, byte[] Tail);
    internal sealed record JoinRec(ulong Correlation, ActorRefRec Actor, ulong ActorNodeGeneration,
        ulong ActorAuthority, ulong ActorLease, bool Entry, string TargetSpotId, ulong TargetSpotGeneration,
        RoutingId TargetNodeRid, ulong TargetNodeGeneration, ulong TargetAuthority, ulong TargetLease);
    internal sealed record PayloadEnvelopeRec(string PacketName, string ContentType, byte[] Payload);
    internal sealed record CanonicalJoin(JoinRec Request, PayloadEnvelopeRec? Payload);
    internal sealed record RelocCoordinator(string OwnerId, ulong LeaseGeneration, RoutingId NodeRid, ulong NodeGeneration, string StoreVersion);
    internal sealed record RelocTarget(RoutingId NodeRid, ulong NodeGeneration, string OwnerId, ulong OwnerLeaseGeneration);
    internal sealed record RelocObject(int Kind, string StableType, string ObjectId, ulong ObjectGeneration, ulong ExpectedAuthorityOwnerGeneration);
    internal sealed record RelocPrepare(ulong High, ulong Low, ulong TargetAttemptGeneration, RelocCoordinator Coordinator,
        RelocTarget Target, byte InitiatorRole, RelocObject Object, RoutingId SourceNodeRid, ulong SourceNodeGeneration,
        ulong PayloadTotalLength, uint PayloadChunkCount, uint PayloadChecksumCrc32c, ulong ApplicationVersion, ulong DeadlineUnixMs);

    // Service/ZLinkServiceWireCodec.cs:2928 TryDecodePrefix
    internal static bool TryDecodePrefix(ReadOnlySpan<byte> bytes, out ServiceWireConstants.Command command, out ServiceWireConstants.Flag flags)
    {
        command = default;
        flags = default;
        if (bytes.Length < 5 || bytes[0] != ServiceWireConstants.Magic0 || bytes[1] != ServiceWireConstants.Magic1
            || bytes[2] != ServiceWireConstants.WireMajor)
            return false;
        command = (ServiceWireConstants.Command)bytes[3];
        flags = (ServiceWireConstants.Flag)bytes[4];
        return true;
    }

    // Service/ZLinkServiceWireCodec.cs:2587 TryClassifyGeneratedDecodeFailure
    static bool Classified(Exception exception) =>
        exception is EndOfStreamException or InvalidDataException or ArgumentException or OverflowException or IndexOutOfRangeException;

    // Service/ZLinkServiceWireCodec.cs:1355 TryDecodeStateful(head, command, flags, meshName), actorSend/actorRequest cases.
    internal static bool TryDecodeStateful(ReadOnlySpan<byte> bytes, ServiceWireConstants.Command command,
        ServiceWireConstants.Flag flags, out StatefulRec record)
    {
        record = default;
        if (command is not (ServiceWireConstants.Command.ActorSend or ServiceWireConstants.Command.ActorRequest))
            return false;
        if ((flags & ~ServiceWireConstants.Flag.Metadata) != 0)
            return false;
        try
        {
            var metadata = (flags & ServiceWireConstants.Flag.Metadata) != 0;
            if (command == ServiceWireConstants.Command.ActorSend)
            {
                var value = Wire.DecodeActorSend24Header(bytes, Wire.DecodeContext.Empty);
                record = ActorRecord(command, 0, value.Operation, value.MessageFollowHopCount, value.SourceActor, value.TargetActor, metadata);
            }
            else
            {
                var value = Wire.DecodeActorRequest25Header(bytes, Wire.DecodeContext.Empty);
                record = ActorRecord(command, value.Correlation.Value, value.Operation, value.MessageFollowHopCount, value.SourceActor, value.TargetActor, metadata);
            }
            return true;
        }
        catch (Exception exception) when (Classified(exception))
        {
            return false;
        }
    }

    // Service/ZLinkServiceWireCodec.cs:1496 local function ActorRecord
    static StatefulRec ActorRecord(ServiceWireConstants.Command command, ulong correlation, Wire.OperationId operation,
        Wire.U8 hop, Wire.OptionalActorRef source, Wire.ActorRouteFence target, bool metadata) =>
        new((int)command, correlation, operation.High.Value, operation.Low.Value,
            new(target.Actor.ActorId.Value, target.Actor.ObjectGeneration.Value, MeshName, target.TargetNodeRid.RoutingId),
            target.TargetNodeRid.RoutingId, target.TargetNodeGeneration.Value, target.ExpectedAuthorityOwnerGeneration.Value,
            target.ExpectedOwnerLeaseGeneration.Value, hop.Value, metadata,
            source.ActorId.Value is null ? null : (source.ActorId.Value, source.Generation!.Value.Value));

    // Messaging/ZLinkMeshMetadataCodec.cs:207 TryValidate (called at receive from ProcessStateful, Service/ZLinkManagedMeshNode.cs:9279)
    internal static bool TryValidateMetadata(ReadOnlySpan<byte> frame)
    {
        if (frame.Length == 0)
            return true;
        if (frame.Length > ServiceWireConstants.MetadataBytes || frame.Length < 2 || frame[0] != 1)
            return false;
        int count = frame[1];
        Span<int> keys = stackalloc int[count * 2];
        var offset = 2;
        var remaining = ServiceWireConstants.MetadataBytes;
        for (var entry = 0; entry < count; entry++)
        {
            if (offset + 1 > frame.Length)
                return false;
            int keyLength = frame[offset];
            offset += 1;
            if (keyLength == 0 || offset + keyLength > frame.Length)
                return false;
            var keySpan = frame.Slice(offset, keyLength);
            if (!IsValidText(keySpan))
                return false;
            for (var previous = 0; previous < entry; previous++)
                if (frame.Slice(keys[previous * 2], keys[previous * 2 + 1]).SequenceEqual(keySpan))
                    return false;
            keys[entry * 2] = offset;
            keys[entry * 2 + 1] = keyLength;
            offset += keyLength;
            if (offset + 2 > frame.Length)
                return false;
            int valueLength = (frame[offset] << 8) | frame[offset + 1];
            offset += 2;
            if (offset + valueLength > frame.Length)
                return false;
            if (!TryAddChannelHeaderEntry(ref remaining, keyLength, valueLength))
                return false;
            if (!IsValidText(frame.Slice(offset, valueLength)))
                return false;
            offset += valueLength;
        }
        return offset == frame.Length;
    }

    static bool IsValidText(ReadOnlySpan<byte> bytes) => bytes.IndexOf((byte)0) < 0 && System.Text.Unicode.Utf8.IsValid(bytes);

    // Messaging/ZLinkMeshMetadataCodec.cs:64 TryAddChannelHeaderEntry (MetadataEntry key=1, value=2; ChannelHeader.metadata=13)
    static bool TryAddChannelHeaderEntry(ref int remaining, int keyBytes, int valueBytes)
    {
        var entryBodySize = (long)CodedOutputStream.ComputeTagSize(1) + CodedOutputStream.ComputeLengthSize(keyBytes) + keyBytes;
        if (valueBytes != 0)
            entryBodySize += (long)CodedOutputStream.ComputeTagSize(2) + CodedOutputStream.ComputeLengthSize(valueBytes) + valueBytes;
        var fieldSize = CodedOutputStream.ComputeTagSize(13) + CodedOutputStream.ComputeUInt64Size((ulong)entryBodySize) + entryBodySize;
        if (fieldSize > remaining)
            return false;
        remaining -= (int)fieldSize;
        return true;
    }

    // Service/ZLinkServiceWireCodec.cs:527 TryDecodeReply (head only; tail is copied)
    internal static bool TryDecodeReply(ReadOnlySpan<byte> bytes, out ReplyRec record)
    {
        record = default;
        if (!TryDecodePrefix(bytes, out var command, out var flags))
            return false;
        if (command != ServiceWireConstants.Command.Reply || flags != ServiceWireConstants.Flag.None || bytes.Length < 21)
            return false;
        var span = bytes[5..];
        var correlation = BinaryPrimitives.ReadUInt64BigEndian(span);
        var terminalResult = BinaryPrimitives.ReadInt32BigEndian(span[8..]);
        var failureCode = BinaryPrimitives.ReadUInt32BigEndian(span[12..]);
        if (correlation == 0 || !ServiceWireConstants.ValidTerminalFailure(unchecked((uint)terminalResult), failureCode))
            return false;
        record = new ReplyRec(correlation, terminalResult, failureCode, span[16..].ToArray());
        return true;
    }

    // Service/ZLinkManagedMeshNode.cs:13172 CompleteOperation: for result Ok with 2 parts the payload frame goes through
    // ZLinkApplicationPayloadEnvelopeCodec.TryDecodeFrameworkMultipart(Message) (Spots/ZLinkApplicationPayloadEnvelopeCodec.cs:215):
    // a header-level scan first (:240 TryGetFrameworkMultipartPayloadOffset), the multipart split (:472) only when it matches.
    // Otherwise (not Ok) the record must have exactly one part. The per-operation tail decoders are pending-operation
    // specific and not ported (the harness has no pending operations).
    // descriptor == null: today (the payload frame is an envelope, header scan below). Pass 5 (O-17): the frame is the raw
    // application payload and the packet name / content type come from the head descriptor; the same profile test decides
    // whether the multipart split runs (TryGetFrameworkMultipartPayloadOffset compares the same two names).
    internal static bool CompleteReplyPayload(int terminalResult, byte[][] frames, Zlink.Framework.Runtime.Protocol.ServiceWireV1.PayloadDescriptor? descriptor)
    {
        var decoded = terminalResult == 0 && frames.Length == 2
            ? descriptor is null ? TryDecodeFrameworkMultipart(frames[1])
                : descriptor.PacketName == ServiceWireConstants.FrameworkMultipartPacketName
                    && descriptor.ContentType == ServiceWireConstants.FrameworkMultipartContentType
                    && TryDecodeMultipart(frames[1])
            : frames.Length == 1;
        Sink ^= decoded;
        return decoded;
    }

    internal static bool TryDecodeFrameworkMultipart(ReadOnlySpan<byte> span)
    {
        if (!TryGetFrameworkMultipartPayloadOffset(span, out var offset))
            return false;
        return TryDecodeMultipart(span.Slice(offset));
    }

    // Spots/ZLinkApplicationPayloadEnvelopeCodec.cs:240
    static bool TryGetFrameworkMultipartPayloadOffset(ReadOnlySpan<byte> span, out int offset)
    {
        offset = 0;
        if (span.Length < 11 || span[0] != 1)
            return false;
        var bodyLength = BinaryPrimitives.ReadUInt32BigEndian(span.Slice(1, sizeof(uint)));
        if (bodyLength != span.Length - 1 - sizeof(uint))
            return false;
        offset = 1 + sizeof(uint);
        var packetLength = span[offset++];
        if (packetLength != MultipartPacketNameUtf8.Length || span.Length - offset < packetLength + 1
            || !span.Slice(offset, packetLength).SequenceEqual(MultipartPacketNameUtf8))
            return false;
        offset += packetLength;
        var typeLength = span[offset++];
        if (typeLength != MultipartContentTypeUtf8.Length || span.Length - offset < typeLength + sizeof(uint)
            || !span.Slice(offset, typeLength).SequenceEqual(MultipartContentTypeUtf8))
            return false;
        offset += typeLength;
        var payloadLength = BinaryPrimitives.ReadUInt32BigEndian(span.Slice(offset, sizeof(uint)));
        offset += sizeof(uint);
        return payloadLength == span.Length - offset;
    }

    // Spots/ZLinkApplicationPayloadEnvelopeCodec.cs:472 (parts become copies, like Message.From(span))
    static bool TryDecodeMultipart(ReadOnlySpan<byte> span)
    {
        if (span.Length < sizeof(uint))
            return false;
        var count = BinaryPrimitives.ReadUInt32BigEndian(span);
        if (count == 0 || count > int.MaxValue || count > (span.Length - sizeof(uint)) / sizeof(uint))
            return false;
        var partCount = checked((int)count);
        var offset = sizeof(uint);
        for (var index = 0; index < partCount; index++)
        {
            if (span.Length - offset < sizeof(uint))
                return false;
            var length = BinaryPrimitives.ReadUInt32BigEndian(span.Slice(offset, sizeof(uint)));
            offset += sizeof(uint);
            if (length > (uint)(span.Length - offset))
                return false;
            offset += checked((int)length);
        }
        if (offset != span.Length)
            return false;
        var decoded = new byte[partCount][];
        offset = sizeof(uint);
        for (var index = 0; index < decoded.Length; index++)
        {
            var length = BinaryPrimitives.ReadUInt32BigEndian(span.Slice(offset, sizeof(uint)));
            offset += sizeof(uint);
            decoded[index] = span.Slice(offset, checked((int)length)).ToArray();
            offset += checked((int)length);
        }
        return true;
    }

    // Backend/DotNet/ZLinkMeshRecordAdapters.cs:51 TryDecodeCanonicalActorJoin: parts copied to byte[][], pilot
    // DecodeActorJoin28 (includes the payload envelope decode with copy), conversion to the request record.
    internal static CanonicalJoin? TryDecodeCanonicalActorJoin(byte[][] parts)
    {
        if (parts.Length is < 1 or > 2)
            return null;
        try
        {
            var decoded = ServiceWirePilotCodec.DecodeActorJoin28(parts.Select(static part => part.AsSpan().ToArray()).ToArray());
            var request = new JoinRec(decoded.Correlation,
                new(decoded.Actor.Id, decoded.Actor.Generation, MeshName, RoutingId.From(decoded.Actor.TargetNodeRid)),
                decoded.Actor.TargetNodeGeneration, decoded.Actor.ExpectedAuthorityOwnerGeneration, decoded.Actor.ExpectedOwnerLeaseGeneration,
                decoded.Entry, decoded.TargetSpot.Id, decoded.TargetSpot.Generation, RoutingId.From(decoded.TargetSpot.TargetNodeRid),
                decoded.TargetSpot.TargetNodeGeneration, decoded.TargetSpot.ExpectedAuthorityOwnerGeneration, decoded.TargetSpot.ExpectedOwnerLeaseGeneration);
            var payload = decoded.Payload is { } value ? new PayloadEnvelopeRec(value.PacketName, value.ContentType, value.Payload) : null;
            return new CanonicalJoin(request, payload);
        }
        catch (Exception error) when (error is InvalidDataException or EndOfStreamException or ArgumentException or OverflowException)
        {
            return null;
        }
    }

    // Service/ZLinkServiceWireRelocationControlCodec.cs:342 TryDecodeRelocationPrepare -> TryDecodeGenerated
    // (Service/ZLinkServiceWireCodec.cs:2554: command/flags check, pilot decode over bytes.ToArray()) + FromGenerated conversions
    // (Service/ZLinkServiceWireRelocationCodec.cs:197-330).
    internal static bool TryDecodeRelocationPrepare(ReadOnlySpan<byte> bytes, out RelocPrepare record)
    {
        record = null!;
        if (!TryDecodePrefix(bytes, out var command, out var flags))
            return false;
        if (command != ServiceWireConstants.Command.RelocationPrepare || flags != ServiceWireConstants.Flag.None)
            return false;
        ServiceWirePilotCodec.RelocationPrepare40 generated;
        try
        {
            generated = ServiceWirePilotCodec.DecodeRelocationPrepare40(bytes.ToArray());
        }
        catch (Exception exception) when (Classified(exception))
        {
            return false;
        }
        var obj = generated.Object switch
        {
            ServiceWirePilotCodec.RelocationActorIdentity a => new RelocObject(1, string.Empty, a.ActorId, a.ObjectGeneration, a.ExpectedAuthorityOwnerGeneration),
            ServiceWirePilotCodec.RelocationUserSpotIdentity s => new RelocObject(2, string.Empty, s.SpotId, s.ObjectGeneration, s.ExpectedAuthorityOwnerGeneration),
            ServiceWirePilotCodec.RelocationInstanceSpotIdentity i => new RelocObject(3, i.InstanceType, i.SpotId, i.ObjectGeneration, 0),
            _ => throw new InvalidDataException("Unknown relocation object identity.")
        };
        record = new RelocPrepare(generated.Relocation.High, generated.Relocation.Low, generated.TargetAttemptGeneration,
            new(generated.Coordinator.CoordinatorOwnerId, generated.Coordinator.CoordinatorLeaseGeneration,
                RoutingId.From(generated.Coordinator.CoordinatorNodeRid), generated.Coordinator.CoordinatorNodeGeneration,
                generated.Coordinator.ExpectedAuthorityStoreVersion),
            new(RoutingId.From(generated.Target.TargetNodeRid), generated.Target.TargetNodeGeneration,
                generated.Target.TargetOwnerId, generated.Target.TargetOwnerLeaseGeneration),
            (byte)generated.InitiatorRole, obj, RoutingId.From(generated.SourceNodeRid), generated.SourceNodeGeneration,
            generated.PayloadTotalLength, generated.PayloadChunkCount, generated.PayloadChecksumCrc32c,
            checked((ulong)generated.ApplicationVersion), generated.DeadlineUnixMs);
        return true;
    }
}
