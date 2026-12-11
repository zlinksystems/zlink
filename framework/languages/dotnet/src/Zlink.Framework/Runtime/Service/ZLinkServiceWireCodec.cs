using System.Buffers.Binary;
using System.Text;
using Google.Protobuf;
using Systems.Zlink.Framework.Runtime.Protocol;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Service;

internal static partial class ZLinkServiceWireCodec
{
    private static readonly UTF8Encoding StrictUtf8 = new(false, true);

    internal enum DecodeError
    {
        None = 0,
        InvalidMagic,
        UnsupportedVersion,
        UnknownCommand,
        ForbiddenFlag,
        InvalidField,
        TruncatedField,
        TrailingByte,
    }

    internal readonly record struct LivenessRecord(
        ServiceWireConstants.Command Command,
        ulong ProbeId
    );

    internal readonly record struct ApplicationRecord(
        ServiceWireConstants.Command Command,
        ulong Correlation,
        string? ChannelName,
        bool HasMetadata
    );

    internal readonly record struct LogicalMulticastRecord(
        string ChannelName,
        string Topic,
        string SourceSpotId,
        bool HasMetadata
    );

    internal readonly record struct ReplyRecord(
        ulong Correlation,
        int TerminalResult,
        uint FailureCode,
        byte[] Tail
    );

    internal readonly record struct StatefulRecord(
        ServiceWireConstants.Command Command,
        ulong Correlation,
        MeshOperationId OperationId,
        string SourceSpotId,
        string TargetSpotId,
        ulong TargetSpotGeneration,
        ActorRef TargetActor,
        RoutingId TargetNodeRid,
        ulong TargetNodeGeneration,
        ulong AuthorityOwnerGeneration,
        ulong OwnerLeaseGeneration,
        byte MessageFollowHopCount,
        bool HasMetadata,
        ulong SourceNodeGeneration = 0,
        ServiceWireCodec.InstanceRouteV1Case0? ReadyInstanceRoute = null,
        (string ActorId, ulong Generation)? SourceActor = null
    )
    {
        internal bool InstanceIntent =>
            ReadyInstanceRoute?.InstanceIntent == ServiceWireCodec.Bool8.True;
    }

    internal readonly record struct UserSpotOperationRecord(
        ServiceWireConstants.Command Command,
        UserSpotCreateOperation Create,
        UserSpotCloseOperation Close
    );

    internal readonly record struct ActorCreateOperationRecord(ActorCreateOperation Operation);

    internal readonly record struct ActorDestroyOperationRecord(ActorDestroyOperation Operation);

    internal readonly record struct ActorJoinRequestRecord(ActorJoinRequest Request);

    internal readonly record struct InstanceSpotActivationRecord(
        InstanceSpotActivationOperation Operation,
        bool HasMetadata
    );

    internal readonly record struct AdmissionRecord(
        string MeshName,
        string SecurityIdentity,
        string AdvertisedEndpoint,
        ulong LifecycleGeneration,
        ulong DescriptorRevision,
        IReadOnlyDictionary<string, uint> Channels,
        byte RuntimeState,
        long ApplicationVersion,
        byte ObjectRole,
        uint PlacementWeight,
        uint ActiveCapacityLimit,
        uint PendingCapacityLimit,
        uint ActiveCapacityUsed,
        uint PendingCapacityUsed,
        Pb.RouteMeshAdmission? Descriptor
    );

    internal static byte[] EncodeLiveness(ServiceWireConstants.Command command, ulong probeId)
    {
        if (
            command
            is not (
                ServiceWireConstants.Command.LivenessProbe
                or ServiceWireConstants.Command.LivenessAck
            )
        )
            throw new ArgumentOutOfRangeException(nameof(command));
        if (probeId == 0)
            throw new ArgumentOutOfRangeException(nameof(probeId));

        var bytes = Prefix(command, ServiceWireConstants.Flag.None, sizeof(ulong));
        BinaryPrimitives.WriteUInt64BigEndian(bytes.AsSpan(5), probeId);
        return bytes;
    }

    internal static bool TryDecodeLiveness(
        ReadOnlySpan<byte> bytes,
        out LivenessRecord record,
        out DecodeError error
    )
    {
        record = default;
        if (!TryDecodePrefix(bytes, out var command, out var flags, out error))
            return false;
        if (
            command
            is not (
                ServiceWireConstants.Command.LivenessProbe
                or ServiceWireConstants.Command.LivenessAck
            )
        )
        {
            error = DecodeError.UnknownCommand;
            return false;
        }
        if (flags != ServiceWireConstants.Flag.None)
        {
            error = DecodeError.ForbiddenFlag;
            return false;
        }
        if (bytes.Length < 13)
        {
            error = DecodeError.TruncatedField;
            return false;
        }
        if (bytes.Length > 13)
        {
            error = DecodeError.TrailingByte;
            return false;
        }

        var probeId = BinaryPrimitives.ReadUInt64BigEndian(bytes[5..]);
        if (probeId == 0)
        {
            error = DecodeError.InvalidField;
            return false;
        }

        record = new LivenessRecord(command, probeId);
        error = DecodeError.None;
        return true;
    }

    internal static byte[] EncodeApplication(
        ServiceWireConstants.Command command,
        ulong correlation,
        string? channelName,
        bool hasMetadata
    )
    {
        var channelLength = PrepareApplication(command, correlation, channelName);
        var bytes = new byte[ApplicationLength(correlation, channelLength)];
        WriteApplication(bytes, command, correlation, channelName, channelLength, hasMetadata);
        return bytes;
    }

    internal static Message EncodeApplicationMessage(
        ServiceWireConstants.Command command,
        ulong correlation,
        string? channelName,
        bool hasMetadata
    )
    {
        var channelLength = PrepareApplication(command, correlation, channelName);
        var message = Message.Allocate(ApplicationLength(correlation, channelLength));
        try
        {
            WriteApplication(
                message.AsSpan(),
                command,
                correlation,
                channelName,
                channelLength,
                hasMetadata
            );
            return message;
        }
        catch
        {
            message.Dispose();
            throw;
        }
    }

    private static int PrepareApplication(
        ServiceWireConstants.Command command,
        ulong correlation,
        string? channelName
    )
    {
        var request =
            command
            is ServiceWireConstants.Command.NodeRequest
                or ServiceWireConstants.Command.ChannelRequest;
        var channel =
            command
            is ServiceWireConstants.Command.ChannelSend
                or ServiceWireConstants.Command.ChannelRequest;
        if (
            command
            is not (
                ServiceWireConstants.Command.NodeSend
                or ServiceWireConstants.Command.NodeRequest
                or ServiceWireConstants.Command.ChannelSend
                or ServiceWireConstants.Command.ChannelRequest
            )
        )
            throw new ArgumentOutOfRangeException(nameof(command));
        if (request != (correlation != 0))
            throw new ArgumentOutOfRangeException(nameof(correlation));

        return channel
            ? TextLength(channelName ?? throw new ArgumentNullException(nameof(channelName)))
            : 0;
    }

    private static int ApplicationLength(ulong correlation, int channelLength) =>
        5 + (correlation != 0 ? sizeof(ulong) : 0) + channelLength;

    private static void WriteApplication(
        Span<byte> bytes,
        ServiceWireConstants.Command command,
        ulong correlation,
        string? channelName,
        int channelLength,
        bool hasMetadata
    )
    {
        WritePrefix(
            bytes,
            command,
            hasMetadata ? ServiceWireConstants.Flag.Metadata : ServiceWireConstants.Flag.None
        );
        var offset = 5;
        if (correlation != 0)
        {
            BinaryPrimitives.WriteUInt64BigEndian(bytes[offset..], correlation);
            offset += sizeof(ulong);
        }
        if (channelLength != 0)
            WriteText(bytes.Slice(offset, channelLength), channelName!);
    }

    internal static bool TryDecodeApplication(
        ReadOnlySpan<byte> bytes,
        out ApplicationRecord record,
        out DecodeError error
    )
    {
        record = default;
        if (!TryDecodePrefix(bytes, out var command, out var flags, out error))
            return false;
        return TryDecodeApplication(bytes, command, flags, out record, out error);
    }

    internal static bool TryDecodeApplication(
        ReadOnlySpan<byte> bytes,
        ServiceWireConstants.Command command,
        ServiceWireConstants.Flag flags,
        out ApplicationRecord record,
        out DecodeError error
    )
    {
        record = default;
        if (
            command
            is not (
                ServiceWireConstants.Command.NodeSend
                or ServiceWireConstants.Command.NodeRequest
                or ServiceWireConstants.Command.ChannelSend
                or ServiceWireConstants.Command.ChannelRequest
            )
        )
        {
            error = DecodeError.UnknownCommand;
            return false;
        }
        if ((flags & ~ServiceWireConstants.Flag.Metadata) != 0)
        {
            error = DecodeError.ForbiddenFlag;
            return false;
        }

        var offset = 5;
        var request =
            command
            is ServiceWireConstants.Command.NodeRequest
                or ServiceWireConstants.Command.ChannelRequest;
        ulong correlation = 0;
        if (request)
        {
            if (bytes.Length - offset < sizeof(ulong))
            {
                error = DecodeError.TruncatedField;
                return false;
            }
            correlation = BinaryPrimitives.ReadUInt64BigEndian(bytes[offset..]);
            offset += sizeof(ulong);
            if (correlation == 0)
            {
                error = DecodeError.InvalidField;
                return false;
            }
        }

        string? channelName = null;
        if (
            command
            is ServiceWireConstants.Command.ChannelSend
                or ServiceWireConstants.Command.ChannelRequest
        )
        {
            if (!TryDecodeText(bytes[offset..], out channelName, out var consumed, out error))
                return false;
            offset += consumed;
        }

        if (offset != bytes.Length)
        {
            error = DecodeError.TrailingByte;
            return false;
        }

        record = new ApplicationRecord(
            command,
            correlation,
            channelName,
            (flags & ServiceWireConstants.Flag.Metadata) != 0
        );
        error = DecodeError.None;
        return true;
    }

    internal static byte[] EncodeLogicalMulticast(
        string channelName,
        string topic,
        string sourceSpotId,
        bool hasMetadata
    )
    {
        var encodedChannel = EncodeText(channelName);
        var encodedTopic = EncodeText(topic);
        var encodedSourceSpot = EncodeText(sourceSpotId);
        var bodyLength = encodedChannel.Length + encodedTopic.Length + encodedSourceSpot.Length;
        var flags = hasMetadata
            ? ServiceWireConstants.Flag.Metadata
            : ServiceWireConstants.Flag.None;
        var bytes = Prefix(ServiceWireConstants.Command.LogicalMulticast, flags, bodyLength);
        var offset = 5;
        encodedChannel.CopyTo(bytes, offset);
        offset += encodedChannel.Length;
        encodedTopic.CopyTo(bytes, offset);
        offset += encodedTopic.Length;
        encodedSourceSpot.CopyTo(bytes, offset);
        return bytes;
    }

    internal static bool TryDecodeLogicalMulticast(
        ReadOnlySpan<byte> bytes,
        out LogicalMulticastRecord record,
        out DecodeError error
    )
    {
        record = default;
        if (!TryDecodePrefix(bytes, out var command, out var flags, out error))
            return false;
        return TryDecodeLogicalMulticast(bytes, command, flags, out record, out error);
    }

    internal static bool TryDecodeLogicalMulticast(
        ReadOnlySpan<byte> bytes,
        ServiceWireConstants.Command command,
        ServiceWireConstants.Flag flags,
        out LogicalMulticastRecord record,
        out DecodeError error
    )
    {
        record = default;
        if (command != ServiceWireConstants.Command.LogicalMulticast)
        {
            error = DecodeError.UnknownCommand;
            return false;
        }
        if ((flags & ~ServiceWireConstants.Flag.Metadata) != 0)
        {
            error = DecodeError.ForbiddenFlag;
            return false;
        }

        var offset = 5;
        if (!TryDecodeText(bytes[offset..], out var channelName, out var consumed, out error))
            return false;
        offset += consumed;
        if (!TryDecodeText(bytes[offset..], out var topic, out consumed, out error))
            return false;
        offset += consumed;
        if (!TryDecodeText(bytes[offset..], out var sourceSpotId, out consumed, out error))
            return false;
        offset += consumed;
        if (offset != bytes.Length)
        {
            error = DecodeError.TrailingByte;
            return false;
        }

        record = new LogicalMulticastRecord(
            channelName,
            topic,
            sourceSpotId,
            (flags & ServiceWireConstants.Flag.Metadata) != 0
        );
        error = DecodeError.None;
        return true;
    }

    internal static byte[] EncodeReply(
        ulong correlation,
        int terminalResult,
        uint failureCode,
        ReadOnlySpan<byte> tail = default
    )
    {
        var bytes = new byte[PrepareReply(correlation, terminalResult, failureCode, tail.Length)];
        WriteReply(bytes, correlation, terminalResult, failureCode, tail);
        return bytes;
    }

    internal static Message EncodeReplyMessage(
        ulong correlation,
        int terminalResult,
        uint failureCode,
        ReadOnlySpan<byte> tail = default
    )
    {
        var message = Message.Allocate(
            PrepareReply(correlation, terminalResult, failureCode, tail.Length)
        );
        try
        {
            WriteReply(message.AsSpan(), correlation, terminalResult, failureCode, tail);
            return message;
        }
        catch
        {
            message.Dispose();
            throw;
        }
    }

    private static int PrepareReply(
        ulong correlation,
        int terminalResult,
        uint failureCode,
        int tailLength
    )
    {
        if (correlation == 0)
            throw new ArgumentOutOfRangeException(nameof(correlation));
        //  Schema terminal-failure-integrity (service-wire-v1.schema.json):
        //  never wire-encode a terminal/failure pair the schema forbids.
        if (
            terminalResult < 0
            || !ServiceWireConstants.ValidTerminalFailure((uint)terminalResult, failureCode)
        )
            throw new ArgumentException(
                $"The reply terminal/failure pair {terminalResult}+{failureCode} "
                    + "violates the service wire schema.",
                nameof(failureCode)
            );

        return checked(5 + sizeof(ulong) + sizeof(uint) + sizeof(uint) + tailLength);
    }

    private static void WriteReply(
        Span<byte> bytes,
        ulong correlation,
        int terminalResult,
        uint failureCode,
        ReadOnlySpan<byte> tail
    )
    {
        //  service-wire-v1.schema.json: reply(20).tail -> `request-specific-tail`,
        //  a conditional-union with NO `bodyLengthType`, so the selected case's
        //  fields are written INLINE right after failureCode. There is no u16
        //  tail length on the wire; an empty tail yields exactly 21 bytes.
        //  (Contrast `actor-join-reply-tail` / `actor-create-terminal`, which do
        //  declare `bodyLengthType: u16` and carry their own inner prefix.)
        WritePrefix(bytes, ServiceWireConstants.Command.Reply, ServiceWireConstants.Flag.None);
        var span = bytes[5..];
        BinaryPrimitives.WriteUInt64BigEndian(span, correlation);
        BinaryPrimitives.WriteInt32BigEndian(span[8..], terminalResult);
        BinaryPrimitives.WriteUInt32BigEndian(span[12..], failureCode);
        tail.CopyTo(span[16..]);
    }

    internal static bool TryDecodeReply(
        ReadOnlySpan<byte> bytes,
        out ReplyRecord record,
        out DecodeError error
    )
    {
        record = default;
        if (!TryDecodePrefix(bytes, out var command, out var flags, out error))
            return false;
        if (command != ServiceWireConstants.Command.Reply)
        {
            error = DecodeError.UnknownCommand;
            return false;
        }
        if (flags != ServiceWireConstants.Flag.None)
        {
            error = DecodeError.ForbiddenFlag;
            return false;
        }
        if (bytes.Length < 21)
        {
            error = DecodeError.TruncatedField;
            return false;
        }

        var span = bytes[5..];
        var correlation = BinaryPrimitives.ReadUInt64BigEndian(span);
        var terminalResult = BinaryPrimitives.ReadInt32BigEndian(span[8..]);
        var failureCode = BinaryPrimitives.ReadUInt32BigEndian(span[12..]);
        if (correlation == 0)
        {
            error = DecodeError.InvalidField;
            return false;
        }
        //  Schema terminal-failure-integrity (spec 51:43-47): reject replies
        //  whose terminal/failure-code pair is outside the generated table —
        //  unknown or mismatched pairs are a protocol error before dispatch.
        if (
            !ServiceWireConstants.ValidTerminalFailure(unchecked((uint)terminalResult), failureCode)
        )
        {
            error = DecodeError.InvalidField;
            return false;
        }
        //  Inline tail: everything after failureCode belongs to the selected
        //  `request-specific-tail` case and is validated by the per-operation
        //  decoder (TryDecodeActorCreateReply, TryDecodeUserSpotReply, ...),
        //  not here.
        record = new ReplyRecord(correlation, terminalResult, failureCode, span[16..].ToArray());
        error = DecodeError.None;
        return true;
    }

    //  Schema terminal-failure-integrity fallback for dispatch chains: when a
    //  frame is a well-formed Reply whose terminal/failure-code pair violates
    //  the generated table, surface a synthesized
    //  protocolError(104)+requestProtocolError(16) reply carrying the original
    //  correlation, so the pending operation completes with ProtocolError
    //  instead of being dropped (which would surface as DeadlineExceeded).
    internal static bool TryDecodeReplyIntegrityViolation(
        ReadOnlySpan<byte> bytes,
        out ReplyRecord synthesized
    )
    {
        synthesized = default;
        if (
            !TryDecodePrefix(bytes, out var command, out var flags, out _)
            || command != ServiceWireConstants.Command.Reply
            || flags != ServiceWireConstants.Flag.None
            || bytes.Length < 21
        )
            return false;
        var span = bytes[5..];
        var correlation = BinaryPrimitives.ReadUInt64BigEndian(span);
        var terminalResult = BinaryPrimitives.ReadInt32BigEndian(span[8..]);
        var failureCode = BinaryPrimitives.ReadUInt32BigEndian(span[12..]);
        if (
            correlation == 0
            || ServiceWireConstants.ValidTerminalFailure(
                unchecked((uint)terminalResult),
                failureCode
            )
        )
            return false;
        synthesized = new ReplyRecord(
            correlation,
            104,
            (uint)ServiceWireConstants.FrameworkErrorCode.RequestProtocolError,
            Array.Empty<byte>()
        );
        return true;
    }

    internal static byte[] EncodeUserSpotCreateReply(
        ulong correlation,
        RequestResult terminalResult,
        ServiceWireConstants.FrameworkErrorCode failureCode,
        UserSpotCreateCompletion? completion
    )
    {
        if (terminalResult != RequestResult.Ok)
        {
            if (completion is not null)
                throw new ArgumentException(
                    "A failed User Spot create reply cannot carry a success tail.",
                    nameof(completion)
                );
            return EncodeReply(correlation, (int)terminalResult, (uint)failureCode);
        }
        if (
            failureCode != ServiceWireConstants.FrameworkErrorCode.None
            || completion is null
            || completion.ObjectGeneration == 0
            || !ZLinkSpotId.IsValid(completion.SpotId)
        )
            throw new ArgumentOutOfRangeException(nameof(completion));

        var tail = new WireWriter();
        tail.U8((byte)completion.Result);
        tail.Text8(completion.SpotId);
        tail.U64(completion.ObjectGeneration);
        return EncodeReply(correlation, (int)terminalResult, (uint)failureCode, tail.ToArray());
    }

    internal static byte[] EncodeUserSpotCloseReply(
        ulong correlation,
        RequestResult terminalResult,
        ServiceWireConstants.FrameworkErrorCode failureCode,
        UserSpotCloseCompletion? completion
    )
    {
        if (terminalResult != RequestResult.Ok)
        {
            if (completion is not null)
                throw new ArgumentException(
                    "A failed User Spot close reply cannot carry a success tail.",
                    nameof(completion)
                );
            return EncodeReply(correlation, (int)terminalResult, (uint)failureCode);
        }
        if (failureCode != ServiceWireConstants.FrameworkErrorCode.None || completion is null)
            throw new ArgumentOutOfRangeException(nameof(completion));

        return EncodeReply(
            correlation,
            (int)terminalResult,
            (uint)failureCode,
            [completion.Closed ? (byte)1 : (byte)0]
        );
    }

    internal static byte[] EncodeActorCreateReply(
        ulong correlation,
        RequestResult terminalResult,
        ServiceWireConstants.FrameworkErrorCode failureCode,
        ActorCreateCompletion? completion
    )
    {
        if (terminalResult != RequestResult.Ok)
        {
            if (completion is not null)
                throw new ArgumentException(
                    "A failed Actor create reply cannot carry a success tail.",
                    nameof(completion)
                );
            return EncodeReply(correlation, (int)terminalResult, (uint)failureCode);
        }
        if (
            failureCode != ServiceWireConstants.FrameworkErrorCode.None
            || completion is null
            || completion.Result is < ActorCreateResult.Existing or > ActorCreateResult.Rejected
        )
            throw new ArgumentOutOfRangeException(nameof(completion));

        var selected = new WireWriter();
        if (completion.Result is ActorCreateResult.Existing or ActorCreateResult.Created)
        {
            if (
                string.IsNullOrEmpty(completion.Actor.ActorId)
                || completion.Actor.ObjectGeneration == 0
                || string.IsNullOrEmpty(completion.Actor.MeshName)
                || completion.Actor.NodeRid.IsEmpty
            )
                throw new ArgumentOutOfRangeException(nameof(completion));
            selected.Rid(completion.Actor.NodeRid);
            selected.Text8(completion.Actor.ActorId);
            selected.U64(completion.Actor.ObjectGeneration);
        }
        else if (
            !string.IsNullOrEmpty(completion.Actor.ActorId)
            || completion.Actor.ObjectGeneration != 0
            || !string.IsNullOrEmpty(completion.Actor.MeshName)
            || !completion.Actor.NodeRid.IsEmpty
        )
        {
            throw new ArgumentOutOfRangeException(nameof(completion));
        }

        var tail = new WireWriter();
        tail.U8((byte)completion.Result);
        tail.U16(checked((ushort)selected.Count));
        tail.Bytes(selected.ToArray());
        return EncodeReply(correlation, (int)terminalResult, (uint)failureCode, tail.ToArray());
    }

    //  service-wire-v1.schema.json actor-join-reply-tail: reply(20) with
    //  originalOperationKind actorJoin is a conditional-union keyed by a u32
    //  `joinResult` discriminant (0 accepted / 1 rejected — matches
    //  ActorJoinResult's wire values), body-length-prefixed with u16 and
    //  covering only the selected case. Golden vectors:
    //  framework/runtime/wire/golden/actor-join-reply-v1.json.
    internal static byte[] EncodeActorJoinReply(
        ulong correlation,
        RequestResult terminalResult,
        ServiceWireConstants.FrameworkErrorCode failureCode,
        ActorJoinReplyCompletion? completion
    )
    {
        if (terminalResult != RequestResult.Ok)
        {
            if (completion is not null)
                throw new ArgumentException(
                    "A failed reply cannot carry an Actor join tail.",
                    nameof(completion)
                );
            return EncodeReply(correlation, (int)terminalResult, (uint)failureCode);
        }
        if (failureCode != ServiceWireConstants.FrameworkErrorCode.None || completion is null)
            throw new ArgumentOutOfRangeException(nameof(completion));

        var selected = new WireWriter();
        if (completion.JoinResult == ActorJoinResult.Accepted)
        {
            if (
                completion.Spot is not { } spot
                || string.IsNullOrEmpty(spot.SpotId)
                || spot.SpotGeneration == 0
                || completion.MembershipEpoch == 0
                || completion.ReceiveChunkLimitBytes > RelocationChunkBytesBound
            )
                throw new ArgumentOutOfRangeException(nameof(completion));
            selected.Text8(spot.SpotId);
            selected.U64(spot.SpotGeneration);
            selected.U64(completion.MembershipEpoch);
            selected.U32(completion.ReceiveChunkLimitBytes);
        }
        else if (completion.JoinResult == ActorJoinResult.Rejected)
        {
            if (completion.MembershipEpoch != 0 || completion.ReceiveChunkLimitBytes != 0)
                throw new ArgumentOutOfRangeException(nameof(completion));
            var optional = new WireWriter();
            if (completion.Spot is { } spot)
            {
                if (string.IsNullOrEmpty(spot.SpotId) || spot.SpotGeneration == 0)
                    throw new ArgumentOutOfRangeException(nameof(completion));
                optional.Text8(spot.SpotId);
                optional.U64(spot.SpotGeneration);
            }
            selected.U8(completion.Spot is null ? (byte)0 : (byte)1);
            selected.U16(checked((ushort)optional.Count));
            selected.Bytes(optional.ToArray());
        }
        else
        {
            throw new ArgumentOutOfRangeException(nameof(completion));
        }

        var tail = new WireWriter();
        tail.U32((uint)completion.JoinResult);
        tail.U16(checked((ushort)selected.Count));
        tail.Bytes(selected.ToArray());
        return EncodeReply(correlation, (int)terminalResult, (uint)failureCode, tail.ToArray());
    }

    internal static bool TryDecodeActorJoinReply(
        ReplyRecord reply,
        out ActorJoinReplyCompletion? completion,
        out DecodeError error
    )
    {
        completion = null;
        if (reply.TerminalResult != (int)RequestResult.Ok)
        {
            if (reply.Tail.Length != 0)
            {
                error = DecodeError.InvalidField;
                return false;
            }
            error = DecodeError.None;
            return true;
        }
        if (reply.FailureCode != 0)
        {
            error = DecodeError.InvalidField;
            return false;
        }

        var reader = new WireReader(reply.Tail);
        if (!reader.TryU32(out var joinResultValue))
            return DecodeFailure(ref reader, out error);
        if (
            joinResultValue != (uint)ActorJoinResult.Accepted
            && joinResultValue != (uint)ActorJoinResult.Rejected
        )
        {
            error = DecodeError.InvalidField;
            return false;
        }
        if (!reader.TryU16(out var bodyLength))
            return DecodeFailure(ref reader, out error);
        var joinResult = (ActorJoinResult)joinResultValue;
        var remainingBeforeBody = reader.Remaining;

        if (joinResult == ActorJoinResult.Accepted)
        {
            if (
                !reader.TryText8(out var spotId)
                || string.IsNullOrEmpty(spotId)
                || !reader.TryU64(out var spotGeneration)
                || spotGeneration == 0
                || !reader.TryU64(out var membershipEpoch)
                || membershipEpoch == 0
                || !reader.TryU32(out var receiveChunkLimitBytes)
            )
                return DecodeFailure(ref reader, out error);
            if (receiveChunkLimitBytes > RelocationChunkBytesBound)
            {
                error = DecodeError.InvalidField;
                return false;
            }
            if (remainingBeforeBody - reader.Remaining != bodyLength)
            {
                error = DecodeError.InvalidField;
                return false;
            }
            if (!End(ref reader, out error))
                return false;
            completion = new ActorJoinReplyCompletion(
                joinResult,
                new ActorJoinReplySpot(spotId, spotGeneration),
                membershipEpoch,
                receiveChunkLimitBytes
            );
            return true;
        }
        else
        {
            if (
                !reader.TryU8(out var hasSpotByte)
                || hasSpotByte > 1
                || !reader.TryU16(out var optionalLength)
            )
                return DecodeFailure(ref reader, out error);
            var remainingBeforeOptional = reader.Remaining;
            ActorJoinReplySpot? spot = null;
            if (hasSpotByte == 1)
            {
                if (
                    !reader.TryText8(out var spotId)
                    || string.IsNullOrEmpty(spotId)
                    || !reader.TryU64(out var spotGeneration)
                    || spotGeneration == 0
                )
                    return DecodeFailure(ref reader, out error);
                spot = new ActorJoinReplySpot(spotId, spotGeneration);
            }
            if (remainingBeforeOptional - reader.Remaining != optionalLength)
            {
                error = DecodeError.InvalidField;
                return false;
            }
            if (remainingBeforeBody - reader.Remaining != bodyLength)
            {
                error = DecodeError.InvalidField;
                return false;
            }
            if (!End(ref reader, out error))
                return false;
            completion = new ActorJoinReplyCompletion(joinResult, spot, 0, 0);
            return true;
        }
    }

    internal static bool TryDecodeActorCreateReply(
        ReplyRecord reply,
        string meshName,
        out ActorCreateCompletion? completion,
        out DecodeError error
    )
    {
        completion = null;
        if (reply.TerminalResult != (int)RequestResult.Ok)
        {
            if (reply.Tail.Length != 0)
            {
                error = DecodeError.InvalidField;
                return false;
            }
            error = DecodeError.None;
            return true;
        }
        if (reply.FailureCode != 0)
        {
            error = DecodeError.InvalidField;
            return false;
        }

        var reader = new WireReader(reply.Tail);
        if (
            !reader.TryU8(out var encodedResult)
            || encodedResult
                is < (byte)ActorCreateResult.Existing
                    or > (byte)ActorCreateResult.Rejected
            || !reader.TryU16(out var selectedLength)
            || !reader.TrySlice(selectedLength, out var selectedBytes)
            || reader.Remaining != 0
        )
        {
            error =
                reader.Truncated ? DecodeError.TruncatedField
                : reader.Remaining != 0 ? DecodeError.TrailingByte
                : DecodeError.InvalidField;
            return false;
        }

        var result = (ActorCreateResult)encodedResult;
        var selected = new WireReader(selectedBytes);
        ActorRef actor = default;
        if (result is ActorCreateResult.Existing or ActorCreateResult.Created)
        {
            if (
                !selected.TryRid(out var nodeRid)
                || nodeRid.IsEmpty
                || !selected.TryText8(out var actorId)
                || !selected.TryU64(out var objectGeneration)
                || objectGeneration == 0
                || selected.Remaining != 0
            )
            {
                error =
                    selected.Truncated ? DecodeError.TruncatedField
                    : selected.Remaining != 0 ? DecodeError.TrailingByte
                    : DecodeError.InvalidField;
                return false;
            }
            actor = new ActorRef(actorId, objectGeneration, meshName, nodeRid);
        }
        else if (selected.Remaining != 0)
        {
            error = DecodeError.InvalidField;
            return false;
        }

        completion = new ActorCreateCompletion(result, actor);
        error = DecodeError.None;
        return true;
    }

    internal static bool TryDecodeUserSpotReply(
        ReplyRecord reply,
        MeshOperationKind operationKind,
        out MeshRecordPayload? completion,
        out DecodeError error
    )
    {
        completion = null;
        if (
            operationKind
            is not (MeshOperationKind.UserSpotCreate or MeshOperationKind.UserSpotClose)
        )
        {
            if (reply.Tail.Length != 0)
            {
                error = DecodeError.InvalidField;
                return false;
            }
            error = DecodeError.None;
            return true;
        }

        if (reply.TerminalResult != (int)RequestResult.Ok)
        {
            if (reply.Tail.Length != 0)
            {
                error = DecodeError.InvalidField;
                return false;
            }
            error = DecodeError.None;
            return true;
        }
        if (reply.FailureCode != 0)
        {
            error = DecodeError.InvalidField;
            return false;
        }

        var reader = new WireReader(reply.Tail);
        if (operationKind == MeshOperationKind.UserSpotCreate)
        {
            if (
                !reader.TryU8(out var result)
                || result
                    is < (byte)UserSpotCreateResult.Existing
                        or > (byte)UserSpotCreateResult.Rejected
                || !reader.TryText8(out var spotId)
                || !reader.TryU64(out var objectGeneration)
                || objectGeneration == 0
                || reader.Remaining != 0
            )
            {
                error =
                    reader.Truncated ? DecodeError.TruncatedField
                    : reader.Remaining != 0 ? DecodeError.TrailingByte
                    : DecodeError.InvalidField;
                return false;
            }
            completion = new UserSpotCreateCompletion(
                (UserSpotCreateResult)result,
                spotId,
                objectGeneration
            );
        }
        else
        {
            if (!reader.TryU8(out var closed) || closed > 1 || reader.Remaining != 0)
            {
                error =
                    reader.Truncated ? DecodeError.TruncatedField
                    : reader.Remaining != 0 ? DecodeError.TrailingByte
                    : DecodeError.InvalidField;
                return false;
            }
            completion = new UserSpotCloseCompletion(closed == 1);
        }

        error = DecodeError.None;
        return true;
    }

    internal static byte[] EncodeSpot(
        ServiceWireConstants.Command command,
        ulong correlation,
        MeshOperationId operationId,
        string sourceSpotId,
        string targetSpotId,
        ulong targetSpotGeneration,
        RoutingId targetNodeRid,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration,
        bool hasMetadata,
        byte messageFollowHopCount = 0
    )
    {
        if (
            command
                is not (
                    ServiceWireConstants.Command.SpotSend
                    or ServiceWireConstants.Command.SpotRequest
                )
            || (command == ServiceWireConstants.Command.SpotRequest) != (correlation != 0)
        )
            throw new ArgumentOutOfRangeException(nameof(command));
        var target = new ServiceWireCodec.SpotRouteFence(
            new(new(targetSpotId), new(targetSpotGeneration)),
            new(targetNodeRid),
            new(targetNodeGeneration),
            new(authorityOwnerGeneration),
            new(ownerLeaseGeneration)
        );
        var operation = new ServiceWireCodec.OperationId(
            new(operationId.High),
            new(operationId.Low)
        );
        var flags = hasMetadata ? (byte)ServiceWireConstants.Flag.Metadata : (byte)0;
        try
        {
            return command == ServiceWireConstants.Command.SpotRequest
                ? ServiceWireCodec.EncodeSpotRequest22Header(
                    new(
                        flags,
                        new(correlation),
                        operation,
                        new(messageFollowHopCount),
                        new(sourceSpotId),
                        target,
                        null,
                        default
                    ),
                    ServiceWireCodec.DecodeContext.Empty
                )
                : ServiceWireCodec.EncodeSpotSend21Header(
                    new(
                        flags,
                        operation,
                        new(messageFollowHopCount),
                        new(sourceSpotId),
                        target,
                        null,
                        default
                    ),
                    ServiceWireCodec.DecodeContext.Empty
                );
        }
        catch (InvalidDataException exception)
        {
            throw new ArgumentOutOfRangeException(nameof(operationId), exception.Message);
        }
    }

    internal static long MeasureSpotMessageFollowEncodedBytes(
        bool request,
        MeshOperationId operationId,
        string sourceSpotId,
        string targetSpotId,
        ulong targetSpotGeneration,
        RoutingId targetNodeRid,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration,
        byte messageFollowHopCount,
        IReadOnlyList<Message> parts,
        ReadOnlyMemory<byte> metadata
    )
    {
        ArgumentNullException.ThrowIfNull(parts);
        var head = EncodeSpot(
            request
                ? ServiceWireConstants.Command.SpotRequest
                : ServiceWireConstants.Command.SpotSend,
            request ? 1UL : 0,
            operationId,
            sourceSpotId,
            targetSpotId,
            targetSpotGeneration,
            targetNodeRid,
            targetNodeGeneration,
            authorityOwnerGeneration,
            ownerLeaseGeneration,
            !metadata.IsEmpty,
            messageFollowHopCount
        );
        var bytes = checked((long)head.LongLength + metadata.Length);
        foreach (var part in parts)
            bytes = checked(bytes + part.Size);
        return bytes;
    }

    internal static byte[] EncodeActor(
        ServiceWireConstants.Command command,
        ulong correlation,
        MeshOperationId operationId,
        ActorRef targetActor,
        RoutingId targetNodeRid,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration,
        bool hasMetadata,
        byte messageFollowHopCount = 0,
        (string ActorId, ulong Generation)? sourceActor = null
    )
    {
        if (
            command
                is not (
                    ServiceWireConstants.Command.ActorSend
                    or ServiceWireConstants.Command.ActorRequest
                )
            || (command == ServiceWireConstants.Command.ActorRequest) != (correlation != 0)
            || string.IsNullOrEmpty(targetActor.MeshName)
            || targetActor.NodeRid != targetNodeRid
        )
            throw new ArgumentOutOfRangeException(nameof(command));
        if (sourceActor is { } sourceIdentity)
            ArgumentException.ThrowIfNullOrEmpty(sourceIdentity.ActorId);
        var target = new ServiceWireCodec.ActorRouteFence(
            new(new(targetActor.ActorId), new(targetActor.ObjectGeneration)),
            new(targetNodeRid),
            new(targetNodeGeneration),
            new(authorityOwnerGeneration),
            new(ownerLeaseGeneration)
        );
        var operation = new ServiceWireCodec.OperationId(
            new(operationId.High),
            new(operationId.Low)
        );
        var source = new ServiceWireCodec.OptionalActorRef(
            new(sourceActor?.ActorId),
            sourceActor is { } actor ? new(actor.Generation) : null
        );
        var flags = hasMetadata ? (byte)ServiceWireConstants.Flag.Metadata : (byte)0;
        try
        {
            return command == ServiceWireConstants.Command.ActorRequest
                ? ServiceWireCodec.EncodeActorRequest25Header(
                    new(
                        flags,
                        new(correlation),
                        operation,
                        new(messageFollowHopCount),
                        source,
                        target,
                        null,
                        null,
                        default
                    ),
                    ServiceWireCodec.DecodeContext.Empty
                )
                : ServiceWireCodec.EncodeActorSend24Header(
                    new(
                        flags,
                        operation,
                        new(messageFollowHopCount),
                        source,
                        target,
                        null,
                        null,
                        default
                    ),
                    ServiceWireCodec.DecodeContext.Empty
                );
        }
        catch (InvalidDataException exception)
        {
            throw new ArgumentOutOfRangeException(nameof(operationId), exception.Message);
        }
    }

    internal static byte[] EncodeActorDestroy(ActorDestroyOperation operation)
    {
        if (
            operation.Correlation == 0
            || operation.Actor.ObjectGeneration == 0
            || string.IsNullOrEmpty(operation.Actor.MeshName)
            || operation.TargetNodeRid.IsEmpty
            || operation.Actor.NodeRid != operation.TargetNodeRid
            || operation.TargetNodeGeneration == 0
            || operation.AuthorityOwnerGeneration == 0
            || operation.OwnerLeaseGeneration == 0
        )
            throw new ArgumentOutOfRangeException(nameof(operation));
        var body = new WireWriter();
        body.U64(operation.Correlation);
        body.Text8(operation.Actor.ActorId);
        body.U64(operation.Actor.ObjectGeneration);
        body.Rid(operation.TargetNodeRid);
        body.U64(operation.TargetNodeGeneration);
        body.U64(operation.AuthorityOwnerGeneration);
        body.U64(operation.OwnerLeaseGeneration);
        var result = Prefix(
            ServiceWireConstants.Command.ActorDestroy,
            ServiceWireConstants.Flag.None,
            body.Count
        );
        body.CopyTo(result.AsSpan(5));
        return result;
    }

    internal static bool TryDecodeActorDestroy(
        ReadOnlySpan<byte> bytes,
        string meshName,
        out ActorDestroyOperationRecord record,
        out DecodeError error
    )
    {
        record = default;
        if (!TryDecodePrefix(bytes, out var command, out var flags, out error))
            return false;
        return TryDecodeActorDestroy(bytes, command, flags, meshName, out record, out error);
    }

    internal static bool TryDecodeActorDestroy(
        ReadOnlySpan<byte> bytes,
        ServiceWireConstants.Command command,
        ServiceWireConstants.Flag flags,
        string meshName,
        out ActorDestroyOperationRecord record,
        out DecodeError error
    )
    {
        record = default;
        if (command != ServiceWireConstants.Command.ActorDestroy)
        {
            error = DecodeError.UnknownCommand;
            return false;
        }
        if (flags != ServiceWireConstants.Flag.None)
        {
            error = DecodeError.ForbiddenFlag;
            return false;
        }
        var reader = new WireReader(bytes[5..]);
        if (
            !reader.TryU64(out var correlation)
            || correlation == 0
            || !reader.TryText8(out var actorId)
            || !reader.TryU64(out var objectGeneration)
            || objectGeneration == 0
            || !reader.TryRid(out var targetNodeRid)
            || !reader.TryU64(out var targetNodeGeneration)
            || targetNodeGeneration == 0
            || !reader.TryU64(out var authorityOwnerGeneration)
            || authorityOwnerGeneration == 0
            || !reader.TryU64(out var ownerLeaseGeneration)
            || ownerLeaseGeneration == 0
            || reader.Remaining != 0
        )
        {
            error =
                reader.Truncated ? DecodeError.TruncatedField
                : reader.Remaining != 0 ? DecodeError.TrailingByte
                : DecodeError.InvalidField;
            return false;
        }
        record = new ActorDestroyOperationRecord(
            new ActorDestroyOperation(
                correlation,
                new ActorRef(actorId, objectGeneration, meshName, targetNodeRid),
                targetNodeRid,
                targetNodeGeneration,
                authorityOwnerGeneration,
                ownerLeaseGeneration
            )
        );
        error = DecodeError.None;
        return true;
    }

    internal static bool TryDecodeStateful(
        ReadOnlySpan<byte> bytes,
        string meshName,
        out StatefulRecord record,
        out DecodeError error
    )
    {
        record = default;
        if (!TryDecodePrefix(bytes, out var command, out var flags, out error))
            return false;
        return TryDecodeStateful(bytes, command, flags, meshName, out record, out error);
    }

    internal static bool TryDecodeStateful(
        ReadOnlySpan<byte> bytes,
        ServiceWireConstants.Command command,
        ServiceWireConstants.Flag flags,
        string meshName,
        out StatefulRecord record,
        out DecodeError error
    )
    {
        record = default;
        if (
            command
            is not (
                ServiceWireConstants.Command.SpotSend
                or ServiceWireConstants.Command.SpotRequest
                or ServiceWireConstants.Command.ActorSend
                or ServiceWireConstants.Command.ActorRequest
            )
        )
        {
            error = DecodeError.UnknownCommand;
            return false;
        }
        if ((flags & ~ServiceWireConstants.Flag.Metadata) != 0)
        {
            error = DecodeError.ForbiddenFlag;
            return false;
        }
        try
        {
            switch (command)
            {
                case ServiceWireConstants.Command.SpotSend:
                {
                    var value = ServiceWireCodec.DecodeSpotSend21Header(
                        bytes,
                        ServiceWireCodec.DecodeContext.Empty
                    );
                    record = SpotRecord(
                        0,
                        value.Operation,
                        value.MessageFollowHopCount,
                        value.SourceSpotId,
                        value.TargetSpot
                    );
                    break;
                }
                case ServiceWireConstants.Command.SpotRequest:
                {
                    var value = ServiceWireCodec.DecodeSpotRequest22Header(
                        bytes,
                        ServiceWireCodec.DecodeContext.Empty
                    );
                    record = SpotRecord(
                        value.Correlation.Value,
                        value.Operation,
                        value.MessageFollowHopCount,
                        value.SourceSpotId,
                        value.TargetSpot
                    );
                    break;
                }
                case ServiceWireConstants.Command.ActorSend:
                {
                    var value = ServiceWireCodec.DecodeActorSend24Header(
                        bytes,
                        ServiceWireCodec.DecodeContext.Empty
                    );
                    record = ActorRecord(
                        0,
                        value.Operation,
                        value.MessageFollowHopCount,
                        value.SourceActor,
                        value.TargetActor
                    );
                    break;
                }
                default:
                {
                    var value = ServiceWireCodec.DecodeActorRequest25Header(
                        bytes,
                        ServiceWireCodec.DecodeContext.Empty
                    );
                    record = ActorRecord(
                        value.Correlation.Value,
                        value.Operation,
                        value.MessageFollowHopCount,
                        value.SourceActor,
                        value.TargetActor
                    );
                    break;
                }
            }
            error = DecodeError.None;
            return true;
        }
        catch (Exception exception) when (TryClassifyGeneratedDecodeFailure(exception, out error))
        {
            return false;
        }

        StatefulRecord SpotRecord(
            ulong correlation,
            ServiceWireCodec.OperationId operation,
            ServiceWireCodec.U8 hop,
            ServiceWireCodec.Text8 source,
            ServiceWireCodec.SpotRouteFence target
        ) =>
            new(
                command,
                correlation,
                new(operation.High.Value, operation.Low.Value),
                source.Value,
                target.Spot.SpotId.Value,
                target.Spot.ObjectGeneration.Value,
                default,
                target.TargetNodeRid.RoutingId,
                target.TargetNodeGeneration.Value,
                target.ExpectedAuthorityOwnerGeneration.Value,
                target.ExpectedOwnerLeaseGeneration.Value,
                hop.Value,
                (flags & ServiceWireConstants.Flag.Metadata) != 0
            );

        StatefulRecord ActorRecord(
            ulong correlation,
            ServiceWireCodec.OperationId operation,
            ServiceWireCodec.U8 hop,
            ServiceWireCodec.OptionalActorRef source,
            ServiceWireCodec.ActorRouteFence target
        ) =>
            new(
                command,
                correlation,
                new(operation.High.Value, operation.Low.Value),
                string.Empty,
                string.Empty,
                0,
                new(
                    target.Actor.ActorId.Value,
                    target.Actor.ObjectGeneration.Value,
                    meshName,
                    target.TargetNodeRid.RoutingId
                ),
                target.TargetNodeRid.RoutingId,
                target.TargetNodeGeneration.Value,
                target.ExpectedAuthorityOwnerGeneration.Value,
                target.ExpectedOwnerLeaseGeneration.Value,
                hop.Value,
                (flags & ServiceWireConstants.Flag.Metadata) != 0,
                SourceActor: source.ActorId.Value is null
                    ? null
                    : (source.ActorId.Value, source.Generation!.Value.Value)
            );
    }

    internal static ServiceWireCodec.InstanceRouteV1Case0? CreateInstanceReadyRoute(
        ZLinkSpotHandleSnapshot snapshot,
        bool instanceIntent
    ) =>
        snapshot.SpotKind != ZLinkSpotKind.Instance
            ? null
            : new(
                ServiceWireCodec.InstanceRouteKind.Ready,
                new(snapshot.NodeRid),
                new(snapshot.NodeGeneration),
                new(snapshot.SpotId),
                new(
                    new(snapshot.Generation),
                    new(snapshot.OwnerId),
                    new(snapshot.AuthorityOwnerGeneration),
                    new(snapshot.OwnerLeaseGeneration),
                    new(snapshot.StoreVersion)
                ),
                instanceIntent ? ServiceWireCodec.Bool8.True : ServiceWireCodec.Bool8.False
            );

    internal static byte[] EncodeInstanceSpotReady(
        ServiceWireCodec.InstanceRouteV1Case0 route,
        ulong sourceNodeGeneration,
        RoutingId sourceNodeRid,
        string sourceSpotId,
        MeshOperationId operationId,
        bool request,
        ReadOnlyMemory<byte> metadata,
        long payloadBytes
    ) => EncodeInstanceSpot(
        new Pb.InstanceRouteV1
        {
            Case1 = new()
            {
                TargetNodeRid = ByteString.CopyFrom(route.TargetNodeRid.RoutingId.ToBytes()),
                TargetNodeGeneration = route.TargetNodeGeneration.Value,
                TargetSpotId = route.TargetSpotId.Value,
                Authority = new()
                {
                    ObjectGeneration = route.Authority.ObjectGeneration.Value,
                    OwnerId = route.Authority.OwnerId.Value,
                    AuthorityOwnerGeneration = route.Authority.AuthorityOwnerGeneration.Value,
                    LeaseGeneration = route.Authority.LeaseGeneration.Value,
                    StoreVersion = route.Authority.StoreVersion.Value,
                },
                InstanceIntent = route.InstanceIntent == ServiceWireCodec.Bool8.True,
            },
        },
        sourceNodeGeneration,
        sourceNodeRid,
        sourceSpotId,
        request ? operationId : default,
        request,
        request ? operationId.Low : 0,
        metadata,
        payloadBytes
    );

    internal static bool TryDecodeInstanceSpotReady(
        ReadOnlySpan<byte> bytes,
        out StatefulRecord record,
        out RoutingId sourceNodeRid
    )
    {
        record = default;
        sourceNodeRid = default;
        return TryDecodeServiceRecord(bytes, 2, out var wire, out _, payloadBytes: 0)
            && wire.InstanceSpot is { } instance
            && TryProjectInstanceSpotReady(instance, out record, out sourceNodeRid);
    }

    internal static bool TryProjectInstanceSpotReady(
        Pb.InstanceSpot wire,
        out StatefulRecord record,
        out RoutingId sourceNodeRid
    )
    {
        record = default;
        sourceNodeRid = default;
        if (wire.Route.Case1 is not { } target)
            return false;

        var route = new ServiceWireCodec.InstanceRouteV1Case0(
            ServiceWireCodec.InstanceRouteKind.Ready,
            new(RoutingId.From(target.TargetNodeRid.Span)),
            new(target.TargetNodeGeneration),
            new(target.TargetSpotId),
            new(
                new(target.Authority.ObjectGeneration),
                new(target.Authority.OwnerId),
                new(target.Authority.AuthorityOwnerGeneration),
                new(target.Authority.LeaseGeneration),
                new(target.Authority.StoreVersion)
            ),
            target.InstanceIntent ? ServiceWireCodec.Bool8.True : ServiceWireCodec.Bool8.False
        );
        var request = wire.OperationKind == Pb.InstanceOperationKind.Request;
        sourceNodeRid = RoutingId.From(wire.SourceNodeRid.Span);
        record = new StatefulRecord(
            request ? ServiceWireConstants.Command.SpotRequest : ServiceWireConstants.Command.SpotSend,
            wire.ReplyRoute?.ReplyRouteId ?? 0,
            wire.Operation is { } operation ? new(operation.High, operation.Low) : default,
            wire.SourceSpotId,
            route.TargetSpotId.Value,
            route.Authority.ObjectGeneration.Value,
            default,
            route.TargetNodeRid.RoutingId,
            route.TargetNodeGeneration.Value,
            route.Authority.AuthorityOwnerGeneration.Value,
            route.Authority.LeaseGeneration.Value,
            0,
            wire.Metadata is not null,
            wire.SourceNodeGeneration,
            route
        );
        return true;
    }

    internal static bool TryDecodeInstanceSpotFollow(
        ReadOnlySpan<byte> bytes,
        out StatefulRecord record,
        out RoutingId sourceNodeRid
    )
    {
        record = default;
        sourceNodeRid = default;
        ServiceWireCodec.InstanceSpotFollow55 follow;
        try
        {
            follow = ServiceWireCodec.DecodeInstanceSpotFollow55Header(
                bytes,
                ServiceWireCodec.DecodeContext.Empty
            );
        }
        catch (Exception error) when (error is InvalidDataException or EndOfStreamException)
        {
            return false;
        }
        var target = follow.TargetSpot;
        sourceNodeRid = follow.SourceNodeRid.RoutingId;
        record = new StatefulRecord(
            ServiceWireConstants.Command.SpotSend,
            0,
            default,
            follow.SourceSpotId.Value ?? string.Empty,
            target.Spot.SpotId.Value,
            target.Spot.ObjectGeneration.Value,
            default,
            target.TargetNodeRid.RoutingId,
            target.TargetNodeGeneration.Value,
            target.ExpectedAuthorityOwnerGeneration.Value,
            target.ExpectedOwnerLeaseGeneration.Value,
            follow.MessageFollowHopCount.Value,
            (follow.Flags & (byte)ServiceWireConstants.Flag.Metadata) != 0,
            SourceNodeGeneration: follow.SourceNodeGeneration.Value
        );
        return true;
    }

    internal static byte[] EncodeInstanceSpotFollow(
        RoutingId sourceNodeRid,
        ulong sourceNodeGeneration,
        string? sourceSpotId,
        string targetSpotId,
        byte previousHop,
        bool hasMetadata,
        ZLinkSpotMessageFollow route
    ) =>
        ServiceWireCodec.EncodeInstanceSpotFollow55Header(
            new ServiceWireCodec.InstanceSpotFollow55(
                hasMetadata ? (byte)ServiceWireConstants.Flag.Metadata : (byte)0,
                default,
                default,
                new(sourceNodeGeneration),
                new(sourceNodeRid),
                new(string.IsNullOrEmpty(sourceSpotId) ? null : sourceSpotId),
                new(checked((byte)(previousHop + 1))),
                new(
                    new(new(targetSpotId), new(route.ObjectGeneration)),
                    new(route.TargetNodeRid),
                    new(route.TargetNodeGeneration),
                    new(route.TargetAuthorityOwnerGeneration),
                    new(checked((ulong)route.TargetOwner.LeaseGeneration))
                ),
                default,
                default
            ),
            ServiceWireCodec.DecodeContext.Empty
        );

    internal static byte[] EncodeInstanceSpotActivation(
        InstanceSpotActivationOperation operation,
        ReadOnlyMemory<byte> metadata,
        long payloadBytes
    )
    {
        var target = operation.Target;
        return EncodeInstanceSpot(
            new Pb.InstanceRouteV1
            {
                Case2 = new()
                {
                    TargetNodeRid = ByteString.CopyFrom(target.TargetNodeRid.ToBytes()),
                    TargetNodeGeneration = target.TargetNodeGeneration,
                    TargetSpotId = target.TargetSpotId,
                    TargetMeshName = target.MeshName,
                    StableType = target.StableType,
                    TargetDescriptorVersion = target.DescriptorVersion,
                    DeadlineUnixMs = operation.DeadlineUnixMs,
                },
            },
            operation.SourceNodeGeneration,
            operation.SourceNodeRid,
            operation.SourceSpotId,
            operation.OperationId,
            operation.IsRequest,
            operation.ReplyRouteId,
            metadata,
            payloadBytes
        );
    }

    private static byte[] EncodeInstanceSpot(
        Pb.InstanceRouteV1 route,
        ulong sourceNodeGeneration,
        RoutingId sourceNodeRid,
        string sourceSpotId,
        MeshOperationId operationId,
        bool request,
        ulong replyRouteId,
        ReadOnlyMemory<byte> metadata,
        long payloadBytes
    )
    {
        var body = new Pb.InstanceSpot
        {
            Route = route,
            SourceNodeGeneration = sourceNodeGeneration,
            SourceNodeRid = ByteString.CopyFrom(sourceNodeRid.ToBytes()),
            OperationKind = request ? Pb.InstanceOperationKind.Request : Pb.InstanceOperationKind.Send,
            Operation = operationId == default ? null : new() { High = operationId.High, Low = operationId.Low },
            ReplyRoute = request ? new() { ReplyRouteId = replyRouteId } : null,
            Metadata = ZLinkInstanceActivationRecoveryCodec.ToWireMetadata(metadata),
            PayloadDescriptor = FrameworkMultipartDescriptor(),
        };
        if (!string.IsNullOrEmpty(sourceSpotId))
            body.SourceSpotId = sourceSpotId;
        var wire = new Pb.ServiceRecord { InstanceSpot = body };
        var context = new ValidatorContext { FrameCount = 2, PayloadBytes = payloadBytes };
        if (ServiceWireValidator.Validate(wire, context) is { } error)
            throw new ArgumentException($"Invalid Instance Spot record at {error.Field} ({error.Rule}).");
        return wire.ToByteArray();
    }

    internal static bool TryDecodeInstanceSpotActivation(
        ReadOnlySpan<byte> bytes,
        out InstanceSpotActivationRecord record,
        out DecodeError error
    )
    {
        record = default;
        if (!TryDecodeServiceRecord(bytes, 2, out var wire, out error, payloadBytes: 0))
            return false;
        if (wire.InstanceSpot is { } instance && TryProjectInstanceSpotActivation(instance, out record))
            return true;
        error = DecodeError.UnknownCommand;
        return false;
    }

    internal static bool TryProjectInstanceSpotActivation(
        Pb.InstanceSpot wire,
        out InstanceSpotActivationRecord record
    )
    {
        record = default;
        if (wire.Route.Case2 is not { } route)
            return false;

        record = new InstanceSpotActivationRecord(
            new InstanceSpotActivationOperation(
                new InstanceSpotActivationTarget(
                    route.TargetMeshName,
                    RoutingId.From(route.TargetNodeRid.Span),
                    route.TargetNodeGeneration,
                    route.TargetSpotId,
                    route.StableType,
                    route.TargetDescriptorVersion
                ),
                RoutingId.From(wire.SourceNodeRid.Span),
                wire.SourceNodeGeneration,
                wire.SourceSpotId,
                new(wire.Operation.High, wire.Operation.Low),
                wire.OperationKind == Pb.InstanceOperationKind.Request,
                wire.ReplyRoute?.ReplyRouteId ?? 0,
                route.DeadlineUnixMs
            ),
            wire.Metadata is not null
        );
        return true;
    }

    internal static byte[] EncodeUserSpotCreate(UserSpotCreateOperation operation)
    {
        ValidateOperationIdentity(
            operation.Correlation,
            operation.OperationId,
            operation.SourceNodeRid,
            operation.SourceNodeGeneration,
            operation.DeadlineUnixMs
        );
        if (
            !ZLinkSpotId.IsValid(operation.SpotId)
            || string.IsNullOrWhiteSpace(operation.StableType)
        )
            throw new ArgumentOutOfRangeException(nameof(operation));
        ValidateReservation(operation.Reservation);
        return ServiceWirePilotCodec.EncodeUserSpotCreate47(
            new(
                operation.Correlation,
                ToGenerated(operation.OperationId),
                operation.SourceNodeRid.ToBytes().ToArray(),
                operation.SourceNodeGeneration,
                operation.SpotId,
                operation.StableType,
                ToGenerated(operation.Reservation),
                operation.DeadlineUnixMs
            )
        );
    }

    internal static byte[] EncodeUserSpotClose(UserSpotCloseOperation operation)
    {
        ValidateOperationIdentity(
            operation.Correlation,
            operation.OperationId,
            operation.SourceNodeRid,
            operation.SourceNodeGeneration,
            operation.DeadlineUnixMs
        );
        ValidateCloseFence(operation.Target);
        return ServiceWirePilotCodec.EncodeUserSpotClose48(
            new(
                operation.Correlation,
                ToGenerated(operation.OperationId),
                operation.SourceNodeRid.ToBytes().ToArray(),
                operation.SourceNodeGeneration,
                ToGenerated(operation.Target),
                operation.DeadlineUnixMs
            )
        );
    }

    internal static byte[] EncodeActorCreate(ActorCreateOperation operation)
    {
        ValidateOperationIdentity(
            operation.Correlation,
            operation.OperationId,
            operation.SourceNodeRid,
            operation.SourceNodeGeneration,
            operation.DeadlineUnixMs
        );
        if (
            string.IsNullOrEmpty(operation.ActorId)
            || string.IsNullOrWhiteSpace(operation.StableType)
        )
            throw new ArgumentOutOfRangeException(nameof(operation));
        ValidateReservation(operation.Reservation);
        return ServiceWirePilotCodec.EncodeActorCreate49(
            new(
                operation.Correlation,
                ToGenerated(operation.OperationId),
                operation.SourceNodeRid.ToBytes().ToArray(),
                operation.SourceNodeGeneration,
                operation.ActorId,
                operation.StableType,
                ToGenerated(operation.Reservation),
                operation.DeadlineUnixMs
            )
        );
    }

    internal static bool TryDecodeActorCreateOperation(
        ReadOnlySpan<byte> bytes,
        out ActorCreateOperationRecord record,
        out DecodeError error
    )
    {
        record = default;
        if (!TryDecodePrefix(bytes, out var command, out var flags, out error))
            return false;
        return TryDecodeActorCreateOperation(bytes, command, flags, out record, out error);
    }

    internal static bool TryDecodeActorCreateOperation(
        ReadOnlySpan<byte> bytes,
        ServiceWireConstants.Command command,
        ServiceWireConstants.Flag flags,
        out ActorCreateOperationRecord record,
        out DecodeError error
    )
    {
        record = default;
        if (
            !TryDecodeGenerated(
                bytes,
                command,
                flags,
                ServiceWireConstants.Command.ActorCreate,
                ServiceWirePilotCodec.DecodeActorCreate49,
                out var generated,
                out error
            )
        )
            return false;
        if (generated.DeadlineUnixMs > long.MaxValue)
        {
            error = DecodeError.InvalidField;
            return false;
        }
        record = new ActorCreateOperationRecord(
            new ActorCreateOperation(
                generated.Correlation,
                FromGenerated(generated.Operation),
                RoutingId.From(generated.SourceNodeRid),
                generated.SourceNodeGeneration,
                generated.ActorId,
                generated.StableType,
                FromGenerated(generated.Reservation),
                generated.DeadlineUnixMs
            )
        );
        return true;
    }

    internal static bool TryDecodeUserSpotOperation(
        ReadOnlySpan<byte> bytes,
        out UserSpotOperationRecord record,
        out DecodeError error
    )
    {
        record = default;
        if (!TryDecodePrefix(bytes, out var command, out var flags, out error))
            return false;
        return TryDecodeUserSpotOperation(bytes, command, flags, out record, out error);
    }

    internal static bool TryDecodeUserSpotOperation(
        ReadOnlySpan<byte> bytes,
        ServiceWireConstants.Command command,
        ServiceWireConstants.Flag flags,
        out UserSpotOperationRecord record,
        out DecodeError error
    )
    {
        record = default;
        if (command == ServiceWireConstants.Command.UserSpotCreate)
        {
            if (
                !TryDecodeGenerated(
                    bytes,
                    command,
                    flags,
                    command,
                    ServiceWirePilotCodec.DecodeUserSpotCreate47,
                    out var generated,
                    out error
                )
            )
                return false;
            if (generated.DeadlineUnixMs > long.MaxValue)
            {
                error = DecodeError.InvalidField;
                return false;
            }
            record = new UserSpotOperationRecord(
                command,
                new UserSpotCreateOperation(
                    generated.Correlation,
                    FromGenerated(generated.Operation),
                    RoutingId.From(generated.SourceNodeRid),
                    generated.SourceNodeGeneration,
                    generated.SpotId,
                    generated.StableType,
                    FromGenerated(generated.Reservation),
                    generated.DeadlineUnixMs
                ),
                default
            );
            return true;
        }
        if (command == ServiceWireConstants.Command.UserSpotClose)
        {
            if (
                !TryDecodeGenerated(
                    bytes,
                    command,
                    flags,
                    command,
                    ServiceWirePilotCodec.DecodeUserSpotClose48,
                    out var generated,
                    out error
                )
            )
                return false;
            if (generated.DeadlineUnixMs > long.MaxValue)
            {
                error = DecodeError.InvalidField;
                return false;
            }
            record = new UserSpotOperationRecord(
                command,
                default,
                new UserSpotCloseOperation(
                    generated.Correlation,
                    FromGenerated(generated.Operation),
                    RoutingId.From(generated.SourceNodeRid),
                    generated.SourceNodeGeneration,
                    FromGenerated(generated.Target),
                    generated.DeadlineUnixMs
                )
            );
            return true;
        }
        error = DecodeError.UnknownCommand;
        return false;
    }

    internal static byte[] EncodeRouteAdmission(
        ServiceWireConstants.Command command,
        AdmissionRecord descriptor
    ) => EncodeRouteAdmission(command, descriptor.Descriptor
        ?? throw new ArgumentException("A route admission descriptor is required.", nameof(descriptor)));

    internal static byte[] EncodeRouteAdmission(
        ServiceWireConstants.Command command,
        string meshName,
        string advertisedEndpoint,
        ulong lifecycleGeneration,
        ulong descriptorRevision,
        IReadOnlyDictionary<string, uint> channels,
        byte objectRole = 0,
        byte runtimeState = 1,
        string securityIdentity = ZLinkServiceSecurityIdentity.Plaintext
    )
    {
        var descriptor = new Pb.RouteMeshAdmission
        {
            MeshName = meshName,
            SecurityIdentity = securityIdentity,
            AdvertisedEndpoint = advertisedEndpoint,
            LifecycleGeneration = lifecycleGeneration,
            DescriptorRevision = descriptorRevision,
            Channels = new(),
            Extension = new()
            {
                RuntimeState = (Pb.RuntimeState)(runtimeState + 1),
                ApplicationVersion = 0,
                SpotTypes = new(),
                StatefulCapabilities = new(),
                ProtocolCapabilities = new() { Items = { ServiceWireValidator.CONSTANTS.requiredCapability } },
                ObjectRole = (Pb.ObjectRole)(objectRole + 1),
                PlacementWeight = ZLinkSpotNodeRegistration.DefaultPlacementWeight,
                ActiveCapacityLimit = (uint)ServiceWireConstants.NodeActiveCapacityDefault,
                PendingCapacityLimit = (uint)ServiceWireConstants.NodePendingCapacityDefault,
                ActiveCapacityUsed = 0,
                PendingCapacityUsed = 0,
            },
        };
        foreach (var (name, weight) in channels.OrderBy(
            static entry => entry.Key, ZLinkMeshMetadataCodec.Utf8ByteComparer))
        {
            descriptor.Channels.Items.Add(new Pb.ChannelEntry { ChannelName = name, Weight = weight });
        }
        return EncodeRouteAdmission(command, descriptor);
    }

    private static byte[] EncodeRouteAdmission(
        ServiceWireConstants.Command command,
        Pb.RouteMeshAdmission descriptor
    )
    {
        var admission = new Pb.ServiceAdmission { Case1 = new() { RouteMesh = descriptor } };
        var wire = command switch
        {
            ServiceWireConstants.Command.Hello => new Pb.ServiceRecord
            {
                Hello = new() { WireMajor = ServiceWireValidator.CONSTANTS.wireMajor, Admission = admission },
            },
            ServiceWireConstants.Command.Admit => new Pb.ServiceRecord { Admit = new() { Admission = admission } },
            ServiceWireConstants.Command.Update => new Pb.ServiceRecord { Update = new() { Admission = admission } },
            _ => throw new ArgumentOutOfRangeException(nameof(command)),
        };
        if (ServiceWireValidator.Validate(wire, new ValidatorContext { FrameCount = 1 }) is { } error)
            throw new ArgumentException($"Invalid RouteMesh admission at {error.Field} ({error.Rule}).");
        return wire.ToByteArray();
    }

    internal static bool TryDecodeRouteAdmission(
        ReadOnlySpan<byte> bytes,
        out ServiceWireConstants.Command command,
        out AdmissionRecord admission,
        out DecodeError error
    )
    {
        command = default;
        admission = default;
        if (!TryDecodeServiceRecord(bytes, 1, out var wire, out error))
            return false;
        command = (ServiceWireConstants.Command)wire.CommandCase;
        if (TryProjectRouteAdmission(wire, out admission))
            return true;
        error = DecodeError.UnknownCommand;
        return false;
    }

    internal static bool TryProjectRouteAdmission(Pb.ServiceRecord wire, out AdmissionRecord admission)
    {
        admission = default;
        var descriptor = (wire.Hello?.Admission ?? wire.Admit?.Admission ?? wire.Update?.Admission)
            ?.Case1?.RouteMesh;
        if (descriptor is null)
            return false;

        var extension = descriptor.Extension;
        admission = new AdmissionRecord(
            descriptor.MeshName,
            descriptor.SecurityIdentity,
            ZLinkEndpointNotation.Normalize(descriptor.AdvertisedEndpoint),
            descriptor.LifecycleGeneration,
            descriptor.DescriptorRevision,
            descriptor.Channels.Items.ToDictionary(
                static channel => channel.ChannelName,
                static channel => channel.Weight,
                StringComparer.Ordinal
            ),
            checked((byte)(extension.RuntimeState - Pb.RuntimeState.Preparing)),
            extension.ApplicationVersion,
            checked((byte)(extension.ObjectRole - Pb.ObjectRole.None)),
            extension.PlacementWeight,
            extension.ActiveCapacityLimit,
            extension.PendingCapacityLimit,
            extension.ActiveCapacityUsed,
            extension.PendingCapacityUsed,
            descriptor
        );
        return true;
    }

    internal static byte[] EncodeApplicationReply(
        ulong correlation,
        RequestResult terminal,
        uint failureCode,
        long? payloadBytes
    )
    {
        var reply = new Pb.Reply
        {
            Correlation = correlation,
            TerminalResult = (Pb.RequestTerminalResult)((int)terminal + 1),
            Tail = new() { OtherwiseCase = new() },
            PayloadDescriptor = payloadBytes.HasValue ? FrameworkMultipartDescriptor() : null,
        };
        if (failureCode != 0)
            reply.FailureCode = (Pb.FrameworkErrorCode)(failureCode + 1);
        var wire = new Pb.ServiceRecord { Reply = reply };
        var context = new ValidatorContext
        {
            FrameCount = payloadBytes.HasValue ? 2 : 1,
            PayloadBytes = payloadBytes,
            OriginalOperationKind = (int)Pb.MeshOperationKind.InstanceSpotRequest,
        };
        if (ServiceWireValidator.Validate(wire, context) is { } error)
            throw new ArgumentException($"Invalid application reply at {error.Field} ({error.Rule}).");
        return wire.ToByteArray();
    }

    internal static bool TryDecodeApplicationReply(
        IReadOnlyList<Message> parts,
        out ReplyRecord reply
    )
    {
        reply = default;
        if (parts.Count == 0 || !TryDecodeServiceRecord(
            parts[0].AsReadOnlySpan(), parts.Count, out var wire, out _,
            parts.Count == 2 ? parts[1].Size : null,
            originalOperationKind: Pb.MeshOperationKind.InstanceSpotRequest)
            || wire.Reply is not { Tail.OtherwiseCase: not null } body
            || (body.PayloadDescriptor is { } descriptor && !IsFrameworkMultipartDescriptor(descriptor)))
            return false;

        reply = new ReplyRecord(
            body.Correlation,
            (int)body.TerminalResult - 1,
            body.HasFailureCode ? (uint)body.FailureCode - 1 : 0,
            []
        );
        return true;
    }

    private static Pb.PayloadDescriptor FrameworkMultipartDescriptor() => new()
    {
        PacketName = ServiceWireConstants.FrameworkMultipartPacketName,
        ContentType = ServiceWireConstants.FrameworkMultipartContentType,
    };

    internal static bool IsFrameworkMultipartDescriptor(Pb.PayloadDescriptor descriptor) =>
        descriptor.PacketName == ServiceWireConstants.FrameworkMultipartPacketName
        && descriptor.ContentType == ServiceWireConstants.FrameworkMultipartContentType;

    internal static bool TryDecodeServiceRecord(
        ReadOnlySpan<byte> head,
        int frameCount,
        out Pb.ServiceRecord wire,
        out DecodeError error,
        long? payloadBytes = null,
        Pb.MeshOperationKind? originalOperationKind = null
    )
    {
        try
        {
            wire = Pb.ServiceRecord.Parser.ParseFrom(head);
        }
        catch (InvalidProtocolBufferException)
        {
            wire = null!;
            error = DecodeError.TruncatedField;
            return false;
        }

        var context = new ValidatorContext
        {
            FrameCount = frameCount,
            PayloadBytes = payloadBytes,
            OriginalOperationKind = (int?)originalOperationKind,
        };
        error = ServiceWireValidator.Validate(wire, context) is null
            ? DecodeError.None
            : DecodeError.InvalidField;
        return error == DecodeError.None;
    }

    internal static byte[] EncodeText(string value)
    {
        var bytes = new byte[TextLength(value)];
        WriteText(bytes, value);
        return bytes;
    }

    private static int TextLength(string value)
    {
        ArgumentException.ThrowIfNullOrEmpty(value);
        if (value.Contains('\0'))
            throw new ArgumentException("Text must not contain NUL.", nameof(value));
        var count = StrictUtf8.GetByteCount(value);
        if (count is 0 or > byte.MaxValue)
            throw new ArgumentOutOfRangeException(nameof(value));
        return count + 1;
    }

    private static void WriteText(Span<byte> bytes, string value)
    {
        bytes[0] = checked((byte)(bytes.Length - 1));
        StrictUtf8.GetBytes(value, bytes[1..]);
    }

    private static void ValidateOperationIdentity(
        ulong correlation,
        MeshOperationId operationId,
        RoutingId sourceNodeRid,
        ulong sourceNodeGeneration,
        ulong deadlineUnixMs
    )
    {
        if (
            correlation == 0
            || (operationId.High == 0 && operationId.Low == 0)
            || sourceNodeRid.IsEmpty
            || sourceNodeGeneration == 0
            || deadlineUnixMs is 0 or > long.MaxValue
        )
            throw new ArgumentOutOfRangeException(nameof(correlation));
    }

    private static void ValidateReservation(ObjectReservationFence reservation)
    {
        if (
            string.IsNullOrWhiteSpace(reservation.ReservationId)
            || string.IsNullOrWhiteSpace(reservation.ExpectedStoreVersion)
            || reservation.ObjectGeneration == 0
            || reservation.AuthorityOwnerGeneration == 0
            || reservation.TargetNodeRid.IsEmpty
            || reservation.TargetNodeGeneration == 0
            || string.IsNullOrWhiteSpace(reservation.TargetOwnerId)
            || reservation.TargetOwnerLeaseGeneration == 0
            || reservation.PendingCapacityDelta == 0
        )
            throw new ArgumentOutOfRangeException(nameof(reservation));
    }

    private static void ValidateCloseFence(UserSpotCloseFence target)
    {
        if (
            !ZLinkSpotId.IsValid(target.SpotId)
            || target.ObjectGeneration == 0
            || target.TargetNodeRid.IsEmpty
            || target.TargetNodeGeneration == 0
            || target.AuthorityOwnerGeneration == 0
            || string.IsNullOrWhiteSpace(target.ExpectedStoreVersion)
        )
            throw new ArgumentOutOfRangeException(nameof(target));
    }

    private static ServiceWirePilotCodec.ObjectReservationFence ToGenerated(
        ObjectReservationFence value
    ) =>
        new(
            value.ReservationId,
            value.ExpectedStoreVersion,
            value.ObjectGeneration,
            value.AuthorityOwnerGeneration,
            value.TargetNodeRid.ToBytes().ToArray(),
            value.TargetNodeGeneration,
            value.TargetOwnerId,
            value.TargetOwnerLeaseGeneration,
            value.PendingCapacityDelta
        );

    private static ObjectReservationFence FromGenerated(
        ServiceWirePilotCodec.ObjectReservationFence value
    ) =>
        new(
            value.ReservationId,
            value.ExpectedStoreVersion,
            value.ObjectGeneration,
            value.AuthorityOwnerGeneration,
            RoutingId.From(value.TargetNodeRid),
            value.TargetNodeGeneration,
            value.TargetOwnerId,
            value.TargetOwnerLeaseGeneration,
            value.PendingCapacityDelta
        );

    private static ServiceWirePilotCodec.UserSpotCloseFenceV1 ToGenerated(
        UserSpotCloseFence value
    ) =>
        new(
            value.SpotId,
            value.ObjectGeneration,
            value.TargetNodeRid.ToBytes().ToArray(),
            value.TargetNodeGeneration,
            value.AuthorityOwnerGeneration,
            value.ExpectedStoreVersion
        );

    private static UserSpotCloseFence FromGenerated(
        ServiceWirePilotCodec.UserSpotCloseFenceV1 value
    ) =>
        new(
            value.SpotId,
            value.ObjectGeneration,
            RoutingId.From(value.TargetNodeRid),
            value.TargetNodeGeneration,
            value.ExpectedAuthorityOwnerGeneration,
            value.ExpectedStoreVersion
        );

    private static void WriteOperationId(WireWriter writer, MeshOperationId operationId)
    {
        writer.U64(operationId.High);
        writer.U64(operationId.Low);
    }

    private static bool TryReadOperationId(ref WireReader reader, out MeshOperationId operationId)
    {
        operationId = default;
        if (!reader.TryU64(out var high) || !reader.TryU64(out var low) || (high == 0 && low == 0))
            return false;
        operationId = new MeshOperationId(high, low);
        return true;
    }

    private static bool TryDecodeGenerated<T>(
        ReadOnlySpan<byte> bytes,
        ServiceWireConstants.Command expectedCommand,
        Func<byte[], T> decode,
        out T value,
        out DecodeError error
    )
    {
        value = default!;
        if (!TryDecodePrefix(bytes, out var command, out var flags, out error))
            return false;
        return TryDecodeGenerated(
            bytes,
            command,
            flags,
            expectedCommand,
            decode,
            out value,
            out error
        );
    }

    private static bool TryDecodeGenerated<T>(
        ReadOnlySpan<byte> bytes,
        ServiceWireConstants.Command command,
        ServiceWireConstants.Flag flags,
        ServiceWireConstants.Command expectedCommand,
        Func<byte[], T> decode,
        out T value,
        out DecodeError error
    )
    {
        value = default!;
        if (command != expectedCommand)
        {
            error = DecodeError.UnknownCommand;
            return false;
        }
        if (flags != ServiceWireConstants.Flag.None)
        {
            error = DecodeError.ForbiddenFlag;
            return false;
        }
        try
        {
            value = decode(bytes.ToArray());
            error = DecodeError.None;
            return true;
        }
        catch (Exception exception) when (TryClassifyGeneratedDecodeFailure(exception, out error))
        {
            return false;
        }
    }

    private static bool TryClassifyGeneratedDecodeFailure(
        Exception exception,
        out DecodeError error
    )
    {
        switch (exception)
        {
            case EndOfStreamException:
                error = DecodeError.TruncatedField;
                return true;
            case InvalidDataException invalid:
                error = invalid.Message.Contains("trailing", StringComparison.OrdinalIgnoreCase)
                    ? DecodeError.TrailingByte
                    : DecodeError.InvalidField;
                return true;
            case ArgumentException or OverflowException or IndexOutOfRangeException:
                error = DecodeError.InvalidField;
                return true;
            default:
                error = DecodeError.None;
                return false;
        }
    }

    private static byte[] Prefix(
        ServiceWireConstants.Command command,
        ServiceWireConstants.Flag flags,
        int bodyLength
    )
    {
        var bytes = new byte[5 + bodyLength];
        WritePrefix(bytes, command, flags);
        return bytes;
    }

    private static void WritePrefix(
        Span<byte> bytes,
        ServiceWireConstants.Command command,
        ServiceWireConstants.Flag flags
    )
    {
        bytes[0] = ServiceWireConstants.Magic0;
        bytes[1] = ServiceWireConstants.Magic1;
        bytes[2] = ServiceWireConstants.WireMajor;
        bytes[3] = (byte)command;
        bytes[4] = (byte)flags;
    }

    internal static bool TryDecodePrefix(
        ReadOnlySpan<byte> bytes,
        out ServiceWireConstants.Command command,
        out ServiceWireConstants.Flag flags,
        out DecodeError error
    )
    {
        command = default;
        flags = default;
        if (bytes.Length < 5)
        {
            error = DecodeError.TruncatedField;
            return false;
        }
        if (bytes[0] != ServiceWireConstants.Magic0 || bytes[1] != ServiceWireConstants.Magic1)
        {
            error = DecodeError.InvalidMagic;
            return false;
        }
        if (bytes[2] != ServiceWireConstants.WireMajor)
        {
            error = DecodeError.UnsupportedVersion;
            return false;
        }

        command = (ServiceWireConstants.Command)bytes[3];
        flags = (ServiceWireConstants.Flag)bytes[4];
        error = DecodeError.None;
        return true;
    }

    private static bool TryDecodeText(
        ReadOnlySpan<byte> bytes,
        out string value,
        out int consumed,
        out DecodeError error
    )
    {
        value = string.Empty;
        consumed = 0;
        if (bytes.Length < 1)
        {
            error = DecodeError.TruncatedField;
            return false;
        }
        var count = bytes[0];
        if (count == 0)
        {
            error = DecodeError.InvalidField;
            return false;
        }
        if (bytes.Length < count + 1)
        {
            error = DecodeError.TruncatedField;
            return false;
        }
        var content = bytes.Slice(1, count);
        if (content.IndexOf((byte)0) >= 0)
        {
            error = DecodeError.InvalidField;
            return false;
        }
        try
        {
            value = StrictUtf8.GetString(content);
        }
        catch (DecoderFallbackException)
        {
            error = DecodeError.InvalidField;
            return false;
        }
        consumed = count + 1;
        error = DecodeError.None;
        return true;
    }

    private sealed class WireWriter
    {
        private readonly List<byte> _bytes = new();
        internal int Count => _bytes.Count;

        internal void U8(byte value) => _bytes.Add(value);

        internal void U16(ushort value)
        {
            _bytes.Add((byte)(value >> 8));
            _bytes.Add((byte)value);
        }

        internal void U32(uint value)
        {
            _bytes.Add((byte)(value >> 24));
            _bytes.Add((byte)(value >> 16));
            _bytes.Add((byte)(value >> 8));
            _bytes.Add((byte)value);
        }

        internal void U64(ulong value)
        {
            U32((uint)(value >> 32));
            U32((uint)value);
        }

        internal void Text8(string value) => Bytes(EncodeText(value));

        internal void Rid(RoutingId value)
        {
            if (value.IsEmpty)
                throw new ArgumentException("Routing id is required.", nameof(value));
            U8(checked((byte)value.Size));
            Bytes(value.ToBytes());
        }

        internal void Text16(string value, bool requireNonEmpty)
        {
            ArgumentNullException.ThrowIfNull(value);
            if (requireNonEmpty)
                ArgumentException.ThrowIfNullOrEmpty(value);
            if (value.Contains('\0'))
                throw new ArgumentException("Text must not contain NUL.", nameof(value));
            var encoded = Encoding.UTF8.GetBytes(value);
            if (encoded.Length > ushort.MaxValue)
                throw new ArgumentOutOfRangeException(nameof(value));
            U16((ushort)encoded.Length);
            Bytes(encoded);
        }

        internal void Bytes(ReadOnlySpan<byte> value) => _bytes.AddRange(value);

        internal byte[] ToArray() => _bytes.ToArray();

        internal void CopyTo(Span<byte> destination) =>
            System.Runtime.InteropServices.CollectionsMarshal.AsSpan(_bytes).CopyTo(destination);
    }

    private ref struct WireReader
    {
        private ReadOnlySpan<byte> _bytes;
        private int _offset;

        internal WireReader(ReadOnlySpan<byte> bytes)
        {
            _bytes = bytes;
            _offset = 0;
            Truncated = false;
        }

        internal int Remaining => _bytes.Length - _offset;
        internal bool Truncated { get; private set; }

        internal void MarkTruncated() => Truncated = true;

        internal bool TryU8(out byte value)
        {
            if (Remaining < 1)
            {
                Truncated = true;
                value = 0;
                return false;
            }
            value = _bytes[_offset++];
            return true;
        }

        internal bool TryU16(out ushort value)
        {
            if (Remaining < sizeof(ushort))
            {
                Truncated = true;
                value = 0;
                return false;
            }
            value = BinaryPrimitives.ReadUInt16BigEndian(_bytes[_offset..]);
            _offset += sizeof(ushort);
            return true;
        }

        internal bool TryU32(out uint value)
        {
            if (Remaining < sizeof(uint))
            {
                Truncated = true;
                value = 0;
                return false;
            }
            value = BinaryPrimitives.ReadUInt32BigEndian(_bytes[_offset..]);
            _offset += sizeof(uint);
            return true;
        }

        internal bool TryU64(out ulong value)
        {
            if (Remaining < sizeof(ulong))
            {
                Truncated = true;
                value = 0;
                return false;
            }
            value = BinaryPrimitives.ReadUInt64BigEndian(_bytes[_offset..]);
            _offset += sizeof(ulong);
            return true;
        }

        internal bool TrySlice(int length, out ReadOnlySpan<byte> value)
        {
            if (length < 0 || Remaining < length)
            {
                Truncated = true;
                value = default;
                return false;
            }
            value = _bytes.Slice(_offset, length);
            _offset += length;
            return true;
        }

        internal bool TryText8(out string value)
        {
            if (!TryU8(out var length) || length == 0)
            {
                value = string.Empty;
                return false;
            }
            return TryUtf8(length, out value);
        }

        internal bool TryOptionalText8(out string? value)
        {
            if (!TryU8(out var length))
            {
                value = null;
                return false;
            }
            if (length == 0)
            {
                value = null;
                return true;
            }
            if (!TryUtf8(length, out var decoded))
            {
                value = null;
                return false;
            }
            value = decoded;
            return true;
        }

        internal bool TryRid(out RoutingId value)
        {
            if (!TryU8(out var length) || length == 0 || !TrySlice(length, out var encoded))
            {
                value = default;
                return false;
            }
            value = RoutingId.From(encoded);
            return true;
        }

        internal bool TryText16(out string value, bool requireNonEmpty)
        {
            if (!TryU16(out var length) || (requireNonEmpty && length == 0))
            {
                value = string.Empty;
                return false;
            }
            return TryUtf8(length, out value);
        }

        private bool TryUtf8(int length, out string value)
        {
            if (!TrySlice(length, out var encoded) || encoded.IndexOf((byte)0) >= 0)
            {
                value = string.Empty;
                return false;
            }
            try
            {
                value = StrictUtf8.GetString(encoded);
                return true;
            }
            catch (DecoderFallbackException)
            {
                value = string.Empty;
                return false;
            }
        }
    }
}
