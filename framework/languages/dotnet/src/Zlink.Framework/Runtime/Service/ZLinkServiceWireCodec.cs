using System.Buffers.Binary;
using System.Text;
using Systems.Zlink.Framework.Runtime.Protocol;
using Zlink.Framework.Runtime.Configuration;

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
        IReadOnlyDictionary<byte, byte[]> ExtensionFields,
        byte[] DescriptorBytes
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
        bool hasMetadata
    )
    {
        var body = new WireWriter();
        body.Bytes(
            ServiceWireCodec.EncodeInstanceRouteV1(route, ServiceWireCodec.DecodeContext.Empty)
        );
        body.U64(sourceNodeGeneration);
        body.Rid(sourceNodeRid);
        WriteOptionalText8(body, sourceSpotId);
        body.U8(
            request
                ? (byte)ServiceWireCodec.InstanceOperationKind.Request
                : (byte)ServiceWireCodec.InstanceOperationKind.Send
        );
        body.U64(request ? operationId.High : 0);
        body.U64(request ? operationId.Low : 0);
        if (request)
            body.U64(operationId.Low);
        var result = Prefix(
            ServiceWireConstants.Command.InstanceSpot,
            hasMetadata ? ServiceWireConstants.Flag.Metadata : ServiceWireConstants.Flag.None,
            body.Count
        );
        body.CopyTo(result.AsSpan(5));
        return result;
    }

    internal static bool TryDecodeInstanceSpotReady(
        ReadOnlySpan<byte> bytes,
        out StatefulRecord record,
        out RoutingId sourceNodeRid
    )
    {
        record = default;
        sourceNodeRid = default;
        if (
            !TryDecodePrefix(bytes, out var command, out var flags, out _)
            || command != ServiceWireConstants.Command.InstanceSpot
            || (flags & ~ServiceWireConstants.Flag.Metadata) != 0
        )
            return false;
        var reader = new WireReader(bytes[5..]);
        if (
            !reader.TryU8(out var kind)
            || kind != (byte)ServiceWireCodec.InstanceRouteKind.Ready
            || !reader.TryU16(out var length)
            || !reader.TrySlice(length, out var routeBody)
        )
            return false;
        ServiceWireCodec.InstanceRouteV1Case0 route;
        try
        {
            route = (ServiceWireCodec.InstanceRouteV1Case0)
                ServiceWireCodec.DecodeInstanceRouteV1(
                    bytes.Slice(5, length + 3).ToArray(),
                    ServiceWireCodec.DecodeContext.Empty
                );
        }
        catch (Exception error) when (error is InvalidDataException or EndOfStreamException)
        {
            return false;
        }
        if (
            !reader.TryU64(out var sourceGeneration)
            || sourceGeneration == 0
            || !reader.TryRid(out sourceNodeRid)
            || !reader.TryOptionalText8(out var sourceSpot)
            || !reader.TryU8(out var operationKind)
            || (
                operationKind != (byte)ServiceWireCodec.InstanceOperationKind.Send
                && operationKind != (byte)ServiceWireCodec.InstanceOperationKind.Request
            )
            || !reader.TryU64(out var operationHigh)
            || !reader.TryU64(out var operationLow)
        )
            return false;
        var request = operationKind == (byte)ServiceWireCodec.InstanceOperationKind.Request;
        if (
            request
                ? operationHigh == 0 && operationLow == 0
                : operationHigh != 0 || operationLow != 0
        )
            return false;
        var operation = new MeshOperationId(operationHigh, operationLow);
        ulong correlation = 0;
        if (
            request && (!reader.TryU64(out correlation) || correlation == 0)
            || reader.Remaining != 0
        )
            return false;
        record = new StatefulRecord(
            request
                ? ServiceWireConstants.Command.SpotRequest
                : ServiceWireConstants.Command.SpotSend,
            correlation,
            operation,
            sourceSpot ?? string.Empty,
            route.TargetSpotId.Value,
            route.Authority.ObjectGeneration.Value,
            default,
            route.TargetNodeRid.RoutingId,
            route.TargetNodeGeneration.Value,
            route.Authority.AuthorityOwnerGeneration.Value,
            route.Authority.LeaseGeneration.Value,
            0,
            (flags & ServiceWireConstants.Flag.Metadata) != 0,
            sourceGeneration,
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

    internal static byte[] EncodeInstanceSpotActivationRecovery(
        InstanceSpotActivationOperation operation,
        ReadOnlyMemory<byte>? metadata,
        IReadOnlyList<ReadOnlyMemory<byte>> payload
    )
    {
        var application = ZLinkApplicationPayloadEnvelopeCodec.EncodeFrameworkMultipart(payload);
        var context = new ServiceWireCodec.DecodeContext(
            null,
            null,
            null,
            application.Length,
            application.Length
        );
        var hasMetadata = metadata is { IsEmpty: false };
        var target = operation.Target;
        return ServiceWireCodec.EncodeDurableInstanceActivationRecoveryV1(
            new ServiceWireCodec.InstanceActivationRecoveryV1(
                new(target.TargetSpotId),
                new(target.StableType),
                new(target.MeshName),
                new(target.TargetNodeRid),
                new(target.TargetNodeGeneration),
                new(target.DescriptorVersion),
                new(operation.SourceNodeRid),
                new(operation.SourceNodeGeneration),
                string.IsNullOrEmpty(operation.SourceSpotId)
                    ? ServiceWireCodec.Bool8.False
                    : ServiceWireCodec.Bool8.True,
                string.IsNullOrEmpty(operation.SourceSpotId) ? null : new(operation.SourceSpotId),
                operation.IsRequest
                    ? ServiceWireCodec.InstanceOperationKind.Request
                    : ServiceWireCodec.InstanceOperationKind.Send,
                new(new(operation.OperationId.High), new(operation.OperationId.Low)),
                operation.IsRequest
                    ? new ServiceWireCodec.InstanceReplyRouteCase1(new(operation.ReplyRouteId))
                    : new ServiceWireCodec.InstanceReplyRouteCase0(),
                new(operation.DeadlineUnixMs),
                hasMetadata ? ServiceWireCodec.Bool8.True : ServiceWireCodec.Bool8.False,
                hasMetadata
                    ? ServiceWireCodec.DecodeMetadataFrame(metadata!.Value.ToArray(), context)
                    : null,
                ServiceWireCodec.DecodeApplicationPayloadEnvelopeV1(application, context)
            ),
            context
        );
    }

    internal static byte[] EncodeInstanceSpotActivation(
        InstanceSpotActivationOperation operation,
        bool hasMetadata
    )
    {
        ValidateInstanceActivation(operation);
        var target = operation.Target;
        var route = new WireWriter();
        route.Rid(target.TargetNodeRid);
        route.U64(target.TargetNodeGeneration);
        route.Text8(target.TargetSpotId);
        route.Text8(target.MeshName);
        route.Text8(target.StableType);
        route.Text8(target.DescriptorVersion);
        route.U64(operation.DeadlineUnixMs);

        var body = new WireWriter();
        body.U8(2);
        body.U16(checked((ushort)route.Count));
        body.Bytes(route.ToArray());
        body.U64(operation.SourceNodeGeneration);
        body.Rid(operation.SourceNodeRid);
        WriteOptionalText8(body, operation.SourceSpotId);
        body.U8(operation.IsRequest ? (byte)2 : (byte)1);
        WriteOperationId(body, operation.OperationId);
        if (operation.IsRequest)
            body.U64(operation.ReplyRouteId);

        var result = Prefix(
            ServiceWireConstants.Command.InstanceSpot,
            hasMetadata ? ServiceWireConstants.Flag.Metadata : ServiceWireConstants.Flag.None,
            body.Count
        );
        body.CopyTo(result.AsSpan(5));
        return result;
    }

    internal static bool TryDecodeInstanceSpotActivation(
        ReadOnlySpan<byte> bytes,
        out InstanceSpotActivationRecord record,
        out DecodeError error
    )
    {
        record = default;
        if (!TryDecodePrefix(bytes, out var command, out var flags, out error))
            return false;
        return TryDecodeInstanceSpotActivation(bytes, command, flags, out record, out error);
    }

    internal static bool TryDecodeInstanceSpotActivation(
        ReadOnlySpan<byte> bytes,
        ServiceWireConstants.Command command,
        ServiceWireConstants.Flag flags,
        out InstanceSpotActivationRecord record,
        out DecodeError error
    )
    {
        record = default;
        if (command != ServiceWireConstants.Command.InstanceSpot)
        {
            error = DecodeError.UnknownCommand;
            return false;
        }
        if ((flags & ~ServiceWireConstants.Flag.Metadata) != 0)
        {
            error = DecodeError.ForbiddenFlag;
            return false;
        }

        var reader = new WireReader(bytes[5..]);
        if (
            !reader.TryU8(out var version)
            || version != 2
            || !reader.TryU16(out var routeLength)
            || !reader.TrySlice(routeLength, out var routeBytes)
        )
        {
            error = reader.Truncated ? DecodeError.TruncatedField : DecodeError.InvalidField;
            return false;
        }
        var route = new WireReader(routeBytes);
        if (
            !route.TryRid(out var targetNodeRid)
            || !route.TryU64(out var targetNodeGeneration)
            || targetNodeGeneration == 0
            || !route.TryText8(out var targetSpotId)
            || !route.TryText8(out var meshName)
            || !route.TryText8(out var stableType)
            || !route.TryText8(out var descriptorVersion)
            || !route.TryU64(out var deadlineUnixMs)
            || deadlineUnixMs is 0 or > long.MaxValue
            || route.Remaining != 0
            || !reader.TryU64(out var sourceNodeGeneration)
            || sourceNodeGeneration == 0
            || !reader.TryRid(out var sourceNodeRid)
            || !reader.TryOptionalText8(out var sourceSpotId)
            || !reader.TryU8(out var operationKind)
            || operationKind is not (1 or 2)
            || !TryReadOperationId(ref reader, out var operationId)
        )
        {
            error =
                reader.Truncated || route.Truncated ? DecodeError.TruncatedField
                : route.Remaining != 0 ? DecodeError.TrailingByte
                : DecodeError.InvalidField;
            return false;
        }
        var request = operationKind == 2;
        ulong replyRouteId = 0;
        if (
            request && (!reader.TryU64(out replyRouteId) || replyRouteId == 0)
            || reader.Remaining != 0
        )
        {
            error =
                reader.Truncated ? DecodeError.TruncatedField
                : reader.Remaining != 0 ? DecodeError.TrailingByte
                : DecodeError.InvalidField;
            return false;
        }

        record = new InstanceSpotActivationRecord(
            new InstanceSpotActivationOperation(
                new InstanceSpotActivationTarget(
                    meshName,
                    targetNodeRid,
                    targetNodeGeneration,
                    targetSpotId,
                    stableType,
                    descriptorVersion
                ),
                sourceNodeRid,
                sourceNodeGeneration,
                sourceSpotId ?? string.Empty,
                operationId,
                request,
                replyRouteId,
                deadlineUnixMs
            ),
            (flags & ServiceWireConstants.Flag.Metadata) != 0
        );
        error = DecodeError.None;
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
    ) =>
        EncodeRouteAdmission(
            command,
            descriptor.MeshName,
            descriptor.AdvertisedEndpoint,
            descriptor.LifecycleGeneration,
            descriptor.DescriptorRevision,
            descriptor.Channels,
            descriptor.ObjectRole,
            descriptor.RuntimeState,
            descriptor.SecurityIdentity
        );

    internal static byte[] EncodeRouteAdmission(
        ServiceWireConstants.Command command,
        string meshName,
        string advertisedEndpoint,
        ulong lifecycleGeneration,
        ulong descriptorRevision,
        IReadOnlyDictionary<string, uint> channels,
        byte objectRole = 0,
        //  descriptor-extension field 1. Schema는 preparing=0·serving=1·
        //  draining=2를 이미 정의하고, admission guard도 field 1을 변경 가능한
        //  것으로 둔다. 기본값 serving을 유지해야 golden fixture가 바이트
        //  동일하게 남는다.
        byte runtimeState = 1,
        string securityIdentity = ZLinkServiceSecurityIdentity.Plaintext
    )
    {
        if (
            command
            is not (
                ServiceWireConstants.Command.Hello
                or ServiceWireConstants.Command.Admit
                or ServiceWireConstants.Command.Update
            )
        )
            throw new ArgumentOutOfRangeException(nameof(command));
        if (lifecycleGeneration == 0)
            throw new ArgumentOutOfRangeException(nameof(lifecycleGeneration));
        if (descriptorRevision == 0)
            throw new ArgumentOutOfRangeException(nameof(descriptorRevision));
        if (objectRole > (byte)ZLinkMeshNodeObjectRole.Server)
            throw new ArgumentOutOfRangeException(nameof(objectRole));
        ArgumentException.ThrowIfNullOrWhiteSpace(securityIdentity);
        ArgumentNullException.ThrowIfNull(channels);

        var body = new WireWriter();
        body.Text8(meshName);
        body.Text8(securityIdentity);
        body.U64(lifecycleGeneration);
        body.U64(descriptorRevision);
        body.Text16(advertisedEndpoint, requireNonEmpty: true);
        var orderedChannels = channels
            .OrderBy(static entry => entry.Key, StringComparer.Ordinal)
            .ToArray();
        if (orderedChannels.Length > ushort.MaxValue)
            throw new ArgumentOutOfRangeException(nameof(channels));
        body.U16((ushort)orderedChannels.Length);
        foreach (var (name, weight) in orderedChannels)
        {
            if (weight > ZLinkSocketConfig.MaximumPeerWeight)
                throw new ArgumentOutOfRangeException(nameof(channels));
            body.Text8(name);
            body.U32(weight);
        }
        body.Bytes(EncodeDescriptorExtension(objectRole, runtimeState));

        var admission = new WireWriter();
        admission.U8(1); // service-topology-kind.routeMesh
        admission.U32(checked((uint)body.Count));
        admission.Bytes(body.ToArray());

        var result = Prefix(command, ServiceWireConstants.Flag.None, admission.Count);
        admission.CopyTo(result.AsSpan(5));
        return result;
    }

    internal static bool TryDecodeRouteAdmission(
        ReadOnlySpan<byte> bytes,
        out ServiceWireConstants.Command command,
        out AdmissionRecord admission,
        out DecodeError error
    )
    {
        admission = default;
        if (!TryDecodePrefix(bytes, out command, out var flags, out error))
            return false;
        if (
            command
            is not (
                ServiceWireConstants.Command.Hello
                or ServiceWireConstants.Command.Admit
                or ServiceWireConstants.Command.Update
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

        var reader = new WireReader(bytes[5..]);
        if (
            !reader.TryU8(out var topology)
            || topology != 1
            || !reader.TryU32(out var bodyLength)
            || bodyLength != reader.Remaining
        )
        {
            error = reader.Truncated ? DecodeError.TruncatedField : DecodeError.InvalidField;
            return false;
        }
        if (
            !reader.TryText8(out var meshName)
            || !reader.TryText8(out var securityIdentity)
            || !reader.TryU64(out var lifecycleGeneration)
            || lifecycleGeneration == 0
            || !reader.TryU64(out var descriptorRevision)
            || descriptorRevision == 0
            || !reader.TryText16(out var endpoint, requireNonEmpty: true)
            || !reader.TryU16(out var channelCount)
        )
        {
            error = reader.Truncated ? DecodeError.TruncatedField : DecodeError.InvalidField;
            return false;
        }

        var channels = new Dictionary<string, uint>(channelCount, StringComparer.Ordinal);
        string? previousChannel = null;
        for (var index = 0; index < channelCount; index++)
        {
            if (
                !reader.TryText8(out var channel)
                || !reader.TryU32(out var weight)
                || weight > ZLinkSocketConfig.MaximumPeerWeight
                || (
                    previousChannel is not null
                    && StringComparer.Ordinal.Compare(previousChannel, channel) >= 0
                )
                || !channels.TryAdd(channel, weight)
            )
            {
                error = reader.Truncated ? DecodeError.TruncatedField : DecodeError.InvalidField;
                return false;
            }
            previousChannel = channel;
        }

        if (
            !TryDecodeDescriptorExtension(
                ref reader,
                out var runtimeState,
                out var applicationVersion,
                out var objectRole,
                out var placementWeight,
                out var activeCapacityLimit,
                out var pendingCapacityLimit,
                out var activeCapacityUsed,
                out var pendingCapacityUsed,
                out var extensionFields
            )
        )
        {
            error = reader.Truncated ? DecodeError.TruncatedField : DecodeError.InvalidField;
            return false;
        }
        if (reader.Remaining != 0)
        {
            error = DecodeError.TrailingByte;
            return false;
        }

        admission = new AdmissionRecord(
            meshName,
            securityIdentity,
            // Accepted from the wire (a peer, potentially another language or
            // an older build); normalize once here so downstream Ordinal
            // endpoint comparisons in ZLinkMeshPeerAdmission and
            // ZLinkManagedMeshNode cannot fail on notation alone.
            ZLinkEndpointNotation.Normalize(endpoint),
            lifecycleGeneration,
            descriptorRevision,
            channels,
            runtimeState,
            applicationVersion,
            objectRole,
            placementWeight,
            activeCapacityLimit,
            pendingCapacityLimit,
            activeCapacityUsed,
            pendingCapacityUsed,
            extensionFields,
            bytes[10..].ToArray()
        );
        error = DecodeError.None;
        return true;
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

    private static void ValidateInstanceActivation(InstanceSpotActivationOperation operation)
    {
        var target = operation.Target;
        if (
            target.TargetNodeRid.IsEmpty
            || target.TargetNodeGeneration == 0
            || !ZLinkSpotId.IsValid(target.TargetSpotId)
            || string.IsNullOrWhiteSpace(target.MeshName)
            || string.IsNullOrWhiteSpace(target.StableType)
            || string.IsNullOrWhiteSpace(target.DescriptorVersion)
            || operation.SourceNodeRid.IsEmpty
            || operation.SourceNodeGeneration == 0
            || operation.OperationId == default
            || operation.DeadlineUnixMs is 0 or > long.MaxValue
            || operation.IsRequest != (operation.ReplyRouteId != 0)
        )
            throw new ArgumentOutOfRangeException(nameof(operation));
    }

    private static void WriteOptionalText8(WireWriter writer, string? value)
    {
        // optional-text8 carries the u8 length itself; length 0 means absent.
        if (string.IsNullOrEmpty(value))
        {
            writer.U8(0);
            return;
        }
        writer.Text8(value);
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

    private static byte[] EncodeDescriptorExtension(byte objectRole, byte runtimeState)
    {
        var fields = new WireWriter();
        fields.Tlv(
            (byte)ServiceWireConstants.DescriptorExtensionField.RuntimeState,
            [runtimeState]
        ); // runtime-state

        var applicationVersion = new byte[sizeof(long)];
        BinaryPrimitives.WriteInt64BigEndian(applicationVersion, 0);
        fields.Tlv(
            (byte)ServiceWireConstants.DescriptorExtensionField.ApplicationVersion,
            applicationVersion
        );

        var capabilities = new WireWriter();
        capabilities.U16(1);
        capabilities.Text8(ServiceWireConstants.RequiredCapability);
        fields.Tlv(
            (byte)ServiceWireConstants.DescriptorExtensionField.ProtocolCapabilities,
            capabilities.ToArray()
        );
        fields.Tlv((byte)ServiceWireConstants.DescriptorExtensionField.ObjectRole, [objectRole]);
        fields.TlvU32(
            (byte)ServiceWireConstants.DescriptorExtensionField.PlacementWeight,
            ZLinkSpotNodeRegistration.DefaultPlacementWeight
        );
        fields.TlvU32(
            (byte)ServiceWireConstants.DescriptorExtensionField.ActiveCapacityLimit,
            (uint)ServiceWireConstants.NodeActiveCapacityDefault
        );
        fields.TlvU32(
            (byte)ServiceWireConstants.DescriptorExtensionField.PendingCapacityLimit,
            (uint)ServiceWireConstants.NodePendingCapacityDefault
        );
        fields.TlvU32((byte)ServiceWireConstants.DescriptorExtensionField.ActiveCapacityUsed, 0);
        fields.TlvU32((byte)ServiceWireConstants.DescriptorExtensionField.PendingCapacityUsed, 0);

        var result = new WireWriter();
        result.U32(checked((uint)fields.Count));
        result.Bytes(fields.ToArray());
        return result.ToArray();
    }

    private static bool TryDecodeDescriptorExtension(
        ref WireReader reader,
        out byte runtimeState,
        out long applicationVersion,
        out byte objectRole,
        out uint placementWeight,
        out uint activeCapacityLimit,
        out uint pendingCapacityLimit,
        out uint activeCapacityUsed,
        out uint pendingCapacityUsed,
        out IReadOnlyDictionary<byte, byte[]> fields
    )
    {
        runtimeState = 0;
        applicationVersion = 0;
        objectRole = 0;
        placementWeight = 0;
        activeCapacityLimit = 0;
        pendingCapacityLimit = 0;
        activeCapacityUsed = 0;
        pendingCapacityUsed = 0;
        fields = new Dictionary<byte, byte[]>();
        if (!reader.TryU32(out var length) || length > reader.Remaining)
            return false;
        if (!reader.TrySlice(checked((int)length), out var extensionBytes))
            return false;

        var extension = new WireReader(extensionBytes);
        var required = new HashSet<byte>();
        var preserved = new Dictionary<byte, byte[]>();
        byte previousId = 0;
        var hasCapability = false;
        while (extension.Remaining > 0)
        {
            if (
                !extension.TryU8(out var id)
                || id <= previousId
                || !extension.TryU32(out var fieldLength)
                || fieldLength > extension.Remaining
                || !extension.TrySlice(checked((int)fieldLength), out var field)
            )
                return false;
            previousId = id;
            preserved.Add(id, field.ToArray());
            if (
                id
                is (byte)ServiceWireConstants.DescriptorExtensionField.RuntimeState
                    or (byte)ServiceWireConstants.DescriptorExtensionField.ApplicationVersion
                    or (byte)ServiceWireConstants.DescriptorExtensionField.ProtocolCapabilities
                    or (byte)ServiceWireConstants.DescriptorExtensionField.ObjectRole
                    or (byte)ServiceWireConstants.DescriptorExtensionField.PlacementWeight
                    or (byte)ServiceWireConstants.DescriptorExtensionField.ActiveCapacityLimit
                    or (byte)ServiceWireConstants.DescriptorExtensionField.PendingCapacityLimit
                    or (byte)ServiceWireConstants.DescriptorExtensionField.ActiveCapacityUsed
                    or (byte)ServiceWireConstants.DescriptorExtensionField.PendingCapacityUsed
            )
                required.Add(id);
            var value = new WireReader(field);
            switch (id)
            {
                case (byte)ServiceWireConstants.DescriptorExtensionField.RuntimeState:
                    if (
                        !value.TryU8(out runtimeState)
                        || runtimeState > (byte)ServiceWireCodec.RuntimeState.Error
                        || value.Remaining != 0
                    )
                        return false;
                    break;
                case (byte)ServiceWireConstants.DescriptorExtensionField.ApplicationVersion:
                {
                    if (
                        !value.TryU64(out var encodedVersion)
                        || encodedVersion > long.MaxValue
                        || value.Remaining != 0
                    )
                        return false;
                    applicationVersion = checked((long)encodedVersion);
                    break;
                }
                case (byte)ServiceWireConstants.DescriptorExtensionField.SpotTypes:
                    if (!TryDecodeSortedText8Vector(ref value) || value.Remaining != 0)
                        return false;
                    break;
                case (byte)ServiceWireConstants.DescriptorExtensionField.StatefulCapabilities:
                    if (!TryDecodeStatefulCapabilities(ref value) || value.Remaining != 0)
                        return false;
                    break;
                case (byte)ServiceWireConstants.DescriptorExtensionField.MaintenanceWave:
                    if (!value.TryOptionalText8(out _) || value.Remaining != 0)
                        return false;
                    break;
                case (byte)ServiceWireConstants.DescriptorExtensionField.ProtocolCapabilities:
                {
                    if (
                        !value.TryU16(out var count)
                        || count > ServiceWireConstants.SortedText8VectorMaximumItems
                    )
                        return false;
                    byte[]? previousCapability = null;
                    for (var index = 0; index < count; index++)
                    {
                        if (!value.TryText8(out var capability))
                            return false;
                        var encodedCapability = Encoding.UTF8.GetBytes(capability);
                        if (
                            previousCapability is not null
                            && previousCapability.AsSpan().SequenceCompareTo(encodedCapability) >= 0
                        )
                            return false;
                        previousCapability = encodedCapability;
                        hasCapability |= string.Equals(
                            capability,
                            ServiceWireConstants.RequiredCapability,
                            StringComparison.Ordinal
                        );
                    }
                    if (value.Remaining != 0)
                        return false;
                    break;
                }
                case (byte)ServiceWireConstants.DescriptorExtensionField.ObjectRole:
                    if (
                        !value.TryU8(out objectRole)
                        || objectRole > (byte)ServiceWireCodec.ObjectRole.Server
                        || value.Remaining != 0
                    )
                        return false;
                    break;
                case (byte)ServiceWireConstants.DescriptorExtensionField.PlacementWeight:
                    if (
                        !value.TryU32(out placementWeight)
                        || placementWeight > ZLinkSpotNodeRegistration.MaximumPlacementWeight
                        || value.Remaining != 0
                    )
                        return false;
                    break;
                case (byte)ServiceWireConstants.DescriptorExtensionField.ActiveCapacityLimit:
                    if (
                        !value.TryU32(out activeCapacityLimit)
                        || activeCapacityLimit == 0
                        || value.Remaining != 0
                    )
                        return false;
                    break;
                case (byte)ServiceWireConstants.DescriptorExtensionField.PendingCapacityLimit:
                    if (!value.TryU32(out pendingCapacityLimit) || value.Remaining != 0)
                        return false;
                    break;
                case (byte)ServiceWireConstants.DescriptorExtensionField.ActiveCapacityUsed:
                    if (!value.TryU32(out activeCapacityUsed) || value.Remaining != 0)
                        return false;
                    break;
                case (byte)ServiceWireConstants.DescriptorExtensionField.PendingCapacityUsed:
                    if (!value.TryU32(out pendingCapacityUsed) || value.Remaining != 0)
                        return false;
                    break;
            }
        }

        if (
            !hasCapability
            || !required.SetEquals(
                new byte[]
                {
                    (byte)ServiceWireConstants.DescriptorExtensionField.RuntimeState,
                    (byte)ServiceWireConstants.DescriptorExtensionField.ApplicationVersion,
                    (byte)ServiceWireConstants.DescriptorExtensionField.ProtocolCapabilities,
                    (byte)ServiceWireConstants.DescriptorExtensionField.ObjectRole,
                    (byte)ServiceWireConstants.DescriptorExtensionField.PlacementWeight,
                    (byte)ServiceWireConstants.DescriptorExtensionField.ActiveCapacityLimit,
                    (byte)ServiceWireConstants.DescriptorExtensionField.PendingCapacityLimit,
                    (byte)ServiceWireConstants.DescriptorExtensionField.ActiveCapacityUsed,
                    (byte)ServiceWireConstants.DescriptorExtensionField.PendingCapacityUsed,
                }
            )
            || activeCapacityUsed > activeCapacityLimit
            || pendingCapacityUsed > pendingCapacityLimit
        )
            return false;
        fields = preserved;
        return true;
    }

    private static bool TryDecodeSortedText8Vector(ref WireReader reader)
    {
        if (
            !reader.TryU16(out var count)
            || count > ServiceWireConstants.SortedText8VectorMaximumItems
        )
            return false;
        byte[]? previous = null;
        for (var index = 0; index < count; index++)
        {
            if (!reader.TryText8(out var item))
                return false;
            var current = Encoding.UTF8.GetBytes(item);
            if (previous is not null && previous.AsSpan().SequenceCompareTo(current) >= 0)
                return false;
            previous = current;
        }
        return true;
    }

    private static bool TryDecodeStatefulCapabilities(ref WireReader reader)
    {
        if (
            !reader.TryU16(out var count)
            || count > ServiceWireConstants.StatefulCapabilityVectorMaximumItems
        )
            return false;
        byte previousKind = 0;
        byte[]? previousType = null;
        for (var index = 0; index < count; index++)
        {
            if (
                !reader.TryU8(out var objectKind)
                || objectKind
                    is < (byte)ServiceWireCodec.StatefulObjectKind.Actor
                        or > (byte)ServiceWireCodec.StatefulObjectKind.InstanceSpot
                || !reader.TryText8(out var type)
                || !reader.TryU8(out var relocationPolicy)
                || relocationPolicy > (byte)ServiceWireCodec.RelocationPolicyKind.Snapshot
                || !TryDecodeSortedText8Vector(ref reader)
                || !reader.TryU32(out var activeCapacityLimit)
                || activeCapacityLimit == 0
                || !reader.TryU32(out _)
                || !reader.TryU8(out var hasSnapshotAdapter)
                || hasSnapshotAdapter > 1
                || !reader.TryU64(out var available)
                || available > long.MaxValue
            )
                return false;

            var encodedType = Encoding.UTF8.GetBytes(type);
            if (
                objectKind < previousKind
                || (
                    objectKind == previousKind
                    && previousType is not null
                    && previousType.AsSpan().SequenceCompareTo(encodedType) >= 0
                )
            )
                return false;
            previousKind = objectKind;
            previousType = encodedType;
        }
        return true;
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

        internal void Tlv(byte id, ReadOnlySpan<byte> value)
        {
            U8(id);
            U32(checked((uint)value.Length));
            Bytes(value);
        }

        internal void TlvU32(byte id, uint value)
        {
            Span<byte> bytes = stackalloc byte[sizeof(uint)];
            BinaryPrimitives.WriteUInt32BigEndian(bytes, value);
            Tlv(id, bytes);
        }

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
