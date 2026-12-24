using System.Buffers.Binary;
using System.Text.Json;
using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Codecs;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;
using ProtobufExtension = Zlink.Framework.Codecs.Protobuf.ZLinkProtobufCodec;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class ActorRemoteJoinRecoveryCodecBoundaryTests
{
    internal static byte[] EncodeSavedWork(ZLinkActorRelocationRecoveryRecord value)
    {
        using var stream = new MemoryStream();
        Zlink.Framework.Runtime.Locations.ZLinkRelocationEnvelopeCodec.WriteStreamSavedWork(
            stream,
            1,
            new(1, ZLinkActorRemoteJoinRecoveryCodec.Create(value))
        );
        return stream.ToArray();
    }

    [Theory]
    [InlineData(0, true)]
    [InlineData(1, false)]
    public void Case_15_golden_preserves_operation_and_completion_presence(
        int vectorIndex,
        bool completionRequested
    )
    {
        using var golden = JsonDocument.Parse(
            File.ReadAllText(Common.FrameworkTestEnvironment.GetWirePath("golden/zljr-v2.json"))
        );
        var frames = golden
            .RootElement.GetProperty("canonical")[vectorIndex]
            .GetProperty("framesHex");
        var header = Convert.FromHexString(frames[0].GetString()!);
        var payload = Convert.FromHexString(frames[1].GetString()!);
        Assert.InRange(header.Length, 128, 16_383);
        byte[] encoded =
        [
            (byte)(header.Length | 0x80),
            (byte)(header.Length >> 7),
            .. header,
            .. payload,
        ];

        var recovery = ZLinkActorRemoteJoinRecoveryCodec.Decode(encoded);
        Assert.Equal(completionRequested, recovery.CompletionRequested);
        Assert.Equal(31UL, recovery.OperationIdHigh);
        Assert.Equal(37UL, recovery.OperationIdLow);
        Assert.Equal("actor-a", recovery.Request.ActorId);
        Assert.Equal("{}"u8.ToArray(), recovery.Request.Request);
        Assert.Equal("[]"u8.ToArray(), recovery.Reply);
        Assert.Equal(encoded, ActorRemoteJoinRecoveryCodecBoundaryTests.EncodeSavedWork(recovery));

        var invalid = Pb.RelocationRecordHeader.Parser.ParseFrom(header);
        var savedWork = invalid.SavedWork.Record.Body.JoinRelocationSavedWork;
        foreach (
            var missingOrZero in new Pb.OperationId?[]
            {
                null,
                new() { High = 0, Low = 0 },
            }
        )
        {
            savedWork.Operation = missingOrZero;
            using var stream = new MemoryStream();
            invalid.WriteDelimitedTo(stream);
            stream.Write(payload);
            Assert.Throws<InvalidDataException>(() =>
                ZLinkActorRemoteJoinRecoveryCodec.Decode(stream.ToArray())
            );
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ActorJoin_Preserves_Empty_Protobuf_Reply_In_Saved_Work(bool hasReply)
    {
        var codecs = new ZLinkCodecRegistryBuilder();
        codecs.Use(ProtobufExtension.Default);
        var saved = CreateRecovery([1, 2, 3], []) with
        {
            ReplyContentType = hasReply
                ? ServiceWireValidator.CONSTANTS.frameworkMultipartContentType
                : null,
        };
        var restored = ZLinkActorRemoteJoinRecoveryCodec.Decode(EncodeSavedWork(saved));
        var received = ZLinkMessage.FromCanonicalActorJoinReply(
            restored.ReplyContentType,
            restored.Reply,
            codecs
        );
        if (hasReply)
        {
            Assert.NotNull(received);
            Assert.Equal(new StringValue(), received.Decode<StringValue>());
        }
        else
        {
            Assert.Null(received);
        }
    }

    [Fact]
    public void Typed_reply_keeps_outer_profile_through_recovery()
    {
        var expected = CreateRecovery([1, 2, 3], [4, 5, 6]) with
        {
            ReplyContentType = ServiceWireValidator.CONSTANTS.frameworkMultipartContentType,
        };
        var restored = ZLinkActorRemoteJoinRecoveryCodec.Decode(
            ActorRemoteJoinRecoveryCodecBoundaryTests.EncodeSavedWork(expected)
        );
        Assert.Equal(expected.ReplyContentType, restored.ReplyContentType);
        Assert.Equal(expected.Reply, restored.Reply);
    }

    [Fact]
    public void Empty_reply_keeps_absent_metadata_with_completion_operation()
    {
        var expected = CreateRecovery([1, 2, 3], []) with { ReplyContentType = null };
        var restored = ZLinkActorRemoteJoinRecoveryCodec.Decode(
            ActorRemoteJoinRecoveryCodecBoundaryTests.EncodeSavedWork(expected)
        );
        Assert.Null(restored.ReplyContentType);
        Assert.True(restored.CompletionRequested);
        Assert.Equal(expected.OperationIdHigh, restored.OperationIdHigh);
        Assert.Equal(expected.OperationIdLow, restored.OperationIdLow);
        Assert.Empty(restored.Reply);
    }

    [Fact]
    public void Operation_and_route_metadata_round_trip()
    {
        var expected = CreateRecovery([1, 2, 3], [4, 5, 6]);

        var restored = ZLinkActorRemoteJoinRecoveryCodec.Decode(
            ActorRemoteJoinRecoveryCodecBoundaryTests.EncodeSavedWork(expected)
        );

        Assert.Equal(expected.OperationIdHigh, restored.OperationIdHigh);
        Assert.Equal(expected.OperationIdLow, restored.OperationIdLow);
        Assert.Equal(expected.Request.ActorId, restored.Request.ActorId);
        Assert.Equal(expected.Request.ActorType, restored.Request.ActorType);
        Assert.Equal(expected.Request.HandoffId, restored.Request.HandoffId);
        Assert.Equal(expected.Request.SourceSpotId, restored.Request.SourceSpotId);
        Assert.Equal(expected.Request.SourceNodeRid, restored.Request.SourceNodeRid);
        Assert.Equal(expected.TargetSpotId, restored.TargetSpotId);
        Assert.Equal(expected.TargetNodeRid, restored.TargetNodeRid);
        Assert.Equal(expected.TargetNodeGeneration, restored.TargetNodeGeneration);
        Assert.Equal(expected.TargetSpotGeneration, restored.TargetSpotGeneration);
        Assert.Equal(
            expected.TargetAuthorityOwnerGeneration,
            restored.TargetAuthorityOwnerGeneration
        );
        Assert.Null(restored.Request.BoundSessionNodeRid);
        Assert.Null(restored.Request.BoundSessionRid);
        Assert.Null(restored.Request.BoundSessionBindingToken);
        Assert.Equal(0UL, restored.Request.BoundSessionBindingGeneration);
        Assert.Equal(0UL, restored.Request.BoundSessionObjectGeneration);
        Assert.Equal(0UL, restored.Request.BoundSessionAuthorityOwnerGeneration);
        Assert.Null(restored.Request.BoundSessionMeshName);
        Assert.Equal(0UL, restored.Request.BoundSessionTargetNodeGeneration);
        Assert.Equal(0UL, restored.Request.BoundSessionOwnerLeaseGeneration);
        Assert.Equal(0UL, restored.Request.BoundSessionOwnerNodeGeneration);
        Assert.Equal(0UL, restored.Request.BoundSessionAcceptedHighWater);
        Assert.Null(restored.Request.BoundSessionSessionOwnerId);
        Assert.Equal(0UL, restored.Request.BoundSessionSessionOwnerLeaseGeneration);
        Assert.Equal(expected.ReplyContentType, restored.ReplyContentType);
    }

    [Fact]
    public void Request_and_reply_above_one_mib_round_trip()
    {
        var expected = CreateRecovery(
            Enumerable.Repeat((byte)0x5a, 1024 * 1024 + 1).ToArray(),
            Enumerable.Repeat((byte)0xa5, 1024 * 1024 + 1).ToArray()
        );

        var restored = ZLinkActorRemoteJoinRecoveryCodec.Decode(
            ActorRemoteJoinRecoveryCodecBoundaryTests.EncodeSavedWork(expected)
        );

        Assert.Equal(expected.Request.Request, restored.Request.Request);
        Assert.Equal(expected.Reply, restored.Reply);
    }

    [Fact]
    public void Truncated_payload_is_rejected()
    {
        var encoded = ActorRemoteJoinRecoveryCodecBoundaryTests.EncodeSavedWork(
            CreateRecovery([1, 2, 3], [4, 5, 6])
        );

        Assert.Throws<InvalidDataException>(() =>
            ZLinkActorRemoteJoinRecoveryCodec.Decode(encoded[..^1])
        );
    }

    [Fact]
    public void Corrupt_request_length_is_rejected()
    {
        var encoded = ActorRemoteJoinRecoveryCodecBoundaryTests.EncodeSavedWork(
            CreateRecovery([1, 2, 3], [4, 5, 6])
        );
        using var input = new CodedInputStream(encoded);
        var headerLength = input.ReadLength();
        var attachment = encoded.AsSpan(checked((int)input.Position + headerLength));
        var requestField = attachment.IndexOf(new byte[] { 0x12, 3, 1, 2, 3 });
        Assert.True(requestField >= 0);
        encoded[encoded.Length - attachment.Length + requestField + 1] = 127;

        Assert.Throws<InvalidDataException>(() =>
            ZLinkActorRemoteJoinRecoveryCodec.Decode(encoded)
        );
    }

    [Fact]
    public void Canonical_saved_work_preserves_recovery_and_rejects_legacy_json()
    {
        var expected = CreateRecovery([1, 2, 3], [4, 5, 6]);
        var legacyJson = JsonSerializer.SerializeToUtf8Bytes(expected);
        var encoded = ActorRemoteJoinRecoveryCodecBoundaryTests.EncodeSavedWork(expected);
        var restored = ZLinkActorRemoteJoinRecoveryCodec.Decode(encoded);
        Assert.Throws<InvalidDataException>(() =>
            ZLinkActorRemoteJoinRecoveryCodec.Decode(legacyJson)
        );

        Assert.Equal(expected.Request.Request, restored.Request.Request);
        Assert.Equal(expected.Reply, restored.Reply);
        Assert.Equal(expected.OperationIdHigh, restored.OperationIdHigh);
        Assert.Equal(expected.OperationIdLow, restored.OperationIdLow);
    }

    [Fact]
    public void Null_legacy_fields_are_rejected_as_malformed_data()
    {
        var malformed =
            """
            {"Request":null,"TargetSpotId":"target-spot","Reply":[]}
            """u8.ToArray();

        Assert.Throws<InvalidDataException>(() =>
            ZLinkActorRemoteJoinRecoveryCodec.Decode(malformed)
        );
    }

    [Fact]
    public void New_and_legacy_recovery_cannot_be_published_together()
    {
        var recovery = CreateRecovery([1], [2]);
        var current = ActorRemoteJoinRecoveryCodecBoundaryTests.EncodeSavedWork(recovery);
        var legacy = JsonSerializer.SerializeToUtf8Bytes(recovery);

        Assert.Throws<InvalidDataException>(() =>
            ZLinkActorRemoteJoinRecoveryCodec.Decode([.. current, .. legacy])
        );
    }

    private static ZLinkActorRelocationRecoveryRecord CreateRecovery(
        byte[] requestPayload,
        byte[] replyPayload
    )
    {
        var aggregateId = Guid.Parse("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee");
        var sourceRid = RoutingId.From("source-node").ToBytes().ToArray();
        var targetRid = RoutingId.From("target-node").ToBytes().ToArray();
        var sessionNodeRid = RoutingId.From("session-node").ToBytes().ToArray();
        var sessionRid = RoutingId.From("session-1").ToBytes().ToArray();
        return new ZLinkActorRelocationRecoveryRecord(
            new ZLinkRemoteActorJoinRequest(
                "actor-1",
                "player",
                aggregateId.ToString("N"),
                sessionNodeRid,
                sessionRid,
                ZLinkRemoteActorJoinPackets.SnapshotRelocationContentType,
                "root-1",
                17,
                aggregateId,
                3,
                Enumerable.Repeat((byte)0x11, 32).ToArray(),
                "application/json",
                requestPayload,
                [],
                "source-spot",
                sourceRid,
                7,
                3,
                BoundSessionBindingToken: "binding-1",
                BoundSessionBindingGeneration: 23,
                BoundSessionObjectGeneration: 7,
                BoundSessionAuthorityOwnerGeneration: 29,
                BoundSessionMeshName: "play",
                BoundSessionTargetNodeGeneration: 31,
                BoundSessionOwnerLeaseGeneration: 37,
                BoundSessionOwnerNodeGeneration: 41,
                BoundSessionAcceptedHighWater: 43,
                BoundSessionSessionOwnerId: "session-owner",
                BoundSessionSessionOwnerLeaseGeneration: 47,
                ReservationToken: "reservation-1",
                ReservedPayloadBytes: requestPayload.Length,
                TargetNodeRid: targetRid,
                TargetNodeGeneration: 11,
                TargetSpotGeneration: 5,
                TargetAuthorityOwnerGeneration: 4,
                TargetSpotAuthorityOwnerGeneration: 2,
                RelocationCoordinatorOwnerId: "source-owner",
                RelocationCoordinatorLeaseGeneration: 17,
                RelocationCoordinatorNodeRid: sourceRid,
                RelocationCoordinatorNodeGeneration: 13,
                RelocationCoordinatorExpectedAuthorityStoreVersion: "store-v1",
                ActorNodeGeneration: 13,
                ExpectedOwnerLeaseGeneration: 17
            ),
            "target-spot",
            targetRid,
            11,
            5,
            4,
            19,
            47,
            "application/json",
            replyPayload,
            CompletionRequested: true
        );
    }
}
