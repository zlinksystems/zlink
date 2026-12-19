using System.Text.Json;
using Google.Protobuf;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.DotNet;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Spots;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests;

public sealed class ServiceWireActorJoinReplyCodecTests
{
    [Fact]
    public void Runtime_admits_generated_v2_join_request_vectors()
    {
        using var document = JsonDocument.Parse(
            File.ReadAllText(
                Common.FrameworkTestEnvironment.GetWirePath("golden/actor-join-request-v2.json")
            )
        );
        foreach (var vector in document.RootElement.GetProperty("canonical").EnumerateArray())
        {
            var bytes = vector
                .GetProperty("framesHex")
                .EnumerateArray()
                .Select(static frame => Convert.FromHexString(frame.GetString()!))
                .ToArray();
            using var record = ZLinkRecordCodec.Encode(
                ZLinkRecordKind.Service,
                bytes[0],
                bytes.Length == 2 ? bytes[1] : default
            );
            IReadOnlyList<Message> frames = [record];
            try
            {
                var decoded = ZLinkMeshRecordAdapters.TryDecodeCanonicalActorJoin(frames, "mesh");
                Assert.NotNull(decoded);
                Assert.Equal(1UL, decoded.Request.Request.Correlation);
                Assert.Equal("actor", decoded.Request.Request.Actor.ActorId);
                Assert.Equal("spot", decoded.Request.Request.TargetSpotId);
                Assert.Equal(
                    bytes[0],
                    ZLinkMeshRecordAdapters.EncodeCanonicalActorJoinHead(
                        decoded.Request.Request,
                        decoded.Payload
                    )
                );
                var descriptor = Pb
                    .ServiceRecord.Parser.ParseFrom(bytes[0])
                    .ActorJoin.PayloadDescriptor;
                if (descriptor is null)
                    Assert.Null(decoded.Payload);
                else
                    Assert.Equal(
                        bytes.Length == 2 ? bytes[1] : [],
                        decoded.Payload!.Value.Payload.ToArray()
                    );
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(frames);
            }
        }
    }

    [Fact]
    public void Runtime_request_codec_matches_the_golden_and_rejects_malformed_vectors()
    {
        using var document = JsonDocument.Parse(
            File.ReadAllText(
                Common.FrameworkTestEnvironment.GetWirePath("golden/actor-join-request-v2.json")
            )
        );
        var request = new ActorJoinRequest(
            1,
            new ActorRef("actor", 2, "mesh", RoutingId.From(new byte[] { 1, 2 })),
            3,
            4,
            5,
            Entry: true,
            "spot",
            6,
            RoutingId.From(new byte[] { 7, 8 }),
            9,
            10,
            11
        );

        foreach (var vector in document.RootElement.GetProperty("canonical").EnumerateArray())
        {
            var expected = vector
                .GetProperty("framesHex")
                .EnumerateArray()
                .Select(static frame => Convert.FromHexString(frame.GetString()!))
                .ToArray();
            var application = vector.GetProperty("name").GetString() switch
            {
                "no-payload" => (ZLinkApplicationPayloadEnvelope?)null,
                "descriptorWithZeroTrailingBytes" => new(
                    "actor.join",
                    "application/json",
                    ReadOnlyMemory<byte>.Empty
                ),
                "json-payload" => new(
                    "actor.join",
                    "application/json",
                    "{\"name\":\"Ada\"}"u8.ToArray()
                ),
                "non-json-payload" => new(
                    "join.bin",
                    "application/x-zlink-test",
                    new byte[] { 0, 255, 16 }
                ),
                _ => throw new InvalidDataException("Unknown actor join vector."),
            };
            Assert.Equal(
                expected[0],
                ZLinkMeshRecordAdapters.EncodeCanonicalActorJoinHead(request, application)
            );
            if (application is { } payload)
                Assert.Equal(expected.Length == 2 ? expected[1] : [], payload.Payload.ToArray());
            else
                Assert.Single(expected);
        }

        foreach (var vector in document.RootElement.GetProperty("reject").EnumerateArray())
        {
            var frames = vector
                .GetProperty("framesHex")
                .EnumerateArray()
                .Select(static frame => Convert.FromHexString(frame.GetString()!))
                .ToArray();
            using var record = ZLinkRecordCodec.Encode(
                ZLinkRecordKind.Service,
                frames[0],
                frames.Length == 2 ? frames[1] : default
            );
            var decoded = ZLinkMeshRecordAdapters.TryDecodeCanonicalActorJoin([record], "mesh");
            if (vector.GetProperty("name").GetString() == "descriptorWithoutPayloadFrame")
            {
                Assert.NotNull(decoded);
                Assert.True(decoded.Payload.HasValue);
                Assert.Empty(decoded.Payload.Value.Payload.ToArray());
            }
            else
                Assert.Null(decoded);
        }
    }

    [Fact]
    public void Request_round_trips_the_schema_actor_and_spot_route_fences()
    {
        var actorNode = RoutingId.From(new byte[] { 1, 2, 3 });
        var targetNode = RoutingId.From(new byte[] { 4, 5, 6 });
        var request = new ActorJoinRequest(
            42,
            new ActorRef("actor-1", 7, "mesh", actorNode),
            8,
            9,
            10,
            Entry: true,
            "spot-1",
            11,
            targetNode,
            12,
            13,
            14
        );

        var frames = new[]
        {
            ZLinkRecordCodec.Encode(
                ZLinkRecordKind.Service,
                ZLinkMeshRecordAdapters.EncodeCanonicalActorJoinHead(request)
            ),
        };
        try
        {
            var decoded = ZLinkMeshRecordAdapters.TryDecodeCanonicalActorJoin(frames, "mesh");

            Assert.NotNull(decoded);
            Assert.Equal(request, decoded!.Request.Request);
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(frames);
        }
    }

    [Fact]
    public void Canonical_sender_uses_the_direct_application_payload_frame()
    {
        var actorNode = RoutingId.From(new byte[] { 1, 2, 3 });
        var request = new ActorJoinRequest(
            42,
            new ActorRef("actor-1", 7, "mesh", actorNode),
            8,
            9,
            10,
            false,
            "spot-1",
            11,
            RoutingId.From(new byte[] { 4, 5, 6 }),
            12,
            13,
            14
        );
        var application = new ZLinkApplicationPayloadEnvelope(
            "ZLinkFrameworkActorJoinRequest",
            "application/json",
            "{\"request\":true}"u8.ToArray()
        );
        var frames = new[]
        {
            ZLinkRecordCodec.Encode(
                ZLinkRecordKind.Service,
                ZLinkMeshRecordAdapters.EncodeCanonicalActorJoinHead(request, application),
                application.Payload.Span
            ),
        };

        try
        {
            var decoded = ZLinkMeshRecordAdapters.TryDecodeCanonicalActorJoin(frames, "mesh");

            Assert.NotNull(decoded);
            Assert.Equal(request, decoded!.Request.Request);
            Assert.Equal("ZLinkFrameworkActorJoinRequest", decoded.Payload!.Value.PacketName);
            Assert.Equal("application/json", decoded.Payload!.Value.ContentType);
            Assert.Equal(
                "{\"request\":true}"u8.ToArray(),
                decoded.Payload!.Value.Payload.ToArray()
            );
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(frames);
        }
    }

    [Fact]
    public void Canonical_handoff_identity_is_deterministic_local_bookkeeping()
    {
        var source = RoutingId.From(new byte[] { 1, 2, 3 });
        var handoff = ZLinkRemoteActorJoinPackets.CreateCanonicalHandoffId(
            source,
            "actor-1",
            7,
            8,
            42
        );

        Assert.Equal(
            handoff,
            ZLinkRemoteActorJoinPackets.CreateCanonicalHandoffId(source, "actor-1", 7, 8, 42)
        );
        Assert.True(Guid.TryParseExact(handoff, "N", out _));
        Assert.NotEqual(
            handoff,
            ZLinkRemoteActorJoinPackets.CreateCanonicalHandoffId(source, "actor-1", 7, 8, 43)
        );
        Assert.NotEqual(
            handoff,
            ZLinkRemoteActorJoinPackets.CreateCanonicalHandoffId(source, "actor-2", 7, 8, 42)
        );
        Assert.NotEqual(
            handoff,
            ZLinkRemoteActorJoinPackets.CreateCanonicalHandoffId(source, "actor-1", 8, 8, 42)
        );
        Assert.NotEqual(
            handoff,
            ZLinkRemoteActorJoinPackets.CreateCanonicalHandoffId(source, "actor-1", 7, 9, 42)
        );
    }

    [Fact]
    public void Request_rejects_an_absent_entry_discriminant()
    {
        var encoded = ZLinkMeshRecordAdapters.EncodeCanonicalActorJoinHead(
            new ActorJoinRequest(
                1,
                new ActorRef("actor", 1, "mesh", RoutingId.From(new byte[] { 1 })),
                1,
                1,
                1,
                false,
                "spot",
                1,
                RoutingId.From(new byte[] { 2 }),
                1,
                1,
                1
            )
        );
        var invalid = Pb.ServiceRecord.Parser.ParseFrom(encoded);
        invalid.ActorJoin.ClearEntry();
        using var frame = ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, invalid.ToByteArray());
        Assert.Null(ZLinkMeshRecordAdapters.TryDecodeCanonicalActorJoin([frame], "mesh"));
    }

    [Theory]
    [InlineData((byte)' ')]
    [InlineData((byte)0)]
    public void Request_applies_schema_text_boundary_for_actor_id(byte actorIdByte)
    {
        var encoded = ZLinkMeshRecordAdapters.EncodeCanonicalActorJoinHead(
            new ActorJoinRequest(
                1,
                new ActorRef("x", 1, "mesh", RoutingId.From(new byte[] { 1 })),
                1,
                1,
                1,
                false,
                "spot",
                1,
                RoutingId.From(new byte[] { 2 }),
                1,
                1,
                1
            )
        );
        var wire = Pb.ServiceRecord.Parser.ParseFrom(encoded);
        wire.ActorJoin.Actor.ActorId = new string((char)actorIdByte, 1);
        using var frame = ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, wire.ToByteArray());
        var valid = ZLinkServiceWireCodec.TryDecodeWireRecord(
            [frame],
            out var parsed,
            out _,
            out var error
        );
        if (actorIdByte == 0)
        {
            Assert.False(valid);
            Assert.Equal(ZLinkServiceWireCodec.DecodeError.InvalidField, error);
        }
        else
        {
            Assert.True(valid);
            Assert.Equal(" ", parsed.ActorJoin.Actor.ActorId);
        }
        Assert.Null(ZLinkMeshRecordAdapters.TryDecodeCanonicalActorJoin([frame], "mesh"));
    }

    [Theory]
    [InlineData((byte)' ')]
    [InlineData((byte)0)]
    public void Request_applies_schema_text_boundary_for_target_spot_id(byte targetSpotIdByte)
    {
        var encoded = ZLinkMeshRecordAdapters.EncodeCanonicalActorJoinHead(
            new ActorJoinRequest(
                1,
                new ActorRef("actor", 1, "mesh", RoutingId.From(new byte[] { 1 })),
                1,
                1,
                1,
                false,
                "target",
                1,
                RoutingId.From(new byte[] { 2 }),
                1,
                1,
                1
            )
        );
        var wire = Pb.ServiceRecord.Parser.ParseFrom(encoded);
        wire.ActorJoin.TargetSpot.SpotId = new string((char)targetSpotIdByte, "target".Length);
        using var frame = ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, wire.ToByteArray());
        var decoded = ZLinkMeshRecordAdapters.TryDecodeCanonicalActorJoin([frame], "mesh");

        if (targetSpotIdByte == 0)
            Assert.Null(decoded);
        else
            Assert.Equal(new string(' ', "target".Length), decoded!.Request.Request.TargetSpotId);
    }

    [Fact]
    public void Accepted_canonical_vectors_round_trip_field_for_field()
    {
        AssertAcceptedRoundTrip("actorJoinAcceptedTypical", 42, "spot-1", 3, 5, 32_768);

        AssertAcceptedRoundTrip(
            "actorJoinAcceptedAtRelocationChunkLimitBound",
            9_223_372_036_854_775_807UL,
            "spot-max",
            9_223_372_036_854_775_807UL,
            9_223_372_036_854_775_807UL,
            ZLinkServiceWireCodec.RelocationChunkBytesBound
        );
    }

    [Fact]
    public void Rejected_canonical_vectors_round_trip_field_for_field()
    {
        foreach (
            var item in new (string Name, ulong Correlation, ActorJoinReplySpot? Spot)[]
            {
                ("actorJoinRejectedWithSpot", 8, new("spot-2", 7)),
                ("actorJoinRejectedWithoutSpot", 9, null),
            }
        )
        {
            using var frame = ZLinkRecordCodec.Encode(
                ZLinkRecordKind.Service,
                ReadGolden("canonical", item.Name)
            );
            Assert.True(
                ZLinkServiceWireCodec.TryDecodeActorJoinReply(
                    [frame],
                    out var reply,
                    out var completion,
                    out var error
                )
            );
            Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, error);
            Assert.Equal(item.Correlation, reply.Correlation);
            Assert.Equal((int)RequestResult.Ok, reply.TerminalResult);
            Assert.NotNull(completion);
            Assert.Equal(ActorJoinResult.Rejected, completion.JoinResult);
            Assert.Equal(item.Spot, completion.Spot);
            Assert.Equal(0UL, completion.MembershipEpoch);
            Assert.Equal(0U, completion.ReceiveChunkLimitBytes);
            Assert.Equal(
                RawMeshPeerAdmission.ServiceHead([frame]).ToArray(),
                ZLinkServiceWireCodec.EncodeActorJoinReply(
                    reply.Correlation,
                    RequestResult.Ok,
                    Pb.FrameworkErrorCode.Unspecified,
                    completion
                )
            );
        }
    }

    [Fact]
    public void Malformed_vectors_are_rejected_with_the_expected_error()
    {
        using var document = JsonDocument.Parse(
            File.ReadAllText(
                Common.FrameworkTestEnvironment.GetWirePath("golden/actor-join-reply-v2.json")
            )
        );
        foreach (var vector in document.RootElement.GetProperty("reject").EnumerateArray())
        {
            using var frame = ZLinkRecordCodec.Encode(
                ZLinkRecordKind.Service,
                Convert.FromHexString(vector.GetProperty("framesHex")[0].GetString()!)
            );
            Assert.False(
                ZLinkServiceWireCodec.TryDecodeActorJoinReply(
                    [frame],
                    out _,
                    out var completion,
                    out var error
                )
            );
            Assert.Null(completion);
            Assert.Equal(
                vector.GetProperty("layer").GetString() == "parse"
                    ? ZLinkServiceWireCodec.DecodeError.TruncatedField
                    : ZLinkServiceWireCodec.DecodeError.InvalidField,
                error
            );
        }
        var inconsistentLength = ReadGolden("canonical", "actorJoinAcceptedTypical");
        inconsistentLength[2]++;
        using var overlong = ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, inconsistentLength);
        Assert.False(
            ZLinkServiceWireCodec.TryDecodeActorJoinReply(
                [overlong],
                out _,
                out _,
                out var lengthError
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.TruncatedField, lengthError);
    }

    [Fact]
    public void Forbidden_flag_vector_is_rejected_by_the_outer_reply_decode()
    {
        using var document = JsonDocument.Parse(
            File.ReadAllText(
                Common.FrameworkTestEnvironment.GetWirePath("golden/actor-join-reply-v1.json")
            )
        );
        var vector = document
            .RootElement.GetProperty("malformed")
            .EnumerateArray()
            .Single(item =>
                item.GetProperty("name").GetString() == "actorJoinAcceptedForbiddenFlag"
            );
        using var legacy = Message.From(
            Convert.FromHexString(vector.GetProperty("hex").GetString()!)
        );
        Assert.False(
            ZLinkServiceWireCodec.TryDecodeActorJoinReply(
                [legacy],
                out _,
                out var completion,
                out var error
            )
        );
        Assert.Null(completion);
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.TruncatedField, error);
    }

    [Fact]
    public void Encode_rejects_out_of_range_completions()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            ZLinkServiceWireCodec.EncodeActorJoinReply(
                1,
                RequestResult.Ok,
                Pb.FrameworkErrorCode.Unspecified,
                new ActorJoinReplyCompletion(
                    ActorJoinResult.Accepted,
                    new ActorJoinReplySpot("spot-1", 1),
                    5,
                    ZLinkServiceWireCodec.RelocationChunkBytesBound + 1
                )
            )
        );

        Assert.Throws<ArgumentOutOfRangeException>(() =>
            ZLinkServiceWireCodec.EncodeActorJoinReply(
                1,
                RequestResult.Ok,
                Pb.FrameworkErrorCode.Unspecified,
                new ActorJoinReplyCompletion(ActorJoinResult.Accepted, null, 5, 0)
            )
        );

        Assert.Throws<ArgumentException>(() =>
            ZLinkServiceWireCodec.EncodeActorJoinReply(
                1,
                RequestResult.Rejected,
                Pb.FrameworkErrorCode.Unspecified,
                new ActorJoinReplyCompletion(ActorJoinResult.Rejected, null, 0, 0)
            )
        );
    }

    private static void AssertAcceptedRoundTrip(
        string name,
        ulong correlation,
        string spotId,
        ulong spotGeneration,
        ulong membershipEpoch,
        uint receiveChunkLimitBytes
    )
    {
        var golden = ReadGolden("canonical", name);
        using var frame = ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, golden);
        Assert.True(
            ZLinkServiceWireCodec.TryDecodeActorJoinReply(
                [frame],
                out var reply,
                out var completion,
                out var decodeError
            )
        );
        Assert.Equal(correlation, reply.Correlation);
        Assert.Equal((int)RequestResult.Ok, reply.TerminalResult);
        Assert.Equal(0U, reply.FailureCode);

        Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, decodeError);
        Assert.NotNull(completion);
        Assert.Equal(ActorJoinResult.Accepted, completion!.JoinResult);
        Assert.Equal(new ActorJoinReplySpot(spotId, spotGeneration), completion.Spot);
        Assert.Equal(membershipEpoch, completion.MembershipEpoch);
        Assert.Equal(receiveChunkLimitBytes, completion.ReceiveChunkLimitBytes);

        var reencoded = ZLinkServiceWireCodec.EncodeActorJoinReply(
            correlation,
            RequestResult.Ok,
            Pb.FrameworkErrorCode.Unspecified,
            completion
        );
        Assert.Equal(golden, reencoded);
    }

    private static byte[] ReadGolden(string section, string name)
    {
        var fixturePath = Common.FrameworkTestEnvironment.GetWirePath(
            "golden/actor-join-reply-v2.json"
        );
        using var document = JsonDocument.Parse(File.ReadAllText(fixturePath));
        var fixture = document
            .RootElement.GetProperty(section)
            .EnumerateArray()
            .Single(item => item.GetProperty("name").GetString() == name);
        return Convert.FromHexString(fixture.GetProperty("framesHex")[0].GetString()!);
    }
}
