using System.Buffers.Binary;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime.Protocol;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using Zlink.Framework.Runtime.Streams;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class CanonicalActorAcceptedJournalTests
{
    [Fact]
    public void Saved_work_writes_the_original_stream_parts_in_the_framework_multipart_profile()
    {
        var source = SourceFence("source-owner", 41);
        var target = new ZLinkBackendActorRef(RoutingId.From("target-node"), "actor-1", 17);
        var frame = Frame(source);
        var encoded = ZLinkCanonicalActorAcceptedJournal.Encode(
            new ZLinkActorAcceptedRecord(frame, source),
            target
        );
        var multipart = ZLinkApplicationPayloadEnvelopeCodec.EncodeFrameworkMultipart(
            (ReadOnlyMemory<byte>[])[frame.Header, frame.Body]
        );

        Assert.Equal(multipart, encoded.AsSpan(encoded.Length - multipart.Length).ToArray());
    }

    [Fact]
    public void Saved_work_reads_the_legacy_journal_application_payload()
    {
        var encoded = Convert.FromHexString(
            "0A010034163733366637353732363336353264366536663634363500000000000000250C736F757263652D"
                + "6F776E65720000000000000029000000000000000001000000000000000200000004000800000000000000"
                + "07076163746F722D3100000000000000111637343631373236373635373432643665366636343635000000"
                + "0000000003000000000000000400000000000000050100000067067061636B6574226170706C6963617469"
                + "6F6E2F782D7A6C696E6B2D6163746F722D6672616D652D7631000000390100000000000000000000000000"
                + "00000000070000000100000000000000000013F20200010000000000000001067061636B65740000000101"
        );

        var decoded = ZLinkCanonicalActorAcceptedJournal.Decode(encoded, 1);

        Assert.Equal(SourceFence("source-owner", 41), decoded.Source);
        Assert.Equal(new MeshOperationId(1, 2), decoded.Frame.RouteContext.OperationId);
        Assert.Equal(7UL, decoded.Frame.RelocationReplyRouteId);
        Assert.Equal(
            Convert.FromHexString("F20200010000000000000001067061636B6574"),
            decoded.Frame.Header
        );
        Assert.Equal(new byte[] { 1 }, decoded.Frame.Body);
    }

    [Fact]
    public void Request_round_trip_preserves_operation_reply_and_authority_fences()
    {
        var source = SourceFence("source-owner", 41);
        var target = new ZLinkBackendActorRef(RoutingId.From("target-node"), "actor-1", 17);
        var header = ZLinkStreamProtocolDefaults.EncodeHeader(
            new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Request,
                ZlinkStreamCodec.Json,
                ZlinkStreamHeaderFlags.None,
                new ZlinkStreamRequestSeq(71),
                "game.lookup",
                ZlinkStreamMetadata.Empty,
                CorrelationId: "correlation-1"
            )
        );
        var frame = new ZLinkActorHandoffFrame(
            Zlink.Framework.Runtime.Dispatch.ZLinkApplicationJobOrigin.Remote,
            RoutingId.From("reply-node").ToBytes().ToArray(),
            19,
            source.NodeRid.ToBytes().ToArray(),
            RoutingId.From("session-1").ToBytes().ToArray(),
            73,
            1,
            header.ToArray(),
            [1, 2, 3, 4],
            9,
            new ZLinkBackendActorRouteContext(
                new MeshOperationId(0x1122334455667788, 0x99aabbccddeeff00),
                2,
                23,
                29,
                31,
                ReplyRequestId: 73,
                ReplyFlags: 5,
                ReplyCapability: "actor-reply"
            ),
            source.NodeGeneration,
            RelocationReplyRouteId: 73
        );

        var encoded = ZLinkCanonicalActorAcceptedJournal.Encode(
            new ZLinkActorAcceptedRecord(frame, source),
            target
        );
        Assert.Equal(ReadSavedWorkFixture("actor-saved-work-dotnet.hex"), encoded);
        var decoded = ZLinkCanonicalActorAcceptedJournal.Decode(encoded, frame.ArrivalIndex);

        Assert.True(ZLinkRelocationEnvelopeCodec.TryValidateCanonicalFrozenRecord(encoded));
        Assert.Equal(encoded.LongLength, decoded.Frame.CanonicalEncodedLength);
        Assert.Equal(source, decoded.Source);
        Assert.Equal(source, decoded.Frame.RequestSource);
        Assert.Equal(target, decoded.TargetActor);
        Assert.Equal(frame.RouteContext.OperationId, decoded.Frame.RouteContext.OperationId);
        Assert.Equal<ulong>(73, decoded.Frame.RouteContext.ReplyRequestId);
        Assert.Equal<ulong>(73, decoded.Frame.RelocationReplyRouteId);
        Assert.Equal<ulong>(23, decoded.Frame.RouteContext.TargetNodeGeneration);
        Assert.Equal<ulong>(29, decoded.Frame.RouteContext.AuthorityOwnerGeneration);
        Assert.Equal<ulong>(31, decoded.Frame.RouteContext.OwnerLeaseGeneration);
        Assert.Equal(frame.Header, decoded.Frame.Header);
        Assert.Equal(frame.Body, decoded.Frame.Body);
        Assert.Equal(frame.SourceSessionRid, decoded.Frame.SourceSessionRid);
        Assert.Equal(frame.ReplyActorNodeRid, decoded.Frame.ReplyActorNodeRid);
        Assert.Equal(frame.ReplyActorGeneration, decoded.Frame.ReplyActorGeneration);
        Assert.Equal(
            frame.RouteContext.MessageFollowHopCount,
            decoded.Frame.RouteContext.MessageFollowHopCount
        );
        Assert.Equal(frame.RouteContext.ReplyFlags, decoded.Frame.RouteContext.ReplyFlags);
        Assert.Equal(
            frame.RouteContext.ReplyCapability,
            decoded.Frame.RouteContext.ReplyCapability
        );
    }

    [Fact]
    public void Aggregate_preserves_distinct_request_source_fences()
    {
        var first = SourceFence("source-owner-a", 41, "source-node-a", 37);
        var second = SourceFence("source-owner-b", 42, "source-node-b", 38);
        var target = new ZLinkBackendActorRef(RoutingId.From("target-node"), "actor-1", 17);

        var decoded = new[] { first, second }
            .Select(
                (source, index) =>
                    ZLinkCanonicalActorAcceptedJournal.Decode(
                        ZLinkCanonicalActorAcceptedJournal.Encode(
                            new ZLinkActorAcceptedRecord(Frame(source), source),
                            target
                        ),
                        index + 1
                    )
            )
            .ToArray();

        Assert.Equal(first, decoded[0].Accepted.RequestSource);
        Assert.Equal(second, decoded[1].Accepted.RequestSource);
        Assert.NotEqual(decoded[0].Accepted.RequestSource, decoded[1].Accepted.RequestSource);
    }

    [Fact]
    public void Bound_session_one_way_round_trip_allows_a_lagging_actor_generation_copy()
    {
        var source = SourceFence("session-owner", 41);
        var target = new ZLinkBackendActorRef(RoutingId.From("target-node"), "actor-1", 17);
        var bound = new ZLinkActorBoundSessionHandoffFence(
            target.ActorId,
            target.Generation - 1,
            RoutingId.From("session-1"),
            "binding-token",
            43,
            47
        );
        var header = ZLinkStreamProtocolDefaults.EncodeHeader(
            new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Send,
                ZlinkStreamCodec.Raw,
                ZlinkStreamHeaderFlags.None,
                null,
                "move",
                ZlinkStreamMetadata.Empty
            )
        );
        var frame = new ZLinkActorHandoffFrame(
            Zlink.Framework.Runtime.Dispatch.ZLinkApplicationJobOrigin.Remote,
            [],
            0,
            source.NodeRid.ToBytes().ToArray(),
            bound.SessionRid.ToBytes().ToArray(),
            0,
            0,
            header.ToArray(),
            [1, 2, 3],
            1,
            new ZLinkBackendActorRouteContext(
                new MeshOperationId(53, 59),
                0,
                61,
                67,
                71,
                IsBoundSessionRoute: true
            ),
            source.NodeGeneration,
            source,
            BoundSessionSource: bound
        );

        var encoded = ZLinkCanonicalActorAcceptedJournal.Encode(
            new ZLinkActorAcceptedRecord(frame, source, target),
            target
        );
        var decoded = ZLinkCanonicalActorAcceptedJournal.Decode(encoded, 1);

        Assert.True(ZLinkRelocationEnvelopeCodec.TryValidateCanonicalFrozenRecord(encoded));
        Assert.Equal(bound, decoded.Frame.BoundSessionSource);
        Assert.NotEqual(bound.ActorGeneration, decoded.TargetActor.Generation);
        Assert.Equal(target.Generation, decoded.TargetActor.Generation);
        Assert.Equal(new MeshOperationId(53, 59), decoded.Frame.RouteContext.OperationId);
        Assert.True(decoded.Frame.RouteContext.IsBoundSessionRoute);
        Assert.False(decoded.Frame.RouteContext.IsDirectRoute);
        Assert.Equal(frame.Body, decoded.Frame.Body);
    }

    [Fact]
    public void Encode_rejects_missing_source_fence()
    {
        var source = SourceFence("source-owner", 41);
        var frame = Frame(source);

        Assert.Throws<ArgumentOutOfRangeException>(() =>
            ZLinkCanonicalActorAcceptedJournal.Encode(
                new ZLinkActorAcceptedRecord(frame, default),
                new ZLinkBackendActorRef(RoutingId.From("target-node"), "actor-1", 17)
            )
        );
    }

    [Fact]
    public void Encode_rejects_frame_and_request_source_mismatch()
    {
        var source = SourceFence("source-owner", 41);
        var replacement = SourceFence("replacement-owner", 42, "replacement-node", 43);

        Assert.Throws<InvalidOperationException>(() =>
            ZLinkCanonicalActorAcceptedJournal.Encode(
                new ZLinkActorAcceptedRecord(Frame(source), replacement),
                new ZLinkBackendActorRef(RoutingId.From("target-node"), "actor-1", 17)
            )
        );
    }

    [Fact]
    public void Late_reply_ack_requires_the_decoded_request_source_fence()
    {
        var source = SourceFence("source-owner", 41);
        var target = new ZLinkBackendActorRef(RoutingId.From("target-node"), "actor-1", 17);
        var decoded = ZLinkCanonicalActorAcceptedJournal.Decode(
            ZLinkCanonicalActorAcceptedJournal.Encode(
                new ZLinkActorAcceptedRecord(Frame(source), source),
                target
            ),
            1
        );
        var exact = decoded.Accepted.RequestSource;

        Assert.True(
            ZLinkManagedMeshNode.IsExactReplyRelayAckSource(
                exact.NodeRid,
                exact.NodeGeneration,
                exact,
                exact
            )
        );
        Assert.False(
            ZLinkManagedMeshNode.IsExactReplyRelayAckSource(
                exact.NodeRid,
                exact.NodeGeneration,
                exact,
                exact with
                {
                    LeaseGeneration = exact.LeaseGeneration + 1,
                }
            )
        );
        Assert.False(
            ZLinkManagedMeshNode.IsExactReplyRelayAckSource(
                exact.NodeRid,
                exact.NodeGeneration,
                exact,
                exact with
                {
                    NodeGeneration = exact.NodeGeneration + 1,
                }
            )
        );
    }

    [Fact]
    public void Decode_rejects_malformed_record()
    {
        Assert.Throws<InvalidDataException>(() =>
            ZLinkCanonicalActorAcceptedJournal.Decode([9, 1, 0], 1)
        );
    }

    [Fact]
    public void Saved_work_preserves_opaque_routing_ids_through_the_relocation_reader()
    {
        var source = SourceFence("source-owner", 41) with { NodeRid = RoutingId.From([0xff, 0]) };
        var target = new ZLinkBackendActorRef(RoutingId.From([0x80, 0]), "actor-1", 17);
        var encoded = ZLinkCanonicalActorAcceptedJournal.Encode(
            new ZLinkActorAcceptedRecord(Frame(source), source),
            target
        );
        Assert.Equal(new byte[] { 2, 0xff, 0 }, encoded.AsSpan(4, 3).ToArray());
        var job = ZLinkRelocationEnvelopeCodec.DecodeCanonicalSavedWork(
            1,
            encoded,
            new(1, "ActorType", target.ActorId, target.Generation, 4)
        );
        var decoded = ZLinkCanonicalActorAcceptedJournal.Decode(job.Payload.Span, 1);

        Assert.Equal(source, decoded.Source);
        Assert.Equal(target, decoded.TargetActor);
        Assert.Equal(source.NodeRid.ToHex(), job.RequestSource!.NodeRid);
        Assert.Equal(target.NodeRid.ToHex(), job.CanonicalRequest!.TargetNodeRid);
    }

    [Fact]
    public void Saved_work_reads_the_cpp_writer_vector()
    {
        var encoded = ReadSavedWorkFixture("actor-saved-work-cpp.hex");
        var decoded = ZLinkCanonicalActorAcceptedJournal.Decode(encoded, 3);

        Assert.Equal(SourceFence("cpp-source", 7, "cpp", 9), decoded.Source);
        Assert.Equal(
            new ZLinkBackendActorRef(RoutingId.From("tgt"), "target-actor", 4),
            decoded.TargetActor
        );
        Assert.Equal(new MeshOperationId(11, 12), decoded.Frame.RouteContext.OperationId);
        Assert.Equal(45UL, decoded.Frame.RelocationReplyRouteId);
        Assert.Equal(5UL, decoded.Frame.RouteContext.TargetNodeGeneration);
        Assert.Equal(6UL, decoded.Frame.RouteContext.AuthorityOwnerGeneration);
        Assert.Equal(7UL, decoded.Frame.RouteContext.OwnerLeaseGeneration);
        Assert.Equal(
            Convert.FromHexString("F2020101000000000000000303637070"),
            decoded.Frame.Header
        );
        Assert.Equal("{}"u8.ToArray(), decoded.Frame.Body);
        Assert.Equal(0, decoded.Frame.RouteContext.MessageFollowHopCount);
        Assert.Equal(3L, decoded.Frame.ArrivalIndex);
    }

    [Theory]
    [InlineData(16, false)] // Binding generation.
    [InlineData(8, false)] // Session sequence.
    [InlineData(16, true)] // Binding generation followed by a truncated session sequence.
    public void Frozen_readers_reject_a_malformed_bound_session_source(
        int bytesBeforeSourceEnd,
        bool truncateSequence
    )
    {
        var source = SourceFence("session-owner", 41);
        var target = new ZLinkBackendActorRef(RoutingId.From("target-node"), "actor-1", 17);
        var frame = Frame(source);
        frame = frame with
        {
            BoundSessionSource = new(target.ActorId, 16, RoutingId.From([0xff]), "token", 43, 47),
            RouteContext = frame.RouteContext with { IsBoundSessionRoute = true },
        };
        var encoded = ZLinkCanonicalActorAcceptedJournal.Encode(new(frame, source), target);
        var sourceEnd = 4 + BinaryPrimitives.ReadUInt16BigEndian(encoded.AsSpan(2));
        Assert.True(ZLinkRelocationEnvelopeCodec.TryValidateCanonicalFrozenRecord(encoded));
        Assert.Equal(
            frame.BoundSessionSource,
            ZLinkCanonicalActorAcceptedJournal.Decode(encoded, 1).Frame.BoundSessionSource
        );
        Assert.NotNull(
            ZLinkRelocationEnvelopeCodec
                .DecodeCanonicalSavedWork(
                    1,
                    encoded,
                    new(1, "ActorType", target.ActorId, target.Generation, 4)
                )
                .CanonicalRequest
        );

        encoded.AsSpan(sourceEnd - bytesBeforeSourceEnd, sizeof(ulong)).Clear();
        if (truncateSequence)
        {
            encoded = encoded[..(sourceEnd - 1)];
            BinaryPrimitives.WriteUInt16BigEndian(encoded.AsSpan(2), (ushort)(sourceEnd - 5));
        }

        Assert.False(
            ZLinkRelocationEnvelopeCodec.TryValidateCanonicalFrozenRecord(
                encoded,
                out var truncated
            )
        );
        Assert.False(truncated);
        Assert.Throws<InvalidDataException>(() =>
            ZLinkCanonicalActorAcceptedJournal.Decode(encoded, 1)
        );
        Assert.Throws<InvalidDataException>(() =>
            ZLinkRelocationEnvelopeCodec.DecodeCanonicalSavedWork(
                1,
                encoded,
                new(1, "ActorType", target.ActorId, target.Generation, 4)
            )
        );
    }

    [Fact]
    public void Frozen_readers_reject_trailing_bytes_inside_the_source_block()
    {
        var encoded = ReadSavedWorkFixture("actor-saved-work-cpp.hex");
        var sourceLength = BinaryPrimitives.ReadUInt16BigEndian(encoded.AsSpan(2));
        BinaryPrimitives.WriteUInt16BigEndian(encoded.AsSpan(2), (ushort)(sourceLength + 1));

        Assert.False(ZLinkRelocationEnvelopeCodec.TryValidateCanonicalFrozenRecord(encoded));
        Assert.Throws<InvalidDataException>(() =>
            ZLinkCanonicalActorAcceptedJournal.Decode(encoded, 1)
        );
        Assert.Throws<InvalidDataException>(() =>
            ZLinkRelocationEnvelopeCodec.DecodeCanonicalSavedWork(
                1,
                encoded,
                new(1, "ActorType", "target-actor", 4, 6)
            )
        );
    }

    [Theory]
    [InlineData(0)] // Operation identity.
    [InlineData(22)] // Reply route.
    [InlineData(38)] // Target Actor generation.
    public void Frozen_projection_preserves_fields_that_validation_and_replay_reject(int offset)
    {
        var source = SourceFence("source-owner", 41);
        var target = new ZLinkBackendActorRef(RoutingId.From("target-node"), "actor-1", 17);
        var encoded = ZLinkCanonicalActorAcceptedJournal.Encode(new(Frame(source), source), target);
        var operationStart = 5 + BinaryPrimitives.ReadUInt16BigEndian(encoded.AsSpan(2));
        encoded
            .AsSpan(operationStart + offset, offset == 0 ? 2 * sizeof(ulong) : sizeof(ulong))
            .Clear();

        Assert.False(ZLinkRelocationEnvelopeCodec.TryValidateCanonicalFrozenRecord(encoded));
        Assert.Throws<InvalidDataException>(() =>
            ZLinkCanonicalActorAcceptedJournal.Decode(encoded, 1)
        );
        var projection = ZLinkRelocationEnvelopeCodec
            .DecodeCanonicalSavedWork(
                1,
                encoded,
                new(1, "ActorType", target.ActorId, target.Generation, 4)
            )
            .CanonicalRequest!;
        Assert.Equal(offset == 0 ? 0UL : 2UL, projection.OperationLow);
        Assert.Equal(offset == 22 ? 0UL : 7UL, projection.ReplyRouteId);
        Assert.Equal(offset == 38 ? 0UL : target.Generation, projection.TargetSpotGeneration);
    }

    [Fact]
    public void Frozen_replay_applies_mesh_metadata_rules_to_decoded_metadata()
    {
        var fixture = ReadSavedWorkFixture("actor-saved-work-cpp.hex");
        var metadataStart = 4 + BinaryPrimitives.ReadUInt16BigEndian(fixture.AsSpan(2));
        byte[] encoded =
        [
            .. fixture.AsSpan(0, metadataStart),
            1,
            1,
            1,
            1,
            (byte)'k',
            0,
            1,
            0,
            .. fixture.AsSpan(metadataStart + 1),
        ];

        Assert.True(ZLinkRelocationEnvelopeCodec.TryValidateCanonicalFrozenRecord(encoded));
        var projected = ZLinkRelocationEnvelopeCodec
            .DecodeCanonicalSavedWork(1, encoded, new(1, "ActorType", "target-actor", 4, 6))
            .CanonicalRequest!;
        Assert.Equal("\0", projected.Metadata.Find("k"));
        Assert.Throws<InvalidDataException>(() =>
            ZLinkCanonicalActorAcceptedJournal.Decode(encoded, 1)
        );
    }

    private static byte[] ReadSavedWorkFixture(string fileName)
    {
        using var resource =
            typeof(CanonicalActorAcceptedJournalTests).Assembly.GetManifestResourceStream(
                fileName
            )!;
        using var reader = new StreamReader(resource);
        return Convert.FromHexString(reader.ReadToEnd().Trim());
    }

    private static ZLinkActorHandoffFrame Frame(ZLinkServiceWireCodec.RequestSourceFence source)
    {
        var header = ZLinkStreamProtocolDefaults.EncodeHeader(
            new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Request,
                ZlinkStreamCodec.Raw,
                ZlinkStreamHeaderFlags.None,
                new ZlinkStreamRequestSeq(1),
                "packet",
                ZlinkStreamMetadata.Empty
            )
        );
        return new ZLinkActorHandoffFrame(
            Zlink.Framework.Runtime.Dispatch.ZLinkApplicationJobOrigin.Remote,
            [],
            0,
            source.NodeRid.ToBytes().ToArray(),
            [],
            7,
            1,
            header.ToArray(),
            [1],
            1,
            new ZLinkBackendActorRouteContext(
                new MeshOperationId(1, 2),
                0,
                3,
                4,
                5,
                ReplyRequestId: 7
            ),
            source.NodeGeneration,
            RelocationReplyRouteId: 7
        );
    }

    private static ZLinkServiceWireCodec.RequestSourceFence SourceFence(
        string ownerId,
        ulong lease,
        string nodeRid = "source-node",
        ulong nodeGeneration = 37
    ) => new(ownerId, lease, RoutingId.From(nodeRid), nodeGeneration);
}
