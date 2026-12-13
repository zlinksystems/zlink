using Google.Protobuf;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime.Protocol;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using Zlink.Framework.Runtime.Streams;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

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
        Assert.Equal(
            "0000000200000013F20200010000000000000001067061636B65740000000101",
            Convert.ToHexString(encoded.Payload!.Value.Span)
        );
    }

    [Fact]
    public void Saved_work_reads_the_protobuf_journal_application_payload()
    {
        var encoded = ReadVector("base");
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
        var expected = ReadVector("local");
        Assert.Equal(expected.Head.ToByteArray(), encoded.Head.ToByteArray());
        Assert.Equal(expected.Payload!.Value.ToArray(), encoded.Payload!.Value.ToArray());
        var decoded = ZLinkCanonicalActorAcceptedJournal.Decode(encoded, frame.ArrivalIndex);

        Assert.True(IsValid(encoded));
        Assert.Equal(encoded.MeasureLength(), decoded.Frame.CanonicalEncodedLength);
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

        Assert.True(IsValid(encoded));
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
        Assert.Throws<InvalidDataException>(() => ReadFrozen("090100", ""));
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
        Assert.Equal(new byte[] { 0xff, 0 }, encoded.Head.Source.Case1.SourceNodeRid.ToByteArray());
        var job = ZLinkRelocationEnvelopeCodec.ProjectSavedWork(
            1,
            encoded,
            new(1, "ActorType", target.ActorId, target.Generation, 4)
        );
        var decoded = ZLinkCanonicalActorAcceptedJournal.Decode(job.RequireFrozenRecord(), 1);

        Assert.Equal(source, decoded.Source);
        Assert.Equal(target, decoded.TargetActor);
        Assert.Equal(source.NodeRid.ToHex(), job.RequestSource!.NodeRid);
        Assert.Equal(target.NodeRid.ToHex(), job.CanonicalRequest!.TargetNodeRid);
    }

    [Fact]
    public void Saved_work_reads_the_cpp_writer_vector()
    {
        var encoded = ReadVector("cpp");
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
        Assert.True(IsValid(encoded));
        Assert.Equal(
            frame.BoundSessionSource,
            ZLinkCanonicalActorAcceptedJournal.Decode(encoded, 1).Frame.BoundSessionSource
        );
        Assert.NotNull(
            ZLinkRelocationEnvelopeCodec
                .ProjectSavedWork(
                    1,
                    encoded,
                    new(1, "ActorType", target.ActorId, target.Generation, 4)
                )
                .CanonicalRequest
        );

        var identity = new ZLinkServiceWireCodec.RelocationObjectRecord(
            (byte)ZLinkPlacementObjectKind.Actor,
            "ActorType",
            target.ActorId,
            target.Generation,
            4
        );
        Assert.Single(
            ReadSavedWork(encoded.Head.ToByteArray(), encoded.Payload!.Value, identity).Participants
        );

        if (bytesBeforeSourceEnd == 16)
            encoded.Head.Source.Case4.SourceBindingGeneration = 0;
        if (bytesBeforeSourceEnd == 8 || truncateSequence)
            encoded.Head.Source.Case4.SourceSessionSequence = 0;

        Assert.False(IsValid(encoded));
        Assert.Throws<InvalidDataException>(() =>
            ReadFrozen(
                Convert.ToHexString(encoded.Head.ToByteArray()),
                Convert.ToHexString(encoded.Payload!.Value.Span)
            )
        );
        Assert.Throws<InvalidDataException>(() =>
            ReadSavedWork(encoded.Head.ToByteArray(), encoded.Payload!.Value, identity)
        );
    }

    [Fact]
    public void Frozen_readers_reject_trailing_bytes_inside_the_source_block()
    {
        var encoded = ReadVector("cpp");
        var head = encoded.Head.ToByteArray();
        head[3]++; // Include the operation field tag in the nested source.
        Assert.Throws<InvalidDataException>(() =>
            ReadFrozen(Convert.ToHexString(head), Convert.ToHexString(encoded.Payload!.Value.Span))
        );
        var target = encoded.Head.Body.Case10.TargetActor;
        var identity = new ZLinkServiceWireCodec.RelocationObjectRecord(
            (byte)ZLinkPlacementObjectKind.Actor,
            "ActorType",
            target.ActorId,
            target.ActorObjectGeneration,
            6
        );
        Assert.Single(
            ReadSavedWork(encoded.Head.ToByteArray(), encoded.Payload!.Value, identity).Participants
        );
        Assert.Throws<InvalidDataException>(() =>
            ReadSavedWork(head, encoded.Payload!.Value, identity)
        );
    }

    private static ZLinkRelocationEnvelope ReadSavedWork(
        byte[] frozenHead,
        ReadOnlyMemory<byte> payload,
        ZLinkServiceWireCodec.RelocationObjectRecord identity
    )
    {
        using var stream = new MemoryStream();
        ZLinkRelocationEnvelopeCodec.WriteStreamRoot(
            stream,
            new Guid("00000000-0000-0001-0000-000000000002"),
            identity,
            0
        );
        ZLinkRelocationEnvelopeCodec.WriteStreamRecord(
            stream,
            new() { ApplicationState = new() { ParticipantId = 1 } },
            default
        );

        using var work = new MemoryStream();
        using (var output = new CodedOutputStream(work, leaveOpen: true))
        {
            output.WriteTag(Pb.SavedWorkEntry.ParticipantIdFieldNumber, WireFormat.WireType.Varint);
            output.WriteUInt64(1);
            output.WriteTag(Pb.SavedWorkEntry.OrderFieldNumber, WireFormat.WireType.Varint);
            output.WriteUInt64(1);
            output.WriteTag(
                Pb.SavedWorkEntry.RecordFieldNumber,
                WireFormat.WireType.LengthDelimited
            );
            output.WriteBytes(ByteString.CopyFrom(frozenHead));
        }

        using var header = new MemoryStream();
        using (var output = new CodedOutputStream(header, leaveOpen: true))
        {
            output.WriteTag(
                Pb.RelocationRecordHeader.PayloadLengthFieldNumber,
                WireFormat.WireType.Varint
            );
            output.WriteUInt64((ulong)payload.Length);
            output.WriteTag(
                Pb.RelocationRecordHeader.SavedWorkFieldNumber,
                WireFormat.WireType.LengthDelimited
            );
            output.WriteBytes(ByteString.CopyFrom(work.ToArray()));
        }
        using (var output = new CodedOutputStream(stream, leaveOpen: true))
            output.WriteBytes(ByteString.CopyFrom(header.ToArray()));
        stream.Write(payload.Span);
        var bytes = stream.ToArray();
        return ZLinkRelocationEnvelopeCodec.DecodeOwned(
            bytes,
            expectedStream: (
                (ulong)bytes.Length,
                GeneratedRelocationCodecConformanceTests.ReferenceCrc32C(bytes)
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
        if (offset == 0)
            encoded.Head.OperationId = new();
        if (offset == 22)
            encoded.Head.ReplyRoute.Case4.ReplyRouteId = 0;
        if (offset == 38)
            encoded.Head.Body.Case10.TargetActor.ActorObjectGeneration = 0;

        Assert.False(IsValid(encoded));
        Assert.Throws<InvalidDataException>(() =>
            ReadFrozen(
                Convert.ToHexString(encoded.Head.ToByteArray()),
                Convert.ToHexString(encoded.Payload!.Value.Span)
            )
        );
        var projection = ZLinkRelocationEnvelopeCodec
            .ProjectSavedWork(1, encoded, new(1, "ActorType", target.ActorId, target.Generation, 4))
            .CanonicalRequest!;
        Assert.Equal(offset == 0 ? 0UL : 2UL, projection.OperationLow);
        Assert.Equal(offset == 22 ? 0UL : 7UL, projection.ReplyRouteId);
        Assert.Equal(offset == 38 ? 0UL : target.Generation, projection.TargetSpotGeneration);
    }

    [Fact]
    public void Frozen_replay_applies_mesh_metadata_rules_to_decoded_metadata()
    {
        var encoded = ReadVector("cpp");
        encoded.Head.Metadata = new()
        {
            Items =
            {
                new Pb.MetadataEntry { Key = "k", Value = "\0" },
            },
        };
        Assert.False(IsValid(encoded));
        var projected = ZLinkRelocationEnvelopeCodec
            .ProjectSavedWork(1, encoded, new(1, "ActorType", "target-actor", 4, 6))
            .CanonicalRequest!;
        Assert.Equal("\0", Assert.Single(projected.Metadata!.Items).Value);
        Assert.Throws<InvalidDataException>(() =>
            ReadFrozen(
                Convert.ToHexString(encoded.Head.ToByteArray()),
                Convert.ToHexString(encoded.Payload!.Value.Span)
            )
        );
    }

    // Protoc encoded the v2 protobuf headers for the original .NET and C++ fixture field values.
    // The multipart payloads retain the corresponding independently specified stream part bytes.
    private static ZLinkServiceWireCodec.FrozenRecord ReadVector(string vector) =>
        vector switch
        {
            "base" => ReadFrozen(
                "0A280A260A0B736F757263652D6E6F64651125000000000000001A0C736F757263652D6F776E657220291A0B090100000000000000100220052A0422020807326352610A250A076163746F722D3110111A0B7461726765742D6E6F64652103000000000000002804300512380A175A4C696E6B4672616D65776F726B4D756C746970617274121D6170706C69636174696F6E2F782D7A6C696E6B2D6D756C746970617274",
                "0000000200000013F20200010000000000000001067061636B65740000000101"
            ),
            "cpp" => ReadFrozen(
                "0A1E0A1C0A036370701109000000000000001A0A6370702D736F7572636520071A0B090B00000000000000100C20052A042202082D3260525E0A220A0C7461726765742D6163746F7210041A037467742105000000000000002806300712380A175A4C696E6B4672616D65776F726B4D756C746970617274121D6170706C69636174696F6E2F782D7A6C696E6B2D6D756C746970617274",
                "0000000200000010F2020101000000000000000303637070000000027B7D"
            ),
            "local" => ReadFrozen(
                "0A280A260A0B736F757263652D6E6F64651125000000000000001A0C736F757263652D6F776E657220291292010A6C0A185F5F7A6C696E6B2E6163746F725265706C61794672616D651250415170795A584273655331756232526C414141414141414141424D4A6332567A63326C7662693078414141414141414141456B4141414142414141414251454C59574E3062334974636D567762486B3D0A220A1D5F5F7A6C696E6B2E6D657373616765466F6C6C6F77486F70436F756E741201321A140988776655443322111080FEBBEFCDF9AED5990120052A0422020849326352610A250A076163746F722D3110111A0B7461726765742D6E6F6465211700000000000000281D301F12380A175A4C696E6B4672616D65776F726B4D756C746970617274121D6170706C69636174696F6E2F782D7A6C696E6B2D6D756C746970617274",
                "0000000200000026F202010900000000000000470B67616D652E6C6F6F6B75700D636F7272656C6174696F6E2D310000000401020304"
            ),
            _ => throw new ArgumentOutOfRangeException(nameof(vector)),
        };

    private static ZLinkServiceWireCodec.FrozenRecord ReadFrozen(string head, string payload)
    {
        try
        {
            var record = new ZLinkServiceWireCodec.FrozenRecord(
                Pb.FrozenRecord.Parser.ParseFrom(Convert.FromHexString(head)),
                Convert.FromHexString(payload)
            );
            if (!IsValid(record))
                throw new InvalidDataException("Invalid frozen record.");
            return record;
        }
        catch (InvalidProtocolBufferException error)
        {
            throw new InvalidDataException("Malformed frozen record.", error);
        }
    }

    private static bool IsValid(ZLinkServiceWireCodec.FrozenRecord record) =>
        ServiceWireValidator.Validate(record.Head) is null;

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
