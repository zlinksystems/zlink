using Google.Protobuf;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class EntrySpotActorDispatchTests
{
    private const string RelocatedRoomType = "Tests.InstanceSpot";

    [Theory]
    [InlineData(false, 0)]
    [InlineData(true, 0)]
    [InlineData(true, 1)]
    public async Task InstanceSpotRelocationReplaysSavedWorkAndBoundaryRelay(
        bool relay,
        int replayedPrefixCount
    )
    {
        var node = new JoinedActivationNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            includeActorFactory: false,
            includeInstanceSpotRoute: true,
            instanceSpotType: typeof(RelocatedRoomSpot)
        );
        var ct = CancellationToken.None;
        try
        {
            var target = runtime.GetSpotNodeRuntime("entry");
            var prepared = await target.Catalog.PrepareInstanceReservedAsync(
                RelocatedRoomType,
                "room",
                17,
                29,
                ct,
                relocationTarget: true
            );
            try
            {
                var activation = prepared.Activation;
                var seal = Assert.IsType<ZLinkSpotRelocationSeal>(
                    await activation.TrySealRelocationAsync()
                );
                using var stream = new MemoryStream();
                ZLinkRelocationEnvelopeCodec.WriteStreamRoot(
                    stream,
                    new Guid("00000000-0000-0001-0000-000000000002"),
                    new(
                        (byte)ZLinkPlacementObjectKind.InstanceSpot,
                        RelocatedRoomType,
                        "room",
                        17,
                        0
                    ),
                    0
                );
                ZLinkRelocationEnvelopeCodec.WriteStreamRecord(
                    stream,
                    new() { ApplicationState = new() { ParticipantId = 1 } },
                    default
                );
                if (!relay)
                {
                    ZLinkRelocationEnvelopeCodec.WriteStreamSavedWork(
                        stream,
                        1,
                        new(1, RelocatedRoomRecord(false))
                    );
                    ZLinkRelocationEnvelopeCodec.WriteStreamSavedWork(
                        stream,
                        1,
                        new(2, RelocatedRoomRecord(true))
                    );
                }
                else if (replayedPrefixCount > 0)
                {
                    ZLinkRelocationEnvelopeCodec.WriteStreamSavedWork(
                        stream,
                        1,
                        new(5, RelocatedRoomRecord(false))
                    );
                }
                var encoded = stream.ToArray();
                var envelope = ZLinkRelocationEnvelopeCodec.DecodeOwned(
                    encoded,
                    expectedStream: (
                        (ulong)encoded.Length,
                        GeneratedRelocationCodecConformanceTests.ReferenceCrc32C(encoded)
                    )
                );
                var stage = new TargetStage(
                    target,
                    prepared,
                    envelope,
                    [],
                    RelocatedRoomType,
                    "entry",
                    RoutingId.From("target"),
                    13,
                    new("target-owner", 23),
                    "store-version",
                    "room-relocation",
                    1,
                    TimeSpan.MaxValue,
                    [],
                    seal,
                    new Dictionary<ZLinkActorId, ulong>(),
                    19,
                    29,
                    "entry",
                    31,
                    new("target-owner", 37),
                    1
                )
                {
                    SavedRecords = Assert
                        .Single(envelope.Participants)
                        .AcceptedJobs.Select(static job =>
                            ZLinkSpotRelocationReplay.Create(job, "entry", members: [])
                        )
                        .ToArray(),
                };
                if (relay)
                {
                    var data = new ZLinkServiceWireCodec.RelocationDataRecord(
                        new(1, 2),
                        1,
                        new("target-owner", 23, RoutingId.From("target"), 13, "store-version"),
                        ZLinkRelocationRole.Source,
                        new(
                            (byte)ZLinkPlacementObjectKind.InstanceSpot,
                            RelocatedRoomType,
                            "room",
                            17,
                            0
                        ),
                        RelocatedRoomRecord(false, multipart: true)
                    );
                    var request = data with
                    {
                        FrozenRecord = RelocatedRoomRecord(true, multipart: true),
                    };
                    var batch = new[] { data, request };
                    var checksum = ZLinkRelocationBoundaryBatch.EncodeAndComputeChecksum(batch);
                    foreach (var record in batch.Take(replayedPrefixCount).Concat(batch))
                    {
                        Assert.True(
                            ServiceWireIngressTestDecoders.TryDecodeRelocationData(
                                ZLinkServiceWireCodec.EncodeRelocationData(record),
                                out var decoded,
                                out _
                            )
                        );
                        await stage.AppendCanonicalInboundDataAsync(decoded);
                    }
                    stage.ValidateBoundary(
                        new(
                            data.RelocationId,
                            1,
                            data.Coordinator,
                            ZLinkRelocationRole.Source,
                            data.Object,
                            2,
                            checksum
                        )
                    );
                    var held = stage
                        .SnapshotAcceptedJobs(stage.SpotParticipant)
                        .Skip(stage.SpotParticipant.AcceptedJobs.Count)
                        .ToArray();
                    Assert.Equal(
                        replayedPrefixCount > 0 ? new[] { 6UL, 7UL } : new[] { 1UL, 2UL },
                        held.Select(static job => job.AcceptedSequence)
                    );
                    Assert.Equal(data.FrozenRecord.Head, held[0].RequireFrozenRecord().Head);
                    Assert.Equal(request.FrozenRecord.Head, held[1].RequireFrozenRecord().Head);
                    Assert.Equal(
                        data.FrozenRecord.Payload!.Value.ToArray(),
                        held[0].Payload.ToArray()
                    );
                    Assert.Equal(
                        request.FrozenRecord.Payload!.Value.ToArray(),
                        held[1].Payload.ToArray()
                    );
                }
                var spot = Assert.IsType<RelocatedRoomSpot>(activation.Spot);
                Assert.Empty(spot.Deliveries);
                var replies = new List<ulong>();
                var deliveries = new List<Task>();
                foreach (var replay in stage.SnapshotSpotReplays())
                {
                    var journal = Assert.IsType<ZLinkSpotRelocationReplay.Route>(replay).Journal;
                    Assert.Contains(
                        journal.Metadata!.Items,
                        static item => item.Key == "k" && item.Value == "v"
                    );
                    Assert.Equal("source-room", journal.SpotId);
                    var delivery = await activation.AdmitRelocationReplayAsync(
                        replay,
                        seal,
                        (reply, _) =>
                        {
                            if (journal.ReplyRouteId == 0)
                                return ValueTask.CompletedTask;
                            Assert.NotNull(reply);
                            Assert.Equal(RoutingId.From("source"), journal.SourceNodeRid);
                            Assert.Equal(new MeshOperationId(1UL << 63, 37), journal.OperationId);
                            Assert.Equal(41UL, journal.RequestSequence);
                            var replyParts = reply.Select(Message.From).ToArray();
                            Assert.Equal(
                                "request",
                                ZLinkClientCallCodec
                                    .DecodeEnvelopeReplyAndDispose<ProbeReply>(
                                        replyParts,
                                        "empty relocation reply",
                                        "failed relocation reply",
                                        runtime.Registration.Codecs
                                    )
                                    .Value
                            );
                            replies.Add(journal.ReplyRouteId);
                            return ValueTask.CompletedTask;
                        },
                        ct
                    );
                    deliveries.Add(delivery);
                }
                Assert.Empty(spot.Deliveries);
                Assert.True(
                    await activation.OpenRelocationTargetAdmissionAsync(
                        seal,
                        static () => { },
                        static () => ValueTask.CompletedTask
                    )
                );
                await Task.WhenAll(deliveries).WaitAsync(TimeSpan.FromSeconds(30), ct);
                Assert.Equal(
                    replayedPrefixCount > 0
                        ? new[] { "send", "send", "request" }
                        : new[] { "send", "request" },
                    spot.Deliveries
                );
                Assert.Equal(new[] { 41UL }, replies);
            }
            finally
            {
                await target.Catalog.DiscardReservedAsync(prepared);
            }
        }
        finally
        {
            await runtime.StopAsync(ct);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void InstanceSpotRelocationSourceWritesOriginalReadyOperation(bool request)
    {
        var route = RelocatedRoomRoute();
        using var header = ZLinkEnvelopeCodec.EncodeHeader(
            new(
                request ? ZLinkMessageKind.Request : ZLinkMessageKind.Command,
                "entry",
                "room-packet",
                "application/octet-stream",
                request ? "41" : null,
                null,
                null,
                null,
                null,
                "source-room"
            )
        );
        using var body = Message.From(new byte[] { 3, 5, 8 });
        var source = RoutingId.From("source");
        var operation = request ? new MeshOperationId(1UL << 63, 37) : default;
        using var received = new ZLinkBackendRouteReceived(
            [header, body],
            source,
            "source-room",
            request ? 41UL : null,
            request ? _ => SubmitResult.Ok : null,
            operationId: operation,
            targetNodeGeneration: 13,
            authorityOwnerGeneration: 19,
            ownerLeaseGeneration: 23,
            sourceNodeGeneration: 7,
            requestSource: new("source-owner", 11, source, 7),
            readyInstanceRoute: route
        );
        var jobs = ZLinkSpotRetireScheduler.ResolveFrozenAcceptedJobs([
            new(1, ZLinkSpotAcceptedJournal.Encode(received, request ? 41UL : 0)),
        ]);
        var inventory = new ZLinkRelocationEnvelope(
            Guid.NewGuid(),
            1,
            new byte[32],
            [
                new(
                    new("spot:room"),
                    ZLinkPlacementObjectKind.InstanceSpot,
                    17,
                    19,
                    default,
                    jobs,
                    []
                ),
            ]
        );

        var saved = ZLinkCanonicalSpotRelocationWriter.CreateInitial(
            inventory,
            "room",
            RelocatedRoomType,
            RoutingId.From(route.TargetNodeRid.Span),
            0
        );
        var wire = Assert
            .Single(Assert.Single(saved.Participants).AcceptedJobs)
            .RequireFrozenRecord()
            .Head;
        Assert.Equal(Pb.FrozenRecordBody.SelectedCaseOneofCase.Case14, wire.Body.SelectedCaseCase);
        Assert.Equal(request, wire.HasOperationKind);
        if (request)
            Assert.Equal(Pb.MeshOperationKind.InstanceSpotRequest, wire.OperationKind);
        Assert.Equal(operation.High, wire.OperationId?.High ?? 0);
        Assert.Equal(operation.Low, wire.OperationId?.Low ?? 0);
        var instance = wire.Body.Case14;
        Assert.Equal(
            route.Authority.ObjectGeneration,
            instance.Route.Case1.Authority.ObjectGeneration
        );
        Assert.Equal(route.Authority.OwnerId, instance.Route.Case1.Authority.OwnerId);
        Assert.Equal(
            route.Authority.AuthorityOwnerGeneration,
            instance.Route.Case1.Authority.AuthorityOwnerGeneration
        );
        Assert.Equal(
            route.Authority.LeaseGeneration,
            instance.Route.Case1.Authority.LeaseGeneration
        );
        Assert.Equal(route.Authority.StoreVersion, instance.Route.Case1.Authority.StoreVersion);
        Assert.Equal(
            request ? Pb.InstanceOperationKind.Request : Pb.InstanceOperationKind.Send,
            instance.OperationKind
        );
    }

    private static Pb.InstanceRouteV1.Types.Case1 RelocatedRoomRoute() =>
        new()
        {
            TargetNodeRid = ByteString.CopyFromUtf8("target"),
            TargetNodeGeneration = 13,
            TargetSpotId = "room",
            Authority = new()
            {
                ObjectGeneration = 17,
                OwnerId = "target-owner",
                AuthorityOwnerGeneration = 19,
                LeaseGeneration = 23,
                StoreVersion = "store-version",
            },
            InstanceIntent = true,
        };

    private static ZLinkServiceWireCodec.FrozenRecord RelocatedRoomRecord(
        bool request,
        bool javaInput = false,
        bool multipart = false
    )
    {
        // The source fence, Ready route, metadata and operation values are
        // shared with Java ZLinkInstanceSpotFrozenRecordTest.
        var payload = request
            ? """{"value":"request"}"""u8.ToArray()
            : """{"value":"send"}"""u8.ToArray();
        var packetName = request ? "room-query" : "room-packet";
        var descriptor = new Pb.PayloadDescriptor
        {
            PacketName = packetName,
            ContentType = "application/json",
        };
        if (javaInput)
        {
            descriptor.PacketName = "room-packet";
            descriptor.ContentType = "application/octet-stream";
            payload = [3, 5, 8];
        }
        else if (multipart)
        {
            using var header = ZLinkEnvelopeCodec.EncodeHeader(
                new(
                    request ? ZLinkMessageKind.Request : ZLinkMessageKind.Command,
                    "entry",
                    packetName,
                    "application/json",
                    request ? "41" : null,
                    null,
                    null,
                    null,
                    null,
                    "source-room"
                )
            );
            descriptor = ZLinkServiceWireCodec.FrameworkMultipartDescriptor();
            payload = ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload(
                (ReadOnlyMemory<byte>[])[header.ToArray(), payload]
            );
        }
        var head = new Pb.FrozenRecord
        {
            Source = new()
            {
                Case2 = new()
                {
                    SourceNodeRid = ByteString.CopyFromUtf8("source"),
                    SourceNodeGeneration = 7,
                    SourceOwnerId = "source-owner",
                    SourceOwnerLeaseGeneration = 11,
                    SourceSpotId = "source-room",
                },
            },
            Metadata = new()
            {
                Items =
                {
                    new Pb.MetadataEntry { Key = "k", Value = "v" },
                },
            },
            Body = new()
            {
                Case14 = new()
                {
                    Route = new()
                    {
                        Case1 = new()
                        {
                            TargetNodeRid = ByteString.CopyFromUtf8("target"),
                            TargetNodeGeneration = 13,
                            TargetSpotId = "room",
                            Authority = new()
                            {
                                ObjectGeneration = 17,
                                AuthorityOwnerGeneration = 19,
                                LeaseGeneration = 23,
                                OwnerId = "target-owner",
                                StoreVersion = "store-version",
                            },
                            InstanceIntent = false,
                        },
                    },
                    SourceNodeGeneration = 7,
                    OperationKind = request
                        ? Pb.InstanceOperationKind.Request
                        : Pb.InstanceOperationKind.Send,
                    PayloadDescriptor = descriptor,
                },
            },
        };
        if (request)
        {
            head.OperationId = new() { High = 1UL << 63, Low = 37 };
            head.OperationKind = Pb.MeshOperationKind.InstanceSpotRequest;
            head.ReplyRoute = new() { Case5 = new() { ReplyRouteId = 41 } };
        }
        return new(head, payload);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void InstanceSpotRelocationReadsJavaReferenceFrozenRecord(bool request)
    {
        var encoded = RelocatedRoomRecord(request, javaInput: true);
        Assert.Null(ServiceWireValidator.Validate(encoded.Head));
        var job = ZLinkRelocationEnvelopeCodec.ProjectSavedWork(
            1,
            encoded,
            new((byte)ZLinkPlacementObjectKind.InstanceSpot, RelocatedRoomType, "room", 17, 0)
        );
        var projection = Assert.IsType<ZLinkCanonicalAcceptedRequest>(job.CanonicalRequest);
        Assert.Equal("room", projection.TargetSpotId);
        Assert.Equal(17UL, projection.TargetSpotGeneration);
        Assert.Equal(RoutingId.From("source").ToHex(), projection.Source.NodeRid);
        Assert.Equal(7UL, projection.Source.NodeGeneration);
        Assert.Equal("source-room", projection.SourceSpotId);
        Assert.Equal(request ? 41UL : 0, projection.ReplyRouteId);
        Assert.Equal("room-packet", projection.ApplicationPayload.PacketName);
        Assert.Equal("application/octet-stream", projection.ApplicationPayload.ContentType);
        Assert.Equal(new byte[] { 3, 5, 8 }, projection.ApplicationPayload.Payload.ToArray());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void InstanceSpotRelocationRejectsAnOperationIdThatDisagreesWithTheInnerKind(
        bool request
    )
    {
        var wire = RelocatedRoomRecord(request, javaInput: true);
        wire.Head.OperationId = new() { Low = request ? 0UL : 1UL };
        Assert.NotNull(ServiceWireValidator.Validate(wire.Head));

        using var stream = new MemoryStream();
        ZLinkRelocationEnvelopeCodec.WriteStreamRoot(
            stream,
            new Guid("00000000-0000-0001-0000-000000000002"),
            new((byte)ZLinkPlacementObjectKind.InstanceSpot, RelocatedRoomType, "room", 17, 0),
            0
        );
        ZLinkRelocationEnvelopeCodec.WriteStreamRecord(
            stream,
            new() { ApplicationState = new() { ParticipantId = 1 } },
            default
        );
        ZLinkRelocationEnvelopeCodec.WriteStreamSavedWork(stream, 1, new(1, wire));
        var encoded = stream.ToArray();
        Assert.Throws<InvalidDataException>(() =>
            ZLinkRelocationEnvelopeCodec.DecodeOwned(
                encoded,
                expectedStream: (
                    (ulong)encoded.Length,
                    GeneratedRelocationCodecConformanceTests.ReferenceCrc32C(encoded)
                )
            )
        );
    }

    private sealed class RelocatedRoomSpot(IZLinkInstanceSpotContext context) : IZLinkInstanceSpot
    {
        public IZLinkInstanceSpotContext Context { get; } = context;
        internal List<string> Deliveries { get; } = [];

        public void Configure()
        {
            Context.Handlers.AddPacket<RelocatedRoomSend>();
            Context.Handlers.AddPacket<RelocatedRoomRequest>();
        }
    }

    [ZLinkPacket("room-packet")]
    private sealed record RelocatedRoomMessage(string Value);

    [ZLinkPacket("room-query")]
    private sealed record RelocatedRoomQuery(string Value);

    private sealed class RelocatedRoomSend
        : IZLinkSpotPacketHandler<RelocatedRoomSpot, RelocatedRoomMessage>
    {
        public ValueTask HandleAsync(
            RelocatedRoomSpot spot,
            IZLinkMessageContext context,
            RelocatedRoomMessage message,
            CancellationToken cancellationToken
        )
        {
            spot.Deliveries.Add(message.Value);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class RelocatedRoomRequest
        : IZLinkSpotRequestHandler<RelocatedRoomSpot, RelocatedRoomQuery, ProbeReply>
    {
        public ValueTask<ProbeReply> HandleAsync(
            RelocatedRoomSpot spot,
            IZLinkMessageContext context,
            RelocatedRoomQuery message,
            CancellationToken cancellationToken
        )
        {
            spot.Deliveries.Add(message.Value);
            return ValueTask.FromResult(new ProbeReply(message.Value));
        }
    }
}
