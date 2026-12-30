using System.Collections.Concurrent;
using System.Diagnostics;
using System.Reflection;
using System.Text.Json;
using Google.Protobuf;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.Contracts.Streams;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Backend.DotNet;
using Zlink.Framework.Runtime.Backend.DotNet.Wrappers;
using Zlink.Framework.Runtime.Codecs;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using Zlink.Framework.Runtime.Timers;
using Zlink.Framework.UnitTests.Runtime;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;
using WireCommand = Zlink.Framework.Runtime.Protocol.ServiceWireV1.ServiceRecord.CommandOneofCase;

namespace Zlink.Framework.UnitTests;

public sealed partial class StatefulServiceRuntimeTests
{
    private const int LocalActorPayloadSize = 4096;

    [Theory]
    [InlineData("user-spot-create-v2.json", (byte)WireCommand.UserSpotCreate)]
    [InlineData("user-spot-close-v2.json", (byte)WireCommand.UserSpotClose)]
    [InlineData("actor-create-v2.json", (byte)WireCommand.ActorCreate)]
    public void Runtime_accepts_generated_v2_creation_commands(string golden, byte wireCommand)
    {
        var command = (WireCommand)wireCommand;
        using var document = JsonDocument.Parse(
            File.ReadAllText(Common.FrameworkTestEnvironment.GetWirePath($"golden/{golden}"))
        );
        var frame = Convert.FromHexString(
            document
                .RootElement.GetProperty("canonical")[0]
                .GetProperty("framesHex")[0]
                .GetString()!
        );
        if (command == WireCommand.ActorCreate)
        {
            Assert.True(
                ServiceWireIngressTestDecoders.TryDecodeActorCreateOperation(
                    frame,
                    out var decoded,
                    out _
                )
            );
            Assert.Equal(frame, ZLinkServiceWireCodec.EncodeActorCreate(decoded.Operation));
        }
        else
        {
            Assert.True(
                ServiceWireIngressTestDecoders.TryDecodeUserSpotOperation(
                    frame,
                    out var decoded,
                    out _
                )
            );
            Assert.Equal(command, decoded.Command);
            Assert.Equal(
                frame,
                command == WireCommand.UserSpotCreate
                    ? ZLinkServiceWireCodec.EncodeUserSpotCreate(decoded.Create)
                    : ZLinkServiceWireCodec.EncodeUserSpotClose(decoded.Close)
            );
        }
    }

    [Fact]
    public void ActorCreationWireAndDurableTerminalPreserveIdentityAndRejectedReply()
    {
        var target = RoutingId.From("actor-target");
        var actor = new ActorRef("actor-1", 17, "play", target);
        var completion = new ActorCreateCompletion(ActorCreateResult.Created, actor);
        var replyFrame = ZLinkServiceWireCodec.EncodeActorCreateReply(
            31,
            RequestResult.Ok,
            Pb.FrameworkErrorCode.Unspecified,
            completion
        );
        using var frame = ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, replyFrame);
        Assert.True(
            ZLinkServiceWireCodec.TryDecodeCreationReply(
                [frame],
                MeshOperationKind.ActorCreate,
                "play",
                target,
                out var reply,
                out var decoded,
                out _
            )
        );
        Assert.Equal(31UL, reply.Correlation);
        Assert.Equal(actor, Assert.IsType<ActorCreateCompletion>(decoded).Actor);

        var authority = new ZLinkActorAuthorityPayload(
            ZLinkActorAuthorityState.Creating,
            "player",
            "actor-1",
            "entry-1",
            13,
            ZLinkSpotKind.Entry,
            "owner-1",
            23,
            "mesh-a",
            target,
            29
        );
        var encodedAuthority = ZLinkActorAuthorityPayloadCodec.Encode(authority);
        Assert.True(
            ZLinkActorAuthorityPayloadCodec.TryDecode(encodedAuthority, out var decodedAuthority)
        );
        Assert.Equal(authority, decodedAuthority);

        var terminal = new ActorCreateOperationTerminal(
            RequestResult.Ok,
            Pb.FrameworkErrorCode.Unspecified,
            new ActorCreateCompletion(ActorCreateResult.Rejected, actor),
            (
                new()
                {
                    PacketName = ZLinkApplicationPayloadEnvelopeCodec.CreationPacketName,
                    ContentType = ZLinkServiceRuntimeRules.FrameworkJsonContentType,
                },
                ByteString.CopyFrom("\"BwgJ\""u8)
            )
        );

        var encodedTerminal = ZLinkActorCreationTerminalCodec.Encode(terminal);
        Assert.True(
            ZLinkActorCreationTerminalCodec.TryDecode(encodedTerminal, out var decodedTerminal)
        );
        Assert.Equal(
            ActorCreateResult.Rejected,
            ZLinkActorCreationTerminalCodec.ProjectCompletion(decodedTerminal.Creation)!.Result
        );
        Assert.Equal("ZLinkFrameworkCreationRequest", decodedTerminal.PayloadDescriptor.PacketName);
        Assert.Equal("application/json", decodedTerminal.PayloadDescriptor.ContentType);
        Assert.Equal("\"BwgJ\""u8.ToArray(), decodedTerminal.Payload.ToByteArray());
    }

    [Fact]
    public void RelocationApplicationPayloadEnvelopePreservesContentTypeAndPayload()
    {
        var encoded = ZLinkApplicationPayloadEnvelopeCodec.Encode(
            "create",
            "application/x-zlink-test",
            [1, 2, 3, 4]
        );

        Assert.True(ZLinkApplicationPayloadEnvelopeCodec.TryDecode(encoded, out var decoded));
        Assert.Equal("create", decoded.PacketName);
        Assert.Equal("application/x-zlink-test", decoded.ContentType);
        Assert.Equal([1, 2, 3, 4], decoded.Payload.ToArray());
    }

    [Fact]
    public void FrameworkMultipartGoldenFixtureMatchesTheManagedCodec()
    {
        var fixturePath = Common.FrameworkTestEnvironment.GetWirePath(
            "golden/framework-multipart-v1.json"
        );
        using var document = JsonDocument.Parse(File.ReadAllText(fixturePath));

        var valid = document.RootElement.GetProperty("valid")[0];
        var encoded = Convert.FromHexString(valid.GetProperty("encodedHex").GetString()!);
        Assert.True(TryDecodeFixture(encoded, out var parts));
        try
        {
            var expected = valid
                .GetProperty("partsHex")
                .EnumerateArray()
                .Select(static item => Convert.FromHexString(item.GetString()!))
                .ToArray();
            Assert.Equal(expected.Length, parts.Length);
            for (var index = 0; index < parts.Length; index++)
                Assert.Equal(expected[index], parts[index].AsReadOnlyMemory().ToArray());
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }

        foreach (var invalid in document.RootElement.GetProperty("invalid").EnumerateArray())
        {
            var bytes = Convert.FromHexString(invalid.GetProperty("encodedHex").GetString()!);
            Assert.False(
                TryDecodeFixture(bytes, out var rejected),
                invalid.GetProperty("name").GetString()
            );
            ZLinkMessageParts.DisposeAll(rejected);
        }

        static bool TryDecodeFixture(byte[] frame, out Message[] parts)
        {
            parts = [];
            return ZLinkApplicationPayloadEnvelopeCodec.TryDecode(frame, out var envelope)
                && ZLinkServiceWireCodec.IsFrameworkMultipartDescriptor(
                    new() { PacketName = envelope.PacketName, ContentType = envelope.ContentType }
                )
                && ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipart(
                    envelope.Payload.Span,
                    out parts
                );
        }
    }

    [Fact]
    public void InstanceSpotColdActivationWirePreservesDescriptorPlacementAndDeadline()
    {
        var operation = new InstanceSpotActivationOperation(
            new InstanceSpotActivationTarget(
                "target-mesh",
                RoutingId.From("target-node"),
                17,
                "instance-spot",
                "Sample.InstanceSpot",
                "descriptor-23"
            ),
            RoutingId.From("source-node"),
            29,
            "source-spot",
            new MeshOperationId(31, 37),
            IsRequest: true,
            ReplyRouteId: 41,
            DeadlineUnixMs: 4_102_444_800_000
        );

        var encoded = ZLinkServiceWireCodec.EncodeInstanceSpotActivation(
            operation,
            ZLinkMeshMetadataCodec.CreateWireMetadata(
                new ZLinkMessageMetadata(new Dictionary<string, string> { ["key"] = "value" })
            ),
            payloadBytes: 8
        );

        Assert.True(
            ZLinkServiceWireCodec.TryDecodeServiceRecord(
                encoded,
                out var wire,
                out var error,
                payloadBytes: 8
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, error);
        Assert.NotNull(wire.InstanceSpot.Metadata);
        Assert.True(
            ZLinkServiceWireCodec.TryProjectInstanceSpotActivation(
                wire.InstanceSpot,
                out var decoded
            )
        );
        Assert.Equal(operation, decoded);

        var invalidRoute = Pb.ServiceRecord.Parser.ParseFrom(encoded);
        var metadata = Assert.Single(invalidRoute.InstanceSpot.Metadata.Items);
        Assert.Equal("key", metadata.Key);
        Assert.Equal("value", metadata.Value);
        invalidRoute.InstanceSpot.Route = new Pb.InstanceRouteV1();
        var invalidRouteKind = invalidRoute.ToByteArray();
        Assert.False(
            ZLinkServiceWireCodec.TryDecodeServiceRecord(
                invalidRouteKind,
                out _,
                out var routeKindError,
                payloadBytes: 8
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.InvalidField, routeKindError);

        Assert.False(
            ZLinkServiceWireCodec.TryDecodeServiceRecord(
                [.. encoded, 0],
                out _,
                out var trailingError,
                payloadBytes: 8
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.TruncatedField, trailingError);
    }

    [Fact]
    public void UserSpotOperationWireRoundTripsExactReservationCloseAndReplyTails()
    {
        var sourceRid = RoutingId.From("create-source");
        var targetRid = RoutingId.From("create-target");
        const string spotId = "created-spot";
        var create = new UserSpotCreateOperation(
            37,
            new MeshOperationId(41, 43),
            sourceRid,
            47,
            spotId,
            "Sample.UserSpot",
            4_102_444_800_000,
            targetRid,
            29,
            ZLinkEnvelopeCodec.DefaultContentType,
            ReadOnlyMemory<byte>.Empty
        );

        var encodedCreate = ZLinkServiceWireCodec.EncodeUserSpotCreate(create);
        Assert.True(
            ServiceWireIngressTestDecoders.TryDecodeUserSpotOperation(
                encodedCreate,
                out var decodedCreate,
                out var createError
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, createError);
        Assert.Equal(WireCommand.UserSpotCreate, decodedCreate.Command);
        Assert.Equal(
            create with
            {
                Payload = default,
            },
            decodedCreate.Create with
            {
                Payload = default,
            }
        );

        var close = new UserSpotCloseOperation(
            53,
            new MeshOperationId(59, 61),
            sourceRid,
            47,
            new UserSpotCloseFence(spotId, 19, targetRid, 29, 23, "store-18"),
            4_102_444_800_000
        );
        var encodedClose = ZLinkServiceWireCodec.EncodeUserSpotClose(close);
        Assert.True(
            ServiceWireIngressTestDecoders.TryDecodeUserSpotOperation(
                encodedClose,
                out var decodedClose,
                out var closeError
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, closeError);
        Assert.Equal(WireCommand.UserSpotClose, decodedClose.Command);
        Assert.Equal(close, decodedClose.Close);

        var createReply = ZLinkServiceWireCodec.EncodeUserSpotCreateReply(
            37,
            RequestResult.Ok,
            Pb.FrameworkErrorCode.Unspecified,
            new UserSpotCreateCompletion(UserSpotCreateResult.Created, spotId, 19)
        );
        using var createReplyFrame = ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, createReply);
        Assert.True(
            ZLinkServiceWireCodec.TryDecodeCreationReply(
                [createReplyFrame],
                MeshOperationKind.UserSpotCreate,
                "mesh",
                targetRid,
                out var decodedCreateReply,
                out var createCompletion,
                out var createTailError
            )
        );
        Assert.Equal(37UL, decodedCreateReply.Correlation);
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, createTailError);
        Assert.Equal(
            new UserSpotCreateCompletion(UserSpotCreateResult.Created, spotId, 19),
            createCompletion
        );

        var closeReply = ZLinkServiceWireCodec.EncodeUserSpotCloseReply(
            53,
            RequestResult.Ok,
            Pb.FrameworkErrorCode.Unspecified,
            new UserSpotCloseCompletion(true)
        );
        using var closeReplyFrame = ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, closeReply);
        Assert.True(
            ZLinkServiceWireCodec.TryDecodeCreationReply(
                [closeReplyFrame],
                MeshOperationKind.UserSpotClose,
                "mesh",
                targetRid,
                out var decodedCloseReply,
                out var closeCompletion,
                out var closeTailError
            )
        );
        Assert.Equal(53UL, decodedCloseReply.Correlation);
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, closeTailError);
        Assert.Equal(new UserSpotCloseCompletion(true), closeCompletion);

        Assert.False(
            ServiceWireIngressTestDecoders.TryDecodeUserSpotOperation(
                [.. encodedCreate, 0],
                out _,
                out var trailingError
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.TruncatedField, trailingError);
        Assert.False(
            ServiceWireIngressTestDecoders.TryDecodeUserSpotOperation(
                encodedClose.AsSpan(0, encodedClose.Length - 1),
                out _,
                out var truncatedError
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.TruncatedField, truncatedError);
    }

    [Fact]
    public void StatefulWireRoundTripsExactSpotAndActorFences()
    {
        var nodeRid = RoutingId.From("wire-node");
        const string spotId = "wire-spot";
        const string sourceSpotId = "wire-source";
        var spot = ZLinkServiceWireCodec.EncodeSpotRecord(
            true,
            9,
            new(7, 8),
            sourceSpotId,
            spotId,
            10,
            nodeRid,
            11,
            12,
            13,
            2,
            2
        );
        Assert.True(
            ZLinkServiceWireCodec.TryDecodeServiceRecord(
                spot,
                out var spotWire,
                out var spotError,
                2
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, spotError);
        var spotRecord = ZLinkServiceWireCodec.ProjectStateful(spotWire, "play");
        Assert.Equal(9UL, spotRecord.Correlation);
        Assert.Equal(new MeshOperationId(7, 8), spotRecord.OperationId);
        Assert.Equal(sourceSpotId, spotRecord.SourceSpotId);
        Assert.Equal(spotId, spotRecord.TargetSpotId);
        Assert.Equal(10UL, spotRecord.TargetSpotGeneration);
        Assert.Equal(13UL, spotRecord.OwnerLeaseGeneration);
        Assert.Equal<byte>(2, spotRecord.MessageFollowHopCount);
        Assert.Throws<ArgumentException>(() =>
            ZLinkServiceWireCodec.EncodeSpotRecord(
                true,
                0,
                new(7, 8),
                sourceSpotId,
                spotId,
                10,
                nodeRid,
                11,
                12,
                13,
                0,
                2
            )
        );

        var actor = new ActorRef("wire-actor", 13, "play", nodeRid);
        var actorBytes = ZLinkServiceWireCodec.EncodeActorRecord(
            false,
            0,
            new(17, 18),
            actor,
            14,
            15,
            16,
            2
        );
        Assert.True(
            ZLinkServiceWireCodec.TryDecodeServiceRecord(
                actorBytes,
                out var actorWire,
                out var actorError,
                2
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, actorError);
        var actorRecord = ZLinkServiceWireCodec.ProjectStateful(actorWire, "play");
        Assert.Equal(actor, actorRecord.TargetActor);
        Assert.Equal(new MeshOperationId(17, 18), actorRecord.OperationId);
        Assert.Equal(14UL, actorRecord.TargetNodeGeneration);
        Assert.Equal(15UL, actorRecord.AuthorityOwnerGeneration);
        Assert.Equal(16UL, actorRecord.OwnerLeaseGeneration);

        var forwarded = actorWire.Clone();
        forwarded.ActorSend.MessageFollowHopCount = 3;
        forwarded.ActorSend.SourceActor = new() { ActorId = "source-actor", Generation = 23 };
        var forwardedHead = ZLinkServiceWireCodec.EncodeApplicationRecord(forwarded, 2);
        Assert.True(
            ZLinkServiceWireCodec.TryDecodeServiceRecord(
                forwardedHead,
                out var forwardedWire,
                out _,
                2
            )
        );
        var forwardedRecord = ZLinkServiceWireCodec.ProjectStateful(forwardedWire, "play");
        Assert.Equal<byte>(3, forwardedRecord.MessageFollowHopCount);
        Assert.Equal(("source-actor", 23UL), forwardedRecord.SourceActor);
        Assert.Equal(actorRecord.OperationId, forwardedRecord.OperationId);

        var invalidTarget = actorWire.Clone();
        invalidTarget.ActorSend.TargetActor.TargetNodeRid = ByteString.Empty;
        Assert.Throws<ArgumentException>(() =>
            ZLinkServiceWireCodec.EncodeApplicationRecord(invalidTarget, 2)
        );

        actorWire.ActorSend.TargetActor.ExpectedOwnerLeaseGeneration = 0;
        Assert.False(
            ZLinkServiceWireCodec.TryDecodeServiceRecord(
                actorWire.ToByteArray(),
                out _,
                out var zeroLeaseError,
                2
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.InvalidField, zeroLeaseError);
    }

    [Fact]
    public async Task ActorPayloadUsesActorMailboxAndLifecycleUsesSpotMailbox()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = NewNode(context, "stateful-node");
        var actor = node.CreateActor("player-1");

        using var payload = Message.From(new byte[] { 1 });
        Assert.Equal(SubmitResult.Ok, node.SendToActor(actor, [payload]));

        using var ready = new MeshReadyBatch();
        node.DrainReady(MeshReadyDomains.All, ready, RecvFlags.DontWait);
        Assert.Equal(2, ready.Count);
        Assert.Contains(
            Enumerable.Range(0, ready.Count),
            index =>
                ready[index].OwnerKind == MeshOwnerKind.Actor
                && ready[index].Domain == MeshReadyDomains.Application
        );
        Assert.Contains(
            Enumerable.Range(0, ready.Count),
            index =>
                ready[index].OwnerKind == MeshOwnerKind.Spot
                && ready[index].Domain == MeshReadyDomains.Application
        );

        var actorIndex = Enumerable
            .Range(0, ready.Count)
            .Single(index => ready[index].OwnerKind == MeshOwnerKind.Actor);
        using var actorClaim = ready.TakeClaim(actorIndex);
        using var received = new MeshReceiveBatch();
        Assert.True(actorClaim.Receive(received, RecvFlags.DontWait));
        Assert.Equal(MeshRecordKind.ActorSend, received[0].Kind);
        Assert.Equal(actor, ready[actorIndex].Actor);
        Assert.NotEqual(default, received[0].OperationId);
        Assert.Equal(node.Status().LifecycleGeneration, received[0].TargetNodeGeneration);
        Assert.True(
            node.TryGetActorAuthority(
                actor,
                out var authorityOwnerGeneration,
                out var ownerLeaseGeneration
            )
        );
        Assert.Equal(authorityOwnerGeneration, received[0].AuthorityOwnerGeneration);
        Assert.Equal(ownerLeaseGeneration, received[0].OwnerLeaseGeneration);
        Assert.Equal(1UL, ownerLeaseGeneration);
    }

    [Fact]
    public async Task LocalActorDirectSendRetainsPayloadUntilMailboxRelease()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = NewNode(context, "local-direct-actor-node");
        var actor = node.CreateActor("local-direct-actor");
        DrainAndDispose(node);

        var payload = Message.Allocate(LocalActorPayloadSize);
        using var witness = payload.Copy();
        try
        {
            var send = node.SendToActorDirectAsync(
                actor,
                [payload],
                SendFlags.None,
                CancellationToken.None
            );
            Assert.True(send.IsCompletedSuccessfully);
            await send;
            Assert.Equal(3, witness.RefCount);
        }
        finally
        {
            payload.Dispose();
        }
        Assert.Equal(2, witness.RefCount);

        using (var ready = new MeshReadyBatch())
        {
            node.DrainReady(MeshReadyDomains.Application, ready, RecvFlags.DontWait);
            Assert.Equal(1, ready.Count);
            Assert.Equal(actor, ready[0].Actor);
            using var claim = ready.TakeClaim(0);
            using var received = new MeshReceiveBatch();
            Assert.True(claim.Receive(received, RecvFlags.DontWait));
            Assert.Equal(MeshRecordKind.ActorSend, received[0].Kind);
            Assert.Equal(2, witness.RefCount);
        }
        Assert.Equal(1, witness.RefCount);
        DrainAndDispose(node);
        Assert.Equal(1, witness.RefCount);
    }

    [Fact]
    public async Task OwnedLocalActorDirectSendTransfersTheOriginalPayload()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = NewNode(context, "owned-local-actor-node");
        var actor = node.CreateActor("owned-local-actor");
        DrainAndDispose(node);
        var payload = Message.Allocate(LocalActorPayloadSize);
        using var witness = payload.Copy();
        await node.SendToActorDirectAsync(
            actor,
            [payload],
            SendFlags.None,
            CancellationToken.None,
            ownsParts: true
        );
        Assert.Equal(2, witness.RefCount);
        using (var ready = new MeshReadyBatch())
        {
            node.DrainReady(MeshReadyDomains.Application, ready, RecvFlags.DontWait);
            using var claim = ready.TakeClaim(0);
            using var received = new MeshReceiveBatch();
            Assert.True(claim.Receive(received, RecvFlags.DontWait));
            var transferred = received.TakeMessage(0);
            Assert.Same(payload, Assert.Single(transferred));
            received.Reset();
            Assert.Equal(2, witness.RefCount);
            foreach (var part in transferred)
                part.Dispose();
        }
        Assert.Equal(1, witness.RefCount);
        DrainAndDispose(node);
        Assert.Equal(1, witness.RefCount);
    }

    [Fact]
    public async Task OwnedLocalActorDirectSendRejectionReleasesTheOriginalPayload()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = NewNode(context, "owned-rejected-actor-node");
        var actor = new ActorRef("missing-actor", 1, "play", node.RoutingId);
        var payload = Message.Allocate(LocalActorPayloadSize);
        using var witness = payload.Copy();
        await Assert.ThrowsAsync<ZlinkSubmitException>(async () =>
            await node.SendToActorDirectAsync(
                actor,
                [payload],
                SendFlags.None,
                CancellationToken.None,
                ownsParts: true
            )
        );
        Assert.Equal(1, witness.RefCount);
    }

    [Fact]
    public async Task OwnedLocalActorDirectSendAfterShutdownReleasesTheOriginalPayload()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        using var jobs = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 1, 1, 1),
            jobMemoryLimitBytes: ApplicationJobQueueTestAccess.MemoryFor(1)
        );
        await using var node = new ZLinkManagedMeshNode(
            context,
            "owned-closed-actor",
            applicationJobQueue: jobs
        );
        node.SetRoutingId(RoutingId.From("owned-closed-actor-node"));
        node.Start();
        var actor = node.CreateActor("owned-closed-actor");
        await node.DisposeAsync();
        var payload = Message.Allocate(LocalActorPayloadSize);
        using var witness = payload.Copy();
        await Assert.ThrowsAsync<ObjectDisposedException>(async () =>
            await node.SendToActorDirectAsync(
                actor,
                [payload],
                SendFlags.None,
                CancellationToken.None,
                ownsParts: true
            )
        );
        Assert.Equal(1, witness.RefCount);
    }

    [Fact]
    public async Task EntrySpot_RekeyKeepsActorOwnerAtTheLogicalEntrySpot()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = NewNode(context, "entry-rekey-node");
        var entrySpot = (ZLinkManagedSpot)node.EntrySpot();

        entrySpot.SetRoutingId(RoutingId.From("entry-rekey-logical-spot"));
        var actor = node.CreateActor("entry-rekey-actor");

        Assert.Same(entrySpot, node.EntrySpot());
        Assert.Equal("entry-rekey-logical-spot", entrySpot.SpotId);
        Assert.True(node.ActorLookup(actor.ActorId, out var location));
        Assert.Equal(entrySpot.SpotId, location.SpotId);
    }

    [Fact]
    public async Task RouteMesh_MailboxesRemainIndependentlyDispatchable()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = NewNode(context, "route-hwm-node");
        var firstActor = node.CreateActor("route-hwm-first");
        var secondActor = node.CreateActor("route-hwm-second");
        DrainAndDispose(node);

        using var firstPayload = Message.From(new byte[] { 1 });
        using var secondPayload = Message.From(new byte[] { 2 });
        Assert.Equal(SubmitResult.Ok, node.SendToActor(firstActor, [firstPayload]));
        Assert.Equal(SubmitResult.Ok, node.SendToActor(secondActor, [secondPayload]));

        using (var ready = new MeshReadyBatch())
        {
            node.DrainReady(MeshReadyDomains.Application, ready, RecvFlags.DontWait);
            Assert.Equal(2, ready.Count);
            var deliveredActors = new HashSet<ActorRef>();
            for (var index = 0; index < ready.Count; index++)
            {
                deliveredActors.Add(ready[index].Actor);
                using var claim = ready.TakeClaim(index);
                using var received = new MeshReceiveBatch();
                Assert.True(claim.Receive(received, RecvFlags.DontWait));
                Assert.Equal(MeshRecordKind.ActorSend, received[0].Kind);
            }
            Assert.Equal(
                [firstActor, secondActor],
                deliveredActors.OrderBy(static actor => actor.ActorId)
            );
        }
    }

    [Fact]
    public async Task RouteMesh_PumpDispatchesConsecutiveApplicationRecords()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = NewNode(context, "route-pump-hwm-node");
        var entrySpot = node.EntrySpot();
        var firstActor = node.CreateActor("route-pump-hwm-first");
        var secondActor = node.CreateActor("route-pump-hwm-second");
        DrainAndDispose(node);

        await using var pump = new ZLinkMeshDispatchPump(node, new ZLinkMeshCompletionTable());

        using var firstPayload = Message.From(new byte[] { 1 });
        using var secondPayload = Message.From(new byte[] { 2 });
        Assert.Equal(SubmitResult.Ok, node.SendToActor(firstActor, [firstPayload]));
        Assert.Equal(SubmitResult.Ok, node.SendToActor(secondActor, [secondPayload]));

        var dispatchCount = 0;
        var dispatched = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        pump.SetDispatchHandler(
            entrySpot.RoutingId.ToString(),
            info =>
            {
                if (
                    info.Event != ZLinkBackendSpotDispatchEvent.ActorReadable
                    || info.ActorParts is not { Count: > 0 } parts
                )
                    return (ValueTask.CompletedTask, null);

                try
                {
                    Interlocked.Increment(ref dispatchCount);
                }
                finally
                {
                    foreach (var part in parts)
                        part.Message.Dispose();
                    if (Volatile.Read(ref dispatchCount) == 2)
                        dispatched.TrySetResult(true);
                }
                return (ValueTask.CompletedTask, null);
            }
        );
        pump.EnsureStarted();

        await dispatched.Task.WaitAsync(TimeSpan.FromSeconds(3));
        Assert.Equal(2, dispatchCount);
    }

    [Fact]
    public async Task RouteMesh_PumpDrainsAllRecordsFromOneMailboxWithoutLoss()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = NewNode(context, "route-pump-same-mailbox-hwm-node");
        var entrySpot = node.EntrySpot();
        var actor = node.CreateActor("route-pump-same-mailbox-hwm-actor");
        DrainAndDispose(node);

        await using var pump = new ZLinkMeshDispatchPump(node, new ZLinkMeshCompletionTable());

        using var firstPayload = Message.From(new byte[] { 1 });
        using var secondPayload = Message.From(new byte[] { 2 });
        Assert.Equal(SubmitResult.Ok, node.SendToActor(actor, [firstPayload]));
        Assert.Equal(SubmitResult.Ok, node.SendToActor(actor, [secondPayload]));

        var receivedValues = new ConcurrentQueue<byte>();
        var dispatched = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        pump.SetDispatchHandler(
            entrySpot.RoutingId.ToString(),
            info =>
            {
                if (
                    info.Event != ZLinkBackendSpotDispatchEvent.ActorReadable
                    || info.ActorParts is not { Count: > 0 } parts
                )
                    return (ValueTask.CompletedTask, null);

                try
                {
                    receivedValues.Enqueue(parts[0].Message.AsReadOnlySpan()[0]);
                }
                finally
                {
                    foreach (var part in parts)
                        part.Message.Dispose();
                    if (receivedValues.Count == 2)
                        dispatched.TrySetResult(true);
                }
                return (ValueTask.CompletedTask, null);
            }
        );
        pump.EnsureStarted();

        await dispatched.Task.WaitAsync(TimeSpan.FromSeconds(3));
        Assert.Equal([1, 2], receivedValues.ToArray());
    }

    [Fact]
    public async Task LogicalMulticastSnapshotsMatchingSpotMailboxes()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = NewNode(context, "multicast-node");
        var publisher = node.CreateSpot();
        var first = node.CreateSpot();
        var second = node.CreateSpot();
        first.SetSubscription("events", "room.updated");
        second.SetSubscription("events", "room.updated");

        using var payload = Message.From(new byte[] { 2 });
        publisher.Publish("events", "room.updated", [payload]);

        using var ready = new MeshReadyBatch();
        node.DrainReady(MeshReadyDomains.Application, ready, RecvFlags.DontWait);
        Assert.Equal(2, ready.Count);
        foreach (var index in Enumerable.Range(0, ready.Count))
        {
            using var claim = ready.TakeClaim(index);
            using var received = new MeshReceiveBatch();
            Assert.True(claim.Receive(received, RecvFlags.DontWait));
            Assert.Equal(MeshRecordKind.SpotMulticast, received[0].Kind);
            Assert.Equal("events", received[0].ChannelName);
            Assert.Equal("room.updated", received[0].Topic);
        }
    }

    [Fact]
    public async Task LogicalMulticastSubmitsEachPositiveRemoteOnceRegardlessOfWeight()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = NewNode(context, "multicast-source");
        await using var light = NewNode(context, "multicast-light");
        await using var heavy = NewNode(context, "multicast-heavy");
        var suffix = Guid.NewGuid().ToString("N");
        var sourceEndpoint = $"inproc://multicast-source-{suffix}";
        var lightEndpoint = $"inproc://multicast-light-{suffix}";
        var heavyEndpoint = $"inproc://multicast-heavy-{suffix}";
        source.SetBind(sourceEndpoint);
        light.SetBind(lightEndpoint);
        heavy.SetBind(heavyEndpoint);
        source.AddChannel("events");
        light.AddChannel("events");
        heavy.AddChannel("events");
        light.SetChannelWeight("events", 1);
        heavy.SetChannelWeight("events", 10_000);
        source.ConnectPeer(lightEndpoint, light.RoutingId);
        source.ConnectPeer(heavyEndpoint, heavy.RoutingId);
        light.ConnectPeer(sourceEndpoint, source.RoutingId);
        heavy.ConnectPeer(sourceEndpoint, source.RoutingId);
        source.Start();
        light.Start();
        heavy.Start();
        await WaitUntilAsync(() =>
            source.Status().AdmittedPeerCount == 2
            && light.Status().AdmittedPeerCount == 1
            && heavy.Status().AdmittedPeerCount == 1
        );

        var publisher = source.CreateSpot();
        var lightSubscriber = light.CreateSpot();
        var heavySubscriber = heavy.CreateSpot();
        lightSubscriber.SetSubscription("events", "room.updated");
        heavySubscriber.SetSubscription("events", "room.updated");
        using var payload = Message.From(new byte[] { 2 });
        publisher.Publish("events", "room.updated", [payload]);

        await WaitUntilAsync(() =>
            light.Status().PendingApplicationMessages == 1
            && heavy.Status().PendingApplicationMessages == 1
        );
        Assert.Equal(MeshRecordKind.SpotMulticast, Assert.Single(DrainRecords(light)).Kind);
        Assert.Equal(MeshRecordKind.SpotMulticast, Assert.Single(DrainRecords(heavy)).Kind);
    }

    [Fact]
    public async Task JoinCommitsMembershipOnlyAfterAcceptedReply()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = NewNode(context, "join-node");
        var actor = node.CreateActor("player-2");
        DrainAndDispose(node);
        const string targetRid = "room-7";
        var target = node.GetOrCreateSpot(targetRid, out var created);
        Assert.True(created);

        var operation = node.JoinSpot(actor, node.RoutingId, targetRid, target.LifecycleGeneration);
        Assert.True(node.ActorLookup(actor.ActorId, out var before));
        Assert.NotEqual(targetRid, before.SpotId);

        using var ready = new MeshReadyBatch();
        node.DrainReady(MeshReadyDomains.All, ready, RecvFlags.DontWait);
        var joinIndex = Enumerable
            .Range(0, ready.Count)
            .Single(index => ready[index].SpotId == targetRid);
        using var claim = ready.TakeClaim(joinIndex);
        using var received = new MeshReceiveBatch();
        Assert.True(claim.Receive(received, RecvFlags.DontWait));
        Assert.Equal(MeshRecordKind.SpotControl, received[0].Kind);
        Assert.Equal(MeshOperationKind.ActorJoin, received[0].OperationKind);
        Assert.Equal(
            SubmitResult.Ok,
            received[0].ReplyJoin(ActorJoinResult.Accepted, Array.Empty<Message>())
        );

        Assert.True(node.ActorLookup(actor.ActorId, out var after));
        Assert.Equal(targetRid, after.SpotId);
        Assert.Equal(before.MembershipEpoch + 1, after.MembershipEpoch);

        var completions = DrainRecords(node);
        var completion = Assert.Single(
            completions.Where(record =>
                record.Kind == MeshRecordKind.Completion && record.OperationId == operation
            )
        );
        Assert.Equal((int)RequestResult.Ok, completion.TerminalResult);
        Assert.Equal(
            ActorJoinResult.Accepted,
            Assert.IsType<ActorJoinCompletion>(completion.JoinCompletion).JoinResult
        );
    }

    [Fact]
    public async Task ActorRequestHasOneTerminalWinnerAcrossDuplicateReplies()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = NewNode(context, "request-node");
        var actor = node.CreateActor("player-3");
        DrainAndDispose(node);

        using var request = Message.From(new byte[] { 3 });
        Assert.Equal(
            SubmitResult.Ok,
            node.RequestToActor(actor, [request], out var operation, TimeSpan.FromSeconds(1))
        );

        using var ready = new MeshReadyBatch();
        node.DrainReady(MeshReadyDomains.Application, ready, RecvFlags.DontWait);
        using var claim = ready.TakeClaim(0);
        using var received = new MeshReceiveBatch();
        Assert.True(claim.Receive(received, RecvFlags.DontWait));
        var inbound = received[0];
        Assert.Equal(operation.Low, inbound.ReplyRouteId);
        Parallel.For(
            0,
            32,
            _ => Assert.Equal(SubmitResult.Ok, inbound.Reply(Array.Empty<Message>()))
        );

        var completions = DrainRecords(node);
        Assert.Single(
            completions.Where(record =>
                record.Kind == MeshRecordKind.Completion && record.OperationId == operation
            )
        );
    }

    [Fact]
    public async Task RequestOperationsDoNotHaveACompletionCapacityLimit()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "mesh");
        node.SetRoutingId(RoutingId.From("capacity-node"));
        var actor = node.CreateActor("capacity-actor");
        DrainAndDispose(node);

        using var request = Message.From(new byte[] { 4 });
        Assert.Equal(
            SubmitResult.Ok,
            node.RequestToActor(actor, [request], out var first, TimeSpan.FromSeconds(30))
        );
        Assert.NotEqual(default, first);

        Assert.Equal(
            SubmitResult.Ok,
            node.RequestToActor(actor, [request], out var rejected, TimeSpan.FromSeconds(30))
        );
        Assert.NotEqual(default, rejected);
    }

    [Fact]
    public async Task RemoteActorRequestsDoNotHaveACompletionCapacityLimit()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var caller = new ZLinkManagedMeshNode(context, "mesh");
        caller.SetRoutingId(RoutingId.From("capacity-remote-caller"));
        await using var owner = NewNode(context, "capacity-remote-owner");
        owner.SetLocalOwnerLeaseGeneration(127);
        var suffix = Guid.NewGuid().ToString("N");
        var callerEndpoint = $"inproc://capacity-remote-caller-{suffix}";
        var ownerEndpoint = $"inproc://capacity-remote-owner-{suffix}";
        caller.SetBind(callerEndpoint);
        owner.SetBind(ownerEndpoint);
        caller.ConnectPeer(ownerEndpoint, owner.RoutingId);
        owner.ConnectPeer(callerEndpoint, caller.RoutingId);
        caller.Start();
        owner.Start();
        await WaitUntilAsync(() =>
            caller.Status().AdmittedPeerCount == 1 && owner.Status().AdmittedPeerCount == 1
        );

        var actor = owner.CreateActor("capacity-remote-actor");
        DrainAndDispose(owner);
        Assert.True(
            owner.TryGetActorAuthority(
                actor,
                out var authorityOwnerGeneration,
                out var ownerLeaseGeneration
            )
        );
        caller.ObserveActorAuthority(
            actor,
            owner.Status().LifecycleGeneration,
            authorityOwnerGeneration,
            ownerLeaseGeneration
        );

        using var request = Message.From(new byte[] { 131 });
        Assert.Equal(
            SubmitResult.Ok,
            caller.RequestToActor(actor, [request], out var admitted, TimeSpan.FromSeconds(30))
        );
        Assert.NotEqual(default, admitted);
        Assert.Equal(
            SubmitResult.Ok,
            caller.RequestToActor(actor, [request], out var second, TimeSpan.FromSeconds(30))
        );
        Assert.NotEqual(default, second);

        await WaitUntilAsync(() => owner.Status().PendingApplicationMessages == 2);
        // Both requests are admitted; neither was refused for want of a completion slot.
        // How many arrive per receive turn is not fixed, so drain until both are seen.
        var delivered = new List<MeshOperationId>();
        await WaitUntilAsync(() =>
        {
            using var ready = new MeshReadyBatch();
            owner.DrainReady(MeshReadyDomains.Application, ready, RecvFlags.DontWait);
            for (var index = 0; index < ready.Count; index++)
            {
                using var claim = ready.TakeClaim(index);
                using var received = new MeshReceiveBatch();
                if (!claim.Receive(received, RecvFlags.DontWait))
                    continue;
                for (var item = 0; item < received.Count; item++)
                    delivered.Add(received[item].OperationId);
            }
            return delivered.Count >= 2;
        });
        Assert.Contains(admitted, delivered);
        Assert.Contains(second, delivered);
    }

    [Fact]
    public async Task BilateralCallerFirstAdmissionCompletesImmediateActorRequestOnSurvivor()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var caller = NewNode(context, "bilateral-request-aa");
        await using var owner = NewNode(context, "bilateral-request-zz");
        owner.SetLocalOwnerLeaseGeneration(131);

        var actor = owner.CreateActor("bilateral-request-actor");
        DrainAndDispose(owner);
        Assert.True(
            owner.TryGetActorAuthority(
                actor,
                out var authorityOwnerGeneration,
                out var ownerLeaseGeneration
            )
        );
        caller.ObserveActorAuthority(
            actor,
            owner.Status().LifecycleGeneration,
            authorityOwnerGeneration,
            ownerLeaseGeneration
        );

        var suffix = Guid.NewGuid().ToString("N");
        var callerEndpoint = $"inproc://bilateral-request-aa-{suffix}";
        var ownerEndpoint = $"inproc://bilateral-request-zz-{suffix}";
        caller.SetBind(callerEndpoint);
        owner.SetBind(ownerEndpoint);
        caller.ConnectPeer(ownerEndpoint, owner.RoutingId);
        owner.ConnectPeer(callerEndpoint, caller.RoutingId);
        caller.Start();
        owner.Start();
        await WaitUntilAsync(() =>
            caller.Status().AdmittedPeerCount == 1 && owner.Status().AdmittedPeerCount == 1
        );

        using var request = Message.From(new byte[] { 137 });
        Assert.Equal(
            SubmitResult.Ok,
            caller.RequestToActor(actor, [request], out var operation, TimeSpan.FromSeconds(3))
        );

        await WaitUntilAsync(() => owner.Status().PendingApplicationMessages == 1);
        using (var ready = new MeshReadyBatch())
        {
            owner.DrainReady(MeshReadyDomains.Application, ready, RecvFlags.DontWait);
            Assert.Equal(1, ready.Count);
            using var claim = ready.TakeClaim(0);
            using var received = new MeshReceiveBatch();
            Assert.True(claim.Receive(received, RecvFlags.DontWait));
            Assert.Equal(1, received.Count);
            Assert.Equal(MeshRecordKind.ActorRequest, received[0].Kind);
            Assert.Equal(operation, received[0].OperationId);
            using var reply = Message.From(new byte[] { 139 });
            Assert.Equal(SubmitResult.Ok, received[0].Reply([reply]));
        }

        await WaitUntilAsync(() => caller.Status().PendingInfrastructureMessages > 0);
        var completion = Assert.Single(
            DrainRecords(caller)
                .Where(record =>
                    record.Kind == MeshRecordKind.Completion && record.OperationId == operation
                )
        );
        Assert.Equal((int)RequestResult.Ok, completion.TerminalResult);
        await Task.Delay(50);
        Assert.DoesNotContain(
            DrainRecords(caller),
            record => record.Kind == MeshRecordKind.Completion && record.OperationId == operation
        );
    }

    [Fact]
    public async Task ConnectPeerConvergesAdmittedInboundAndManualIntentAsDuplicate()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var lower = NewNode(context, "reuse-inbound-aa");
        await using var higher = NewNode(context, "reuse-inbound-zz");
        var suffix = Guid.NewGuid().ToString("N");
        var lowerEndpoint = $"inproc://reuse-inbound-aa-{suffix}";
        var higherEndpoint = $"inproc://reuse-inbound-zz-{suffix}";
        lower.SetBind(lowerEndpoint);
        higher.SetBind(higherEndpoint);
        higher.ConnectPeer(lowerEndpoint, lower.RoutingId);
        lower.Start();
        higher.Start();
        await WaitUntilAsync(() =>
            lower.Status().AdmittedPeerCount == 1 && higher.Status().AdmittedPeerCount == 1
        );

        var inbound = Assert.Single(lower.Peers());
        var manual = lower.ConnectPeer(higherEndpoint, higher.RoutingId);

        Assert.NotEqual(inbound.ConnectionIntentId, manual);
        MeshNodePeer[]? convergedPeers = null;
        MeshNodeStatus? convergedStatus = null;
        await WaitUntilAsync(() =>
        {
            var peers = lower.Peers();
            var status = lower.Status();
            if (
                peers.Length != 1
                || peers[0].ConnectionIntentId != manual
                || peers[0].State != MeshPeerState.Admitted
                || status.AdmittedPeerCount != 1
            )
                return false;
            convergedPeers = peers;
            convergedStatus = status;
            return true;
        });
        var convergedPeer = Assert.Single(convergedPeers!);
        Assert.Equal(manual, convergedPeer.ConnectionIntentId);
        Assert.Equal(MeshPeerState.Admitted, convergedPeer.State);
        Assert.Equal(1u, convergedStatus!.AdmittedPeerCount);
    }

    [Fact]
    public async Task RemoteActorStaleAuthorityReturnsOneTerminalForTheOriginalOperation()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var caller = NewNode(context, "stale-authority-caller");
        await using var owner = NewNode(context, "stale-authority-owner");
        owner.SetLocalOwnerLeaseGeneration(137);
        var suffix = Guid.NewGuid().ToString("N");
        var callerEndpoint = $"inproc://stale-authority-caller-{suffix}";
        var ownerEndpoint = $"inproc://stale-authority-owner-{suffix}";
        caller.SetBind(callerEndpoint);
        owner.SetBind(ownerEndpoint);
        caller.ConnectPeer(ownerEndpoint, owner.RoutingId);
        owner.ConnectPeer(callerEndpoint, caller.RoutingId);
        var requestSource = new ZLinkServiceWireCodec.RequestSourceFence(
            "stale-authority-caller-owner",
            1,
            caller.RoutingId,
            caller.Status().LifecycleGeneration
        );
        caller.SetLocalRequestSourceFence(requestSource);
        caller.Start();
        owner.Start();
        await WaitUntilAsync(() =>
            caller.Status().AdmittedPeerCount == 1 && owner.Status().AdmittedPeerCount == 1
        );

        var actor = owner.CreateActor("stale-authority-actor");
        DrainAndDispose(owner);
        Assert.True(
            owner.TryGetActorAuthority(
                actor,
                out var sourceAuthorityOwnerGeneration,
                out var sourceOwnerLeaseGeneration
            )
        );
        caller.ObserveActorAuthority(
            actor,
            owner.Status().LifecycleGeneration,
            sourceAuthorityOwnerGeneration,
            sourceOwnerLeaseGeneration
        );

        // The caller submits with the immutable source fence while the owner
        // has already advanced to the target authority.
        owner.SetActorAuthority(actor, checked(sourceAuthorityOwnerGeneration + 1));
        using var request = Message.From(new byte[] { 139 });
        Assert.Equal(
            SubmitResult.Ok,
            caller.RequestToActor(actor, [request], out var operation, TimeSpan.FromSeconds(3))
        );

        await WaitUntilAsync(() => caller.Status().PendingInfrastructureMessages > 0);
        var completion = Assert.Single(
            DrainRecords(caller)
                .Where(record =>
                    record.Kind == MeshRecordKind.Completion && record.OperationId == operation
                )
        );
        Assert.Equal((int)RequestResult.Conflict, completion.TerminalResult);
        Assert.Equal((int)Pb.FrameworkErrorCode.ActorLocationStale, completion.FailureErrno);
        Assert.Equal(0UL, owner.Status().PendingApplicationMessages);

        var lateRelay = new ZLinkServiceWireCodec.ReplyRelayRecord(
            operation,
            operation.Low,
            new ZLinkServiceWireCodec.RelocationWireId(149, 151),
            157,
            new ZLinkServiceWireCodec.RelocationCoordinatorFence(
                "stale-authority-target-owner",
                163,
                RoutingId.From("stale-authority-target"),
                167,
                "stale-authority-root"
            ),
            173,
            179,
            (uint)RequestResult.Ok,
            Pb.FrameworkErrorCode.Unspecified
        );
        var latePayload = new[] { Message.From(new byte[] { 181 }) };
        var duplicate = caller.TryCompleteRelocationReply(lateRelay, latePayload);
        Assert.Equal(ZLinkRelocationReplyCompletionState.AlreadyTerminal, duplicate.State);
        Assert.Equal(requestSource, duplicate.RequestSource);
        Assert.True(MessageTestAssertions.IsDisposed(latePayload[0]));
        await Task.Delay(50);
        Assert.DoesNotContain(
            DrainRecords(caller),
            record => record.Kind == MeshRecordKind.Completion && record.OperationId == operation
        );
    }

    [Fact]
    public async Task RemoteActorStaleAuthorityUsesTheActiveFollowerBeforeAStaleTerminal()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var caller = NewNode(context, "active-follower-caller");
        await using var owner = NewNode(context, "active-follower-owner");
        owner.SetLocalOwnerLeaseGeneration(191);
        var requestSource = new ZLinkServiceWireCodec.RequestSourceFence(
            "active-follower-caller-owner",
            181,
            caller.RoutingId,
            caller.Status().LifecycleGeneration
        );
        caller.SetLocalRequestSourceFence(requestSource);
        var ownerBackend = new ZLinkBackendSpotNodeWrapper(owner);
        ownerBackend.ObserveRequestSourceFence(requestSource);
        var follower = new CapturingBackendActorMessageFollowHandler(acceptsOwnership: true);
        ownerBackend.SetActorMessageFollowIngressHandler((_, parts) => follower.TryFollow(parts));
        var suffix = Guid.NewGuid().ToString("N");
        var callerEndpoint = $"inproc://active-follower-caller-{suffix}";
        var ownerEndpoint = $"inproc://active-follower-owner-{suffix}";
        caller.SetBind(callerEndpoint);
        owner.SetBind(ownerEndpoint);
        caller.ConnectPeer(ownerEndpoint, owner.RoutingId);
        owner.ConnectPeer(callerEndpoint, caller.RoutingId);
        caller.Start();
        owner.Start();
        await WaitUntilAsync(() =>
            caller.Status().AdmittedPeerCount == 1 && owner.Status().AdmittedPeerCount == 1
        );

        var actor = owner.CreateActor("active-follower-actor");
        DrainAndDispose(owner);
        Assert.True(
            owner.TryGetActorAuthority(
                actor,
                out var sourceAuthorityOwnerGeneration,
                out var sourceOwnerLeaseGeneration
            )
        );
        caller.ObserveActorAuthority(
            actor,
            owner.Status().LifecycleGeneration,
            sourceAuthorityOwnerGeneration,
            sourceOwnerLeaseGeneration
        );
        owner.SetActorAuthority(actor, checked(sourceAuthorityOwnerGeneration + 1));

        using var request = Message.From(new byte[] { 193 });
        Assert.Equal(
            SubmitResult.Ok,
            caller.RequestToActor(actor, [request], out var operation, TimeSpan.FromSeconds(3))
        );

        await WaitUntilAsync(() => caller.Status().PendingInfrastructureMessages > 0);
        var completion = Assert.Single(
            DrainRecords(caller)
                .Where(record =>
                    record.Kind == MeshRecordKind.Completion && record.OperationId == operation
                )
        );
        Assert.Equal((int)RequestResult.Ok, completion.TerminalResult);
        Assert.Equal(1, follower.Count);
        Assert.Equal(operation, follower.LastRoute.OperationId);
        Assert.Equal(operation.Low, follower.LastRoute.ReplyRequestId);
        Assert.Equal(sourceAuthorityOwnerGeneration, follower.LastRoute.AuthorityOwnerGeneration);
        Assert.Equal(sourceOwnerLeaseGeneration, follower.LastRoute.OwnerLeaseGeneration);
        Assert.Equal(owner.Status().LifecycleGeneration, follower.LastRoute.TargetNodeGeneration);
        Assert.Equal(operation, follower.LastRoute.OperationId);
        Assert.Equal(operation.Low, follower.LastRoute.ReplyRequestId);
        Assert.Equal(requestSource, follower.LastRequestSource);
        Assert.Empty(follower.LastApplicationMetadata);
        Assert.Equal([193], follower.LastPayload);
        // The reply reaches the caller before the handler's finally runs on the owner thread.
        await follower.HandlerCompleted.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(follower.DisposedByHandler);
        Assert.All(
            follower.LastMessages,
            message => Assert.True(MessageTestAssertions.IsDisposed(message))
        );
        Assert.Equal(0UL, owner.Status().PendingApplicationMessages);

        await Task.Delay(50);
        Assert.DoesNotContain(
            DrainRecords(caller),
            record => record.Kind == MeshRecordKind.Completion && record.OperationId == operation
        );
    }

    [Fact]
    public async Task RemoteActorStaleAuthorityDisposesRejectedFollowerPartsAndReturnsOneStaleTerminal()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var caller = NewNode(context, "rejected-follower-caller");
        await using var owner = NewNode(context, "rejected-follower-owner");
        owner.SetLocalOwnerLeaseGeneration(211);
        var requestSource = new ZLinkServiceWireCodec.RequestSourceFence(
            "rejected-follower-caller-owner",
            201,
            caller.RoutingId,
            caller.Status().LifecycleGeneration
        );
        caller.SetLocalRequestSourceFence(requestSource);
        var ownerBackend = new ZLinkBackendSpotNodeWrapper(owner);
        ownerBackend.ObserveRequestSourceFence(requestSource);
        var follower = new CapturingBackendActorMessageFollowHandler(acceptsOwnership: false);
        ownerBackend.SetActorMessageFollowIngressHandler((_, parts) => follower.TryFollow(parts));
        var suffix = Guid.NewGuid().ToString("N");
        var callerEndpoint = $"inproc://rejected-follower-caller-{suffix}";
        var ownerEndpoint = $"inproc://rejected-follower-owner-{suffix}";
        caller.SetBind(callerEndpoint);
        owner.SetBind(ownerEndpoint);
        caller.ConnectPeer(ownerEndpoint, owner.RoutingId);
        owner.ConnectPeer(callerEndpoint, caller.RoutingId);
        caller.Start();
        owner.Start();
        await WaitUntilAsync(() =>
            caller.Status().AdmittedPeerCount == 1 && owner.Status().AdmittedPeerCount == 1
        );

        var actor = owner.CreateActor("rejected-follower-actor");
        DrainAndDispose(owner);
        Assert.True(
            owner.TryGetActorAuthority(
                actor,
                out var sourceAuthorityOwnerGeneration,
                out var sourceOwnerLeaseGeneration
            )
        );
        caller.ObserveActorAuthority(
            actor,
            owner.Status().LifecycleGeneration,
            sourceAuthorityOwnerGeneration,
            sourceOwnerLeaseGeneration
        );
        owner.SetActorAuthority(actor, checked(sourceAuthorityOwnerGeneration + 1));

        using var request = Message.From(new byte[] { 213 });
        Assert.Equal(
            SubmitResult.Ok,
            caller.RequestToActor(actor, [request], out var operation, TimeSpan.FromSeconds(3))
        );

        await WaitUntilAsync(() => caller.Status().PendingInfrastructureMessages > 0);
        var completion = Assert.Single(
            DrainRecords(caller)
                .Where(record =>
                    record.Kind == MeshRecordKind.Completion && record.OperationId == operation
                )
        );
        Assert.Equal((int)RequestResult.Conflict, completion.TerminalResult);
        Assert.Equal((int)Pb.FrameworkErrorCode.ActorLocationStale, completion.FailureErrno);
        Assert.Equal(1, follower.Count);
        Assert.False(follower.DisposedByHandler);
        Assert.Equal(operation, follower.LastRoute.OperationId);
        Assert.Equal(operation.Low, follower.LastRoute.ReplyRequestId);
        Assert.Equal(requestSource, follower.LastRequestSource);
        Assert.Equal([213], follower.LastPayload);
        Assert.All(
            follower.LastMessages,
            message => Assert.True(MessageTestAssertions.IsDisposed(message))
        );

        await Task.Delay(50);
        Assert.DoesNotContain(
            DrainRecords(caller),
            record => record.Kind == MeshRecordKind.Completion && record.OperationId == operation
        );
    }

    [Fact]
    public async Task ActorMessageFollowIngressAdapterPreservesExactRouteMetadataAndOwnership()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = NewNode(context, "follow-adapter-node");
        var pump = new ZLinkMeshDispatchPump(node, new ZLinkMeshCompletionTable());
        var source = new ZLinkServiceWireCodec.RequestSourceFence(
            "follow-adapter-source-owner",
            223,
            RoutingId.From("follow-adapter-source"),
            227
        );
        pump.ObserveRequestSourceFence(source);
        var adapter = new ZLinkBackendSpotNodeWrapper.ActorMessageFollowIngressAdapter(pump);
        var follower = new CapturingBackendActorMessageFollowHandler(
            acceptsOwnership: true,
            reply: false
        );
        adapter.SetHandler((_, parts) => follower.TryFollow(parts));
        var operation = new MeshOperationId(229, 233);
        var actor = new ActorRef(
            "follow-adapter-actor",
            239,
            "mesh",
            RoutingId.From("follow-adapter-owner")
        );
        var metadata = new byte[] { 241, 251 };
        var messages = new[]
        {
            Message.From(new byte[] { 2, 3 }),
            Message.From(new byte[] { 5, 7 }),
        };

        Assert.True(
            adapter.TryFollow(
                new ActorMessageFollowIngress(
                    source.NodeRid,
                    source.NodeGeneration,
                    "source-spot",
                    actor,
                    operation,
                    ReplyRouteId: 257,
                    TargetNodeGeneration: 263,
                    AuthorityOwnerGeneration: 269,
                    OwnerLeaseGeneration: 271,
                    MessageFollowHopCount: 3,
                    DeadlineUnixMs: 277,
                    ApplicationMetadata: metadata,
                    Parts: messages,
                    Reply: static _ => SubmitResult.Ok
                )
            )
        );

        Assert.Equal(1, follower.Count);
        Assert.Equal(operation, follower.LastRoute.OperationId);
        Assert.Equal(257UL, follower.LastRoute.ReplyRequestId);
        Assert.Equal(263UL, follower.LastRoute.TargetNodeGeneration);
        Assert.Equal(269UL, follower.LastRoute.AuthorityOwnerGeneration);
        Assert.Equal(271UL, follower.LastRoute.OwnerLeaseGeneration);
        Assert.Equal((byte)3, follower.LastRoute.MessageFollowHopCount);
        Assert.Equal(277UL, follower.LastRoute.DeadlineUnixMs);
        Assert.Equal(source, follower.LastRequestSource);
        Assert.Equal(metadata, follower.LastApplicationMetadata);
        Assert.Equal([2, 3, 5, 7], follower.LastPayload);
        Assert.True(follower.DisposedByHandler);
        Assert.All(messages, message => Assert.True(MessageTestAssertions.IsDisposed(message)));

        var admissionCalls = 0;
        adapter.SetAdmission(_ =>
        {
            admissionCalls++;
            return false;
        });
        using var encodedPayload = Message.From(
            ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload(
                new ReadOnlyMemory<byte>[] { new byte[] { 11, 13, 17 } }
            )
        );
        Assert.True(
            ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipartView(
                encodedPayload,
                out var payloadView
            )
        );
        var rejected = new ActorMessageFollowIngress(
            source.NodeRid,
            source.NodeGeneration,
            "source-spot",
            actor,
            new MeshOperationId(281, 283),
            ReplyRouteId: 287,
            TargetNodeGeneration: 293,
            AuthorityOwnerGeneration: 307,
            OwnerLeaseGeneration: 311,
            MessageFollowHopCount: 1,
            DeadlineUnixMs: 313,
            ApplicationMetadata: ReadOnlyMemory<byte>.Empty,
            Parts: Array.Empty<Message>(),
            Reply: null
        )
        {
            PayloadView = payloadView,
        };

        Assert.False(adapter.TryFollow(rejected));
        Assert.Equal(1, admissionCalls);
        Assert.Equal(1, follower.Count);

        var ownershipAdapter = new ZLinkBackendSpotNodeWrapper.ActorMessageFollowIngressAdapter(
            pump
        );
        var ownershipFollower = new CapturingBackendActorMessageFollowHandler(
            acceptsOwnership: true,
            reply: false
        );
        ownershipAdapter.SetHandler((_, parts) => ownershipFollower.TryFollow(parts));
        ownershipAdapter.SetAdmission(_ => true);
        var admitted = rejected with { ApplicationMetadata = new byte[] { 19, 23, 29 } };
        Assert.True(ownershipAdapter.TryFollow(admitted));
        Assert.Equal([11, 13, 17], ownershipFollower.LastPayload);
        Assert.Equal([19, 23, 29], ownershipFollower.LastApplicationMetadata);
    }

    [Fact]
    public async Task RemoteActorMessageFollowSendOverlappingTargetPublicationFallsBackToCurrentRoute()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var caller = NewNode(context, "follow-send-fallback-caller");
        await using var owner = NewNode(context, "follow-send-fallback-owner");
        owner.SetLocalOwnerLeaseGeneration(223);
        var requestSource = new ZLinkServiceWireCodec.RequestSourceFence(
            "follow-send-fallback-caller-owner",
            211,
            caller.RoutingId,
            caller.Status().LifecycleGeneration
        );
        caller.SetLocalRequestSourceFence(requestSource);
        var ownerBackend = new ZLinkBackendSpotNodeWrapper(owner);
        ownerBackend.ObserveRequestSourceFence(requestSource);

        var suffix = Guid.NewGuid().ToString("N");
        var callerEndpoint = $"inproc://follow-send-fallback-caller-{suffix}";
        var ownerEndpoint = $"inproc://follow-send-fallback-owner-{suffix}";
        caller.SetBind(callerEndpoint);
        owner.SetBind(ownerEndpoint);
        caller.ConnectPeer(ownerEndpoint, owner.RoutingId);
        owner.ConnectPeer(callerEndpoint, caller.RoutingId);
        caller.Start();
        owner.Start();
        await WaitUntilAsync(() =>
            caller.Status().AdmittedPeerCount == 1 && owner.Status().AdmittedPeerCount == 1
        );

        var actor = owner.CreateActor("follow-send-fallback-actor");
        DrainAndDispose(owner);
        Assert.True(
            owner.TryGetActorAuthority(
                actor,
                out var sourceAuthorityOwnerGeneration,
                out var sourceOwnerLeaseGeneration
            )
        );
        var targetAuthorityOwnerGeneration = checked(sourceAuthorityOwnerGeneration + 1);
        var handlerInvoked = new TaskCompletionSource<(byte HopCount, bool HasEarlyAdmission)>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        ownerBackend.SetActorMessageFollowIngressHandler(
            (ingress, _) =>
            {
                // Simulate target authority publication and stage completion
                // finishing between the initial authority check and stage lookup.
                owner.SetActorAuthority(actor, targetAuthorityOwnerGeneration);
                handlerInvoked.TrySetResult(
                    (ingress.MessageFollowHopCount, ingress.EarlyAdmission is not null)
                );
                return false;
            }
        );

        using var payload = Message.From(new byte[] { 227, 229 });
        var parts = new[] { payload };
        var wire = ZLinkServiceWireCodec.CreateActorRecord(
            false,
            0,
            new MeshOperationId(233, 239),
            actor,
            owner.Status().LifecycleGeneration,
            targetAuthorityOwnerGeneration,
            sourceOwnerLeaseGeneration,
            ZLinkApplicationPayloadEnvelopeCodec.GetMultipartPayloadLength(parts),
            (byte)1
        );
        await caller.SubmitActorPacketAsync(
            owner.RoutingId,
            owner.Status().LifecycleGeneration,
            wire,
            parts,
            correlation: 0,
            TimeSpan.FromSeconds(3),
            complete: null,
            CancellationToken.None
        );

        var observed = await handlerInvoked.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal((byte)1, observed.HopCount);
        Assert.True(observed.HasEarlyAdmission);
        await WaitUntilAsync(
            () => owner.Status().PendingApplicationMessages > 0,
            TimeSpan.FromSeconds(3)
        );
        var delivered = Assert.Single(DrainActorSendRecords(owner));
        Assert.Equal(MeshRecordKind.ActorSend, delivered.Record.Kind);
        Assert.Equal((byte)1, delivered.Record.MessageFollowHopCount);
        Assert.Equal(targetAuthorityOwnerGeneration, delivered.Record.AuthorityOwnerGeneration);
        Assert.Equal([227, 229], delivered.Payload);
    }

    [Theory]
    [InlineData("source")]
    [InlineData("other")]
    [InlineData("restarted")]
    [InlineData("expired")]
    [InlineData("older")]
    [InlineData("other-move")]
    public async Task RemoteActorAcceptsOnlyThePreviousAuthorityOfItsRelocationSource(string sender)
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var caller = NewNode(context, "relocated-actor-source");
        const int capacity = 4;
        using var queue = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, capacity, 1, capacity),
            jobMemoryLimitBytes: 65536
        );
        await using var owner = new ZLinkManagedMeshNode(
            context,
            "mesh",
            applicationJobQueue: queue
        );
        owner.SetRoutingId(RoutingId.From("relocated-actor-target"));
        owner.SetLocalOwnerLeaseGeneration(241);
        var fence = new ZLinkServiceWireCodec.RequestSourceFence(
            "relocated-actor-source-owner",
            1,
            caller.RoutingId,
            caller.Status().LifecycleGeneration
        );
        caller.SetLocalRequestSourceFence(fence);
        var backend = new ZLinkBackendSpotNodeWrapper(owner);
        backend.ObserveRequestSourceFence(fence);
        var suffix = Guid.NewGuid().ToString("N");
        var callerEndpoint = $"inproc://relocated-actor-source-{suffix}";
        var ownerEndpoint = $"inproc://relocated-actor-target-{suffix}";
        caller.SetBind(callerEndpoint);
        owner.SetBind(ownerEndpoint);
        caller.ConnectPeer(ownerEndpoint, owner.RoutingId);
        owner.ConnectPeer(callerEndpoint, caller.RoutingId);
        caller.Start();
        owner.Start();
        await WaitUntilAsync(() =>
            caller.Status().AdmittedPeerCount == 1 && owner.Status().AdmittedPeerCount == 1
        );
        DrainAndDispose(caller);

        var actor = owner.CreateReservedActor("relocated-actor", 7, 31);
        // Actor creation posts its control record asynchronously on the application lane.
        await WaitUntilAsync(() => owner.Status().PendingApplicationMessages > 0);
        Assert.Contains(DrainRecords(owner), record => record.Kind == MeshRecordKind.SpotControl);
        Assert.Equal(0UL, owner.Status().PendingApplicationMessages);
        var generation = caller.Status().LifecycleGeneration;
        var origin = new ZLinkRelocationOrigin(
            sender == "other" ? RoutingId.From("other") : caller.RoutingId,
            sender == "restarted" ? generation ^ (1UL << 63) : generation,
            31,
            39,
            sender == "expired"
                ? TimeSpan.Zero
                : Stopwatch.GetElapsedTime(0) + TimeSpan.FromMinutes(1)
        );
        var observed = sender switch
        {
            "older" => origin.PreviousOwner - 1,
            "other-move" => origin.PreviousOwner - 4,
            _ => origin.PreviousOwner,
        };
        await SendAsync(new MeshOperationId(189, 191), 31, actor, 0);
        await WaitUntilAsync(() => owner.Status().PendingApplicationMessages > 0);
        Assert.Equal(191UL, Assert.Single(DrainRecords(owner)).OperationId.Low);
        var operation = caller.AllocateOperationId();
        var duplicateReply = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var markerReply = new TaskCompletionSource<byte[]?>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var bytes = checked((long)queue.JobMemoryLimitBytes);
        queue.AddReplyMemory(bytes);
        try
        {
            await SendAsync(operation, observed);
            // One socket waiter holds every following record until the next receive grant.
            await WaitUntilAsync(() => queue.GetStatus().CapacityWaiters > 0);
            caller.ObserveActorAuthority(actor, owner.Status().LifecycleGeneration, observed, 241);
            using var request = Message.From("request");
            Assert.Equal(
                SubmitResult.Ok,
                caller.RequestToActor(actor, [request], operation, TimeSpan.FromSeconds(5))
            );
            Assert.True(queue.GetStatus().CapacityWaiters > 0);
            Assert.True(queue.JobMemoryBytes >= queue.JobMemoryLimitBytes);
            Assert.Equal(0UL, owner.Status().PendingApplicationMessages);
            owner.SetActorAuthority(actor, origin.CommittedOwner, origin);
        }
        finally
        {
            queue.ReleaseReplyMemory(bytes);
        }
        if (sender != "source")
        {
            await WaitForConflictAsync();
            Assert.Equal(0UL, owner.Status().PendingApplicationMessages);
            return;
        }
        await WaitUntilAsync(() => owner.Status().PendingApplicationMessages >= 2);
        using var duplicate = Message.From("request");
        var wire = ZLinkServiceWireCodec.CreateActorRecord(
            true,
            operation.Low,
            operation,
            actor,
            owner.Status().LifecycleGeneration,
            origin.CommittedOwner,
            241,
            ZLinkApplicationPayloadEnvelopeCodec.GetMultipartPayloadLength([duplicate])
        );
        await caller.SubmitActorPacketAsync(
            owner.RoutingId,
            owner.Status().LifecycleGeneration,
            wire,
            [duplicate],
            operation.Low,
            TimeSpan.FromSeconds(5),
            (_, _) =>
            {
                duplicateReply.TrySetResult();
                return ValueTask.CompletedTask;
            },
            CancellationToken.None
        );
        var markerOperation = new MeshOperationId(189, 193);
        using var markerRequest = Message.From("marker-request");
        var markerWire = ZLinkServiceWireCodec.CreateActorRecord(
            true,
            markerOperation.Low,
            markerOperation,
            actor,
            owner.Status().LifecycleGeneration,
            origin.CommittedOwner,
            241,
            ZLinkApplicationPayloadEnvelopeCodec.GetMultipartPayloadLength([markerRequest])
        );
        await caller.SubmitActorPacketAsync(
            owner.RoutingId,
            owner.Status().LifecycleGeneration,
            markerWire,
            [markerRequest],
            markerOperation.Low,
            TimeSpan.FromSeconds(5),
            (result, _) =>
            {
                markerReply.TrySetResult(result);
                return ValueTask.CompletedTask;
            },
            CancellationToken.None
        );
        await SendAsync(operation, origin.CommittedOwner);
        await SendAsync(new MeshOperationId(189, 193), origin.CommittedOwner);
        await WaitUntilAsync(() => owner.Status().PendingApplicationMessages >= 4);
        Assert.False(duplicateReply.Task.IsCompleted);
        var kinds = new List<MeshRecordKind>();
        var targetReplyCount = 0;
        {
            using var ready = new MeshReadyBatch();
            owner.DrainReady(MeshReadyDomains.Application, ready, RecvFlags.DontWait);
            using var claim = ready.TakeClaim(0);
            using var received = new MeshReceiveBatch();
            while (claim.Receive(received, RecvFlags.DontWait))
            {
                for (var index = 0; index < received.Count; index++)
                {
                    var item = received[index];
                    kinds.Add(item.Kind);
                    if (item.Kind == MeshRecordKind.ActorRequest)
                    {
                        using var reply = Message.From("reply");
                        Assert.Equal(SubmitResult.Ok, item.Reply([reply]));
                        targetReplyCount++;
                        Assert.Contains(item.OperationId, new[] { operation, markerOperation });
                    }
                    else
                        Assert.Contains(
                            item.OperationId.Low,
                            new[] { operation.Low, markerOperation.Low }
                        );
                }
                received.Reset();
            }
            Assert.Equal(
                new[]
                {
                    MeshRecordKind.ActorSend,
                    MeshRecordKind.ActorRequest,
                    MeshRecordKind.ActorRequest,
                    MeshRecordKind.ActorSend,
                },
                kinds
            );
            Assert.Equal(2, targetReplyCount);
            Assert.Equal(0UL, owner.Status().PendingApplicationMessages);
        }
        Assert.Equal(
            "reply"u8.ToArray(),
            await markerReply.Task.WaitAsync(TimeSpan.FromSeconds(5))
        );
        var completions = new List<MeshReceiveRecord>();
        await WaitUntilAsync(() =>
        {
            completions.AddRange(
                DrainRecords(caller).Where(item => item.Kind == MeshRecordKind.Completion)
            );
            return completions.Any(item => item.OperationId == operation);
        });
        var requestCompletion = Assert.Single(
            completions.Where(item => item.OperationId == operation)
        );
        Assert.Equal(operation, requestCompletion.OperationId);
        Assert.Equal((int)RequestResult.Ok, requestCompletion.TerminalResult);
        Assert.False(duplicateReply.Task.IsCompleted);
        var earlier = new ActorRef(
            actor.ActorId,
            actor.ObjectGeneration - 1,
            actor.MeshName,
            actor.NodeRid
        );
        await SendAsync(new MeshOperationId(189, 195), origin.CommittedOwner, earlier);
        await SendAsync(new MeshOperationId(189, 194), origin.CommittedOwner, earlier, 0);
        await WaitUntilAsync(() => owner.Status().PendingApplicationMessages > 0);
        Assert.Equal(194UL, Assert.Single(DrainRecords(owner)).OperationId.Low);
        owner.SetActorAuthority(
            actor,
            origin.CommittedOwner,
            origin with
            {
                FollowUntil = Stopwatch.GetElapsedTime(0),
            }
        );
        await SendAsync(operation, origin.CommittedOwner);
        await SendAsync(new MeshOperationId(189, 196), origin.CommittedOwner);
        await WaitUntilAsync(() => owner.Status().PendingApplicationMessages > 0);
        Assert.Equal(196UL, Assert.Single(DrainRecords(owner)).OperationId.Low);

        async Task WaitForConflictAsync()
        {
            var completions = new List<MeshReceiveRecord>();
            await WaitUntilAsync(() =>
            {
                completions.AddRange(
                    DrainRecords(caller).Where(item => item.Kind == MeshRecordKind.Completion)
                );
                return completions.Any(item => item.OperationId == operation);
            });
            var failure = Assert.Single(completions.Where(item => item.OperationId == operation));
            Assert.Equal((int)RequestResult.Conflict, failure.TerminalResult);
            Assert.Equal((int)Pb.FrameworkErrorCode.ActorLocationStale, failure.FailureErrno);
        }

        async Task SendAsync(
            MeshOperationId operationId,
            ulong authority,
            ActorRef? address = null,
            byte hop = 1
        )
        {
            using var payload = Message.From("send");
            var parts = new[] { payload };
            var wire = ZLinkServiceWireCodec.CreateActorRecord(
                false,
                0,
                operationId,
                address ?? actor,
                owner.Status().LifecycleGeneration,
                authority,
                241,
                ZLinkApplicationPayloadEnvelopeCodec.GetMultipartPayloadLength(parts),
                hop
            );
            await caller.SubmitActorPacketAsync(
                owner.RoutingId,
                owner.Status().LifecycleGeneration,
                wire,
                parts,
                correlation: 0,
                TimeSpan.FromSeconds(3),
                complete: null,
                CancellationToken.None
            );
        }
    }

    [Fact]
    public async Task RemoteActorDirectSendAfterCommitUsesEarlyAdmissionAndCurrentRouteFallback()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var caller = NewNode(context, "direct-send-commit-caller");
        await using var owner = NewNode(context, "direct-send-commit-owner");
        owner.SetLocalOwnerLeaseGeneration(241);
        var requestSource = new ZLinkServiceWireCodec.RequestSourceFence(
            "direct-send-commit-caller-owner",
            233,
            caller.RoutingId,
            caller.Status().LifecycleGeneration
        );
        caller.SetLocalRequestSourceFence(requestSource);
        var ownerBackend = new ZLinkBackendSpotNodeWrapper(owner);
        ownerBackend.ObserveRequestSourceFence(requestSource);

        var suffix = Guid.NewGuid().ToString("N");
        var callerEndpoint = $"inproc://direct-send-commit-caller-{suffix}";
        var ownerEndpoint = $"inproc://direct-send-commit-owner-{suffix}";
        caller.SetBind(callerEndpoint);
        owner.SetBind(ownerEndpoint);
        caller.ConnectPeer(ownerEndpoint, owner.RoutingId);
        owner.ConnectPeer(callerEndpoint, caller.RoutingId);
        caller.Start();
        owner.Start();
        await WaitUntilAsync(() =>
            caller.Status().AdmittedPeerCount == 1 && owner.Status().AdmittedPeerCount == 1
        );

        var actor = owner.CreateActor("direct-send-commit-actor");
        DrainAndDispose(owner);
        Assert.True(
            owner.TryGetActorAuthority(
                actor,
                out var sourceAuthorityOwnerGeneration,
                out var sourceOwnerLeaseGeneration
            )
        );
        var targetAuthorityOwnerGeneration = checked(sourceAuthorityOwnerGeneration + 1);
        caller.ObserveActorAuthority(
            actor,
            owner.Status().LifecycleGeneration,
            targetAuthorityOwnerGeneration,
            sourceOwnerLeaseGeneration
        );

        var callCount = 0;
        var firstCaptured = new TaskCompletionSource<(byte HopCount, bool HasEarlyAdmission)>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var secondFallback = new TaskCompletionSource<(byte HopCount, bool HasEarlyAdmission)>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        ownerBackend.SetActorMessageFollowIngressHandler(
            (ingress, parts) =>
            {
                var call = Interlocked.Increment(ref callCount);
                if (call == 1)
                {
                    foreach (var part in parts)
                        part.Message.Dispose();
                    firstCaptured.TrySetResult(
                        (ingress.MessageFollowHopCount, ingress.EarlyAdmission is not null)
                    );
                    return true;
                }

                owner.SetActorAuthority(actor, targetAuthorityOwnerGeneration);
                secondFallback.TrySetResult(
                    (ingress.MessageFollowHopCount, ingress.EarlyAdmission is not null)
                );
                return false;
            }
        );

        using var firstPayload = Message.From(new byte[] { 251 });
        Assert.Equal(SubmitResult.Ok, caller.SendToActor(actor, [firstPayload]));
        var first = await firstCaptured.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal((byte)0, first.HopCount);
        Assert.True(first.HasEarlyAdmission);
        Assert.Equal(0UL, owner.Status().PendingApplicationMessages);

        using var secondPayload = Message.From(new byte[] { 252, 253 });
        Assert.Equal(SubmitResult.Ok, caller.SendToActor(actor, [secondPayload]));
        var second = await secondFallback.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal((byte)0, second.HopCount);
        Assert.True(second.HasEarlyAdmission);
        await WaitUntilAsync(
            () => owner.Status().PendingApplicationMessages > 0,
            TimeSpan.FromSeconds(3)
        );
        var delivered = Assert.Single(DrainActorSendRecords(owner));
        Assert.Equal(MeshRecordKind.ActorSend, delivered.Record.Kind);
        Assert.Equal((byte)0, delivered.Record.MessageFollowHopCount);
        Assert.Equal(targetAuthorityOwnerGeneration, delivered.Record.AuthorityOwnerGeneration);
        Assert.Equal([252, 253], delivered.Payload);
    }

    [Fact]
    public async Task LocalActorSendAfterCommitUsesEarlyAdmissionAndCurrentRouteFallback()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var owner = NewNode(context, "local-send-commit-owner");
        owner.SetLocalOwnerLeaseGeneration(257);
        var localSource = new ZLinkServiceWireCodec.RequestSourceFence(
            "local-send-commit-owner-id",
            257,
            owner.RoutingId,
            owner.Status().LifecycleGeneration
        );
        owner.SetLocalRequestSourceFence(localSource);
        var ownerBackend = new ZLinkBackendSpotNodeWrapper(owner);
        ownerBackend.ObserveRequestSourceFence(localSource);

        var actor = owner.CreateActor("local-send-commit-actor");
        DrainAndDispose(owner);
        Assert.True(
            owner.TryGetActorAuthority(
                actor,
                out var sourceAuthorityOwnerGeneration,
                out var sourceOwnerLeaseGeneration
            )
        );
        var targetAuthorityOwnerGeneration = checked(sourceAuthorityOwnerGeneration + 1);
        owner.ObserveActorAuthority(
            actor,
            owner.Status().LifecycleGeneration,
            targetAuthorityOwnerGeneration,
            sourceOwnerLeaseGeneration
        );

        var mode = 0;
        var capturedCalls = 0;
        var sawEarlyAdmission = false;
        ownerBackend.SetActorMessageFollowIngressHandler(
            (ingress, parts) =>
            {
                capturedCalls++;
                sawEarlyAdmission =
                    ingress.EarlyAdmission is not null
                    && ingress.Reply is null
                    && ingress.SourceNodeRid == owner.RoutingId;
                if (mode == 1)
                {
                    foreach (var part in parts)
                        part.Message.Dispose();
                    return true;
                }

                if (mode == 2)
                    owner.SetActorAuthority(actor, targetAuthorityOwnerGeneration);
                return false;
            }
        );

        mode = 1;
        using var stagedPayload = Message.From(new byte[] { 17, 19 });
        Assert.Equal(SubmitResult.Ok, owner.SendToActor(actor, [stagedPayload]));
        Assert.Equal(1, capturedCalls);
        Assert.True(sawEarlyAdmission);
        Assert.Equal(0UL, owner.Status().PendingApplicationMessages);

        mode = 2;
        using var fallbackPayload = Message.From(new byte[] { 23, 29 });
        Assert.Equal(SubmitResult.Ok, owner.SendToActor(actor, [fallbackPayload]));
        Assert.Equal(2, capturedCalls);
        Assert.True(sawEarlyAdmission);
        var delivered = Assert.Single(DrainActorSendRecords(owner));
        Assert.Equal(MeshRecordKind.ActorSend, delivered.Record.Kind);
        Assert.Equal(targetAuthorityOwnerGeneration, delivered.Record.AuthorityOwnerGeneration);
        Assert.Equal([23, 29], delivered.Payload);

        mode = 3;
        owner.ObserveActorAuthority(
            actor,
            owner.Status().LifecycleGeneration,
            checked(targetAuthorityOwnerGeneration + 1),
            sourceOwnerLeaseGeneration
        );
        using var stalePayload = Message.From(new byte[] { 31 });
        Assert.Equal(SubmitResult.NotFound, owner.SendToActor(actor, [stalePayload]));
        Assert.Equal(3, capturedCalls);
        Assert.Equal(0UL, owner.Status().PendingApplicationMessages);
    }

    [Fact]
    public void MailboxAccountingSeparatesPayloadHwmFromRetainedMailboxBytes()
    {
        var record = new MeshReceiveRecord(
            MeshRecordKind.ActorSend,
            MeshReadyDomains.Application,
            default,
            string.Empty,
            0,
            default,
            default,
            MeshOperationKind.NodeRequest,
            null,
            null,
            new Pb.MetadataFrame
            {
                Items =
                {
                    new Pb.MetadataEntry { Key = "k", Value = "v" },
                },
            },
            0,
            1,
            0,
            0,
            null
        );
        var queued = new ZLinkMeshQueuedRecord(
            record,
            new[] { Message.From(new byte[] { 31, 37 }) },
            applicationPayloadBytes: 2
        );

        try
        {
            Assert.Equal(2UL, queued.PayloadBytes);
            Assert.Equal(2UL + 8UL + ZLinkMeshQueuedRecord.FixedRecordBytes, queued.PendingBytes);
        }
        finally
        {
            queued.Dispose();
        }
    }

    [Fact]
    public void MailboxAccountingExcludesEnvelopeHeaderFromPayloadAccounting()
    {
        var record = new MeshReceiveRecord(
            MeshRecordKind.ChannelRequest,
            MeshReadyDomains.Application,
            default,
            string.Empty,
            0,
            default,
            default,
            MeshOperationKind.NodeRequest,
            "channel",
            null,
            null,
            0,
            2,
            0,
            0,
            null
        );
        var header = ZLinkEnvelopeCodec.EncodeHeader(
            new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Command,
                "channel",
                "message",
                ZLinkEnvelopeCodec.DefaultContentType,
                null,
                null,
                null,
                null,
                null,
                null
            )
        );
        var body = Message.From(new byte[] { 31, 37 });
        record.ApplicationPayloadBytes = (ulong)body.Size;
        var queued = new ZLinkMeshQueuedRecord(record, new[] { header, body });

        try
        {
            Assert.Equal(2UL, queued.PayloadBytes);
        }
        finally
        {
            queued.Dispose();
        }
    }

    [Fact]
    public async Task SessionBindingUsesExactActorGenerationAndRelaysToActorTurn()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = NewNode(context, "session-node");
        var actor = node.CreateActor("player-5");
        DrainAndDispose(node);
        await using var stream = context.CreateStreamSocket();
        await using var sessions = node.CreateStreamSessionService(stream);
        sessions.Start();
        var sessionRid = RoutingId.From("session-1");

        Assert.Equal(
            SubmitResult.Ok,
            sessions.BindActor(sessionRid, actor, out var bindOperation, TimeSpan.FromSeconds(1))
        );
        Assert.NotEqual(default, bindOperation);
        var binding = Assert.Single(sessions.Bindings(sessionRid));
        Assert.Equal(actor, binding.Actor);
        DrainAndDispose(node);

        using var payload = Message.From(new byte[] { 6 });
        Assert.Equal(SubmitResult.Ok, sessions.SendToActor(sessionRid, actor, [payload]));
        using var ready = new MeshReadyBatch();
        node.DrainReady(MeshReadyDomains.Application, ready, RecvFlags.DontWait);
        using var claim = ready.TakeClaim(0);
        using var received = new MeshReceiveBatch();
        Assert.True(claim.Receive(received, RecvFlags.DontWait));
        Assert.Equal(MeshRecordKind.ActorSend, received[0].Kind);

        var stale = new ActorRef(
            actor.ActorId,
            actor.ObjectGeneration + 1,
            actor.MeshName,
            actor.NodeRid
        );
        Assert.Equal(SubmitResult.NotFound, sessions.SendToActor(sessionRid, stale, [payload]));
    }

    [Fact]
    public async Task InstanceStyleSpotDirectMessageUsesCurrentGeneration()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = NewNode(context, "instance-node");
        const string spotId = "instance-cart-1";
        var first = node.GetOrCreateSpot(spotId, out var firstCreated);
        var second = node.GetOrCreateSpot(spotId, out var secondCreated);
        Assert.True(firstCreated);
        Assert.False(secondCreated);
        Assert.Equal(first.LifecycleGeneration, second.LifecycleGeneration);

        using var payload = Message.From(new byte[] { 7 });
        Assert.Equal(
            SubmitResult.Ok,
            first.SendToSpot(node.RoutingId, spotId, first.LifecycleGeneration + 1, [payload])
        );
        Assert.Equal(
            SubmitResult.Ok,
            first.SendToSpot(node.RoutingId, spotId, first.LifecycleGeneration, [payload])
        );
        DrainAndDispose(node);
        await first.DisposeAsync();
        var reactivated = node.GetOrCreateSpot(spotId, out var reactivatedCreated);
        Assert.True(reactivatedCreated);
        Assert.NotEqual(first.LifecycleGeneration, reactivated.LifecycleGeneration);
    }

    [Fact]
    public async Task DirectAsyncSpotSendToLocalOwnerUsesOwnedMailbox()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = NewNode(context, "local-direct-spot");
        var source = (ZLinkManagedSpot)node.GetOrCreateSpot("source", out _);
        var target = (ZLinkManagedSpot)node.GetOrCreateSpot("target", out _);

        using var payload = Message.From(new byte[] { 8 });
        await node.SendToSpotDirectAsync(
            source.SpotId,
            node.RoutingId,
            target.SpotId,
            target.LifecycleGeneration,
            [payload],
            SendFlags.None,
            default,
            CancellationToken.None
        );

        using var ready = new MeshReadyBatch();
        node.DrainReady(MeshReadyDomains.Application, ready, RecvFlags.DontWait);
        using var claim = ready.TakeClaim(0);
        using var received = new MeshReceiveBatch();
        Assert.True(claim.Receive(received, RecvFlags.DontWait));
        Assert.Equal(MeshRecordKind.SpotSend, received[0].Kind);
    }

    [Fact]
    public async Task DirectAsyncSpotRequestToLocalOwnerUsesOwnedMailboxReply()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = NewNode(context, "local-direct-spot-request");
        var source = (ZLinkManagedSpot)node.GetOrCreateSpot("source", out _);
        var target = (ZLinkManagedSpot)node.GetOrCreateSpot("target", out _);

        using var payload = Message.From(new byte[] { 9 });
        var request = node.RequestToSpotDirectAsync(
                source.SpotId,
                node.RoutingId,
                target.SpotId,
                target.LifecycleGeneration,
                [payload],
                SendFlags.None,
                default,
                TimeSpan.FromSeconds(1),
                CancellationToken.None
            )
            .AsTask();

        using var ready = new MeshReadyBatch();
        node.DrainReady(MeshReadyDomains.Application, ready, RecvFlags.DontWait);
        using var claim = ready.TakeClaim(0);
        using var received = new MeshReceiveBatch();
        Assert.True(claim.Receive(received, RecvFlags.DontWait));
        Assert.Equal(MeshRecordKind.SpotRequest, received[0].Kind);
        using var reply = Message.From(new byte[] { 10 });
        Assert.Equal(SubmitResult.Ok, received[0].Reply([reply]));

        using var replyParts = await request;
        Assert.Single(replyParts.Parts);
        Assert.Equal(new byte[] { 10 }, replyParts.Parts[0].AsReadOnlyMemory().ToArray());
    }

    [Fact]
    public async Task ObservedAuthorityToleratesFullWidthLegacyGeneration()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = NewNode(context, "full-width-entry-source");

        // Local generation issuance (see ZLinkManagedMeshNode.NewNonZeroToken
        // and ZLinkLocationAutoConnectHost.CreateLifecycleNonce) is now bounded
        // to [1, long.MaxValue] to satisfy the wire schema's nonzero-u64 range.
        // Acceptance of observed authority stays permissive across the full
        // ulong range so values recorded before this bound existed, or issued
        // by a peer that does not apply the same bound, still decode.
        source.ObserveSpotAuthority(
            RoutingId.From("full-width-entry-target"),
            "full-width-entry-target-spot",
            ulong.MaxValue,
            ulong.MaxValue,
            ulong.MaxValue,
            ulong.MaxValue
        );
    }

    [Fact]
    public async Task RemoteSpotAndActorDispatchPreserveExactOwnerMailbox()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        // Keep the request admission budget independent of scheduler time in this routing test.
        await using var source = NewNode(
            context,
            "stateful-source",
            deadlineTimeProvider: new ControllableTimeProvider()
        );
        await using var target = NewNode(context, "stateful-target");
        source.SetLocalOwnerLeaseGeneration(17);
        target.SetLocalOwnerLeaseGeneration(17);
        var suffix = Guid.NewGuid().ToString("N");
        var sourceEndpoint = $"inproc://stateful-source-{suffix}";
        var targetEndpoint = $"inproc://stateful-target-{suffix}";
        source.SetBind(sourceEndpoint);
        target.SetBind(targetEndpoint);
        source.ConnectPeer(targetEndpoint, target.RoutingId);
        source.Start();
        target.Start();
        await WaitUntilAsync(() =>
            source.Status().AdmittedPeerCount == 1 && target.Status().AdmittedPeerCount == 1
        );

        var actor = target.CreateActor("remote-player");
        const string spotId = "remote-room";
        var spot = (ZLinkManagedSpot)target.GetOrCreateSpot(spotId, out _);
        DrainAndDispose(target);

        using var payload = Message.From(new byte[] { 8 });
        Assert.True(
            target.TryGetActorAuthority(
                actor,
                out var actorAuthority,
                out var actorOwnerLeaseGeneration
            )
        );
        Assert.Equal(17UL, actorOwnerLeaseGeneration);
        source.ObserveActorAuthority(
            actor,
            checked(target.Status().LifecycleGeneration + 1),
            actorAuthority,
            17
        );
        source.ObserveSpotAuthority(
            target.RoutingId,
            spotId,
            spot.LifecycleGeneration,
            checked(target.Status().LifecycleGeneration + 1),
            spot.AuthorityOwnerGeneration,
            17
        );
        // Authority names node generation G+1 while only G is admitted: no route
        // to the authority's owner, so send is NotConnected (submit spec §5).
        Assert.Equal(SubmitResult.NotConnected, source.SendToActor(actor, [payload]));
        Assert.Equal(
            SubmitResult.NotConnected,
            source
                .EntrySpot()
                .SendToSpot(target.RoutingId, spotId, spot.LifecycleGeneration, [payload])
        );

        source.ObserveActorAuthority(
            actor,
            target.Status().LifecycleGeneration,
            actorAuthority,
            17
        );
        source.ObserveSpotAuthority(
            target.RoutingId,
            spotId,
            spot.LifecycleGeneration,
            target.Status().LifecycleGeneration,
            spot.AuthorityOwnerGeneration,
            17
        );
        Assert.Equal(SubmitResult.Ok, source.SendToActor(actor, [payload]));
        Assert.Equal(
            SubmitResult.Ok,
            source
                .EntrySpot()
                .SendToSpot(target.RoutingId, spotId, spot.LifecycleGeneration, [payload])
        );

        using var finalReady = new MeshReadyBatch();
        await WaitUntilAsync(() =>
        {
            target.DrainReady(MeshReadyDomains.Application, finalReady, RecvFlags.DontWait);
            return finalReady.Count == 2;
        });
        Assert.Contains(
            Enumerable.Range(0, finalReady.Count),
            index => finalReady[index].OwnerKind == MeshOwnerKind.Actor
        );
        Assert.Contains(
            Enumerable.Range(0, finalReady.Count),
            index => finalReady[index].SpotId == spotId
        );
        finalReady.Reset();
        DrainAndDispose(target);

        var mailboxReady = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        target.SetReadyHandler(domains =>
        {
            mailboxReady.TrySetResult();
            return domains;
        });
        Assert.Equal(
            SubmitResult.Ok,
            source.RequestToActor(actor, [payload], out var operation, TimeSpan.FromSeconds(1))
        );
        await mailboxReady.Task.WaitAsync(TestTimeouts.Hang);
        using (var requestReady = new MeshReadyBatch())
        {
            target.DrainReady(MeshReadyDomains.Application, requestReady, RecvFlags.DontWait);
            Assert.Equal(1, requestReady.Count);
            Assert.Equal(MeshOwnerKind.Actor, requestReady[0].OwnerKind);
            Assert.Equal(actor, requestReady[0].Actor);
            using var requestClaim = requestReady.TakeClaim(0);
            using var requestBatch = new MeshReceiveBatch();
            Assert.True(requestClaim.Receive(requestBatch, RecvFlags.DontWait));
            Assert.Equal(1, requestBatch.Count);
            Assert.Equal(MeshRecordKind.ActorRequest, requestBatch[0].Kind);
            Assert.Equal(operation, requestBatch[0].OperationId);
            Assert.Equal(SubmitResult.Ok, requestBatch[0].Reply(Array.Empty<Message>()));
        }
        await WaitUntilAsync(() => source.Status().PendingInfrastructureMessages > 0);
        var completions = DrainRecords(source);
        Assert.Single(
            completions.Where(record =>
                record.Kind == MeshRecordKind.Completion && record.OperationId == operation
            )
        );
    }

    [Fact]
    public async Task RemoteActorRequest_BackpressuredNativeReplyIsOneShot()
    {
        var replyAttempts = 0;
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = NewNode(context, "stateful-reply-source");
        await using var target = new ZLinkManagedMeshNode(
            context,
            "mesh",
            nativeTerminalReplySubmitOverride: reply =>
            {
                if (Interlocked.Increment(ref replyAttempts) == 1)
                    return SubmitResult.Backpressured;
                reply.Submit();
                return SubmitResult.Ok;
            }
        );
        target.SetRoutingId(RoutingId.From("stateful-reply-target"));
        source.SetLocalOwnerLeaseGeneration(17);
        target.SetLocalOwnerLeaseGeneration(17);
        var suffix = Guid.NewGuid().ToString("N");
        var sourceEndpoint = $"inproc://stateful-reply-source-{suffix}";
        var targetEndpoint = $"inproc://stateful-reply-target-{suffix}";
        source.SetBind(sourceEndpoint);
        target.SetBind(targetEndpoint);
        source.ConnectPeer(targetEndpoint, target.RoutingId);
        source.Start();
        target.Start();
        await WaitUntilAsync(() =>
            source.Status().AdmittedPeerCount == 1 && target.Status().AdmittedPeerCount == 1
        );

        var actor = target.CreateActor("stateful-reply-actor");
        DrainAndDispose(target);
        Assert.True(
            target.TryGetActorAuthority(
                actor,
                out var authorityOwnerGeneration,
                out var ownerLeaseGeneration
            )
        );
        source.ObserveActorAuthority(
            actor,
            target.Status().LifecycleGeneration,
            authorityOwnerGeneration,
            ownerLeaseGeneration
        );

        using var payload = Message.From(new byte[] { 19 });
        Assert.Equal(
            SubmitResult.Ok,
            source.RequestToActor(actor, [payload], out var operation, TimeSpan.FromSeconds(3))
        );
        using (var requestReady = new MeshReadyBatch())
        {
            await WaitUntilAsync(() =>
            {
                target.DrainReady(MeshReadyDomains.Application, requestReady, RecvFlags.DontWait);
                return requestReady.Count == 1;
            });
            using var requestClaim = requestReady.TakeClaim(0);
            using var requestBatch = new MeshReceiveBatch();
            Assert.True(requestClaim.Receive(requestBatch, RecvFlags.DontWait));
            Assert.Equal(MeshRecordKind.ActorRequest, requestBatch[0].Kind);
            Assert.Equal(SubmitResult.Backpressured, requestBatch[0].Reply(Array.Empty<Message>()));
            Assert.Equal(SubmitResult.InvalidState, requestBatch[0].Reply(Array.Empty<Message>()));
            Assert.Equal(1, Volatile.Read(ref replyAttempts));
        }

        await WaitUntilAsync(() => source.Status().PendingInfrastructureMessages > 0);
        var completions = DrainRecords(source);
        var terminal = Assert.Single(
            completions.Where(record =>
                record.Kind == MeshRecordKind.Completion && record.OperationId == operation
            )
        );
        Assert.Equal((int)RequestResult.TimedOut, terminal.TerminalResult);
        Assert.Equal(1, Volatile.Read(ref replyAttempts));
        await Task.Delay(100);
        Assert.DoesNotContain(
            DrainRecords(source),
            record => record.Kind == MeshRecordKind.Completion && record.OperationId == operation
        );
    }

    [Fact]
    public async Task RemoteActorRequest_BackpressuredReplyPreservesAdmissionAfterClockAdvance()
    {
        var replyAttempts = 0;
        var deadlineTime = new AdjustableTimeProvider(DateTimeOffset.UtcNow);
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = NewNode(context, "expired-reply-source");
        await using var target = new ZLinkManagedMeshNode(
            context,
            "mesh",
            deadlineTimeProvider: deadlineTime,
            nativeTerminalReplySubmitOverride: _ =>
            {
                Interlocked.Increment(ref replyAttempts);
                // A wall-clock change does not replace the binding admission result.
                deadlineTime.Advance(
                    wallClock: TimeSpan.FromSeconds(10),
                    monotonic: TimeSpan.FromSeconds(10)
                );
                return SubmitResult.Backpressured;
            }
        );
        target.SetRoutingId(RoutingId.From("expired-reply-target"));
        source.SetLocalOwnerLeaseGeneration(17);
        target.SetLocalOwnerLeaseGeneration(17);
        var suffix = Guid.NewGuid().ToString("N");
        var sourceEndpoint = $"inproc://expired-reply-source-{suffix}";
        var targetEndpoint = $"inproc://expired-reply-target-{suffix}";
        source.SetBind(sourceEndpoint);
        target.SetBind(targetEndpoint);
        source.ConnectPeer(targetEndpoint, target.RoutingId);
        source.Start();
        target.Start();
        await WaitUntilAsync(() =>
            source.Status().AdmittedPeerCount == 1 && target.Status().AdmittedPeerCount == 1
        );

        var actor = target.CreateActor("expired-reply-actor");
        DrainAndDispose(target);
        Assert.True(
            target.TryGetActorAuthority(
                actor,
                out var authorityOwnerGeneration,
                out var ownerLeaseGeneration
            )
        );
        source.ObserveActorAuthority(
            actor,
            target.Status().LifecycleGeneration,
            authorityOwnerGeneration,
            ownerLeaseGeneration
        );

        using var payload = Message.From(new byte[] { 19 });
        Assert.Equal(
            SubmitResult.Ok,
            source.RequestToActor(actor, [payload], out var operation, TimeSpan.FromSeconds(3))
        );
        using (var requestReady = new MeshReadyBatch())
        {
            await WaitUntilAsync(() =>
            {
                target.DrainReady(MeshReadyDomains.Application, requestReady, RecvFlags.DontWait);
                return requestReady.Count == 1;
            });
            using var requestClaim = requestReady.TakeClaim(0);
            using var requestBatch = new MeshReceiveBatch();
            Assert.True(requestClaim.Receive(requestBatch, RecvFlags.DontWait));
            Assert.Equal(MeshRecordKind.ActorRequest, requestBatch[0].Kind);
            using var reply = Message.From(new byte[] { 73 });
            Assert.Equal(SubmitResult.Backpressured, requestBatch[0].Reply([reply]));
            Assert.Equal(SubmitResult.InvalidState, requestBatch[0].Reply([reply]));
        }

        await Task.Delay(100);
        Assert.Equal(1, Volatile.Read(ref replyAttempts));
        Assert.DoesNotContain(
            DrainRecords(source),
            record => record.Kind == MeshRecordKind.Completion && record.OperationId == operation
        );
    }

    [Fact]
    public async Task RelocatedActorReplyCompletesTheOriginalRemoteCallerExactlyOnce()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var caller = new ZLinkManagedMeshNode(context, "mesh");
        caller.SetRoutingId(RoutingId.From("relocated-reply-caller"));
        await using var owner = NewNode(context, "relocated-reply-owner");
        caller.SetLocalOwnerLeaseGeneration(41);
        owner.SetLocalOwnerLeaseGeneration(43);
        var suffix = Guid.NewGuid().ToString("N");
        var callerEndpoint = $"inproc://relocated-reply-caller-{suffix}";
        var ownerEndpoint = $"inproc://relocated-reply-owner-{suffix}";
        caller.SetBind(callerEndpoint);
        owner.SetBind(ownerEndpoint);
        caller.ConnectPeer(ownerEndpoint, owner.RoutingId);
        owner.ConnectPeer(callerEndpoint, caller.RoutingId);
        var requestSource = new ZLinkServiceWireCodec.RequestSourceFence(
            "caller-owner",
            41,
            caller.RoutingId,
            caller.Status().LifecycleGeneration
        );
        caller.SetLocalRequestSourceFence(requestSource);
        var callerBackend = new ZLinkBackendSpotNodeWrapper(caller);
        caller.SetRelocationReplyRelayTarget(
            new ZLinkRelocationReplyTarget(callerBackend.TryCompleteRelocationReply)
        );
        caller.Start();
        owner.Start();
        await WaitUntilAsync(() =>
            caller.Status().AdmittedPeerCount == 1 && owner.Status().AdmittedPeerCount == 1
        );

        var actor = owner.CreateActor("relocated-reply-actor");
        DrainAndDispose(owner);
        Assert.True(
            owner.TryGetActorAuthority(
                actor,
                out var authorityOwnerGeneration,
                out var ownerLeaseGeneration
            )
        );
        caller.ObserveActorAuthority(
            actor,
            owner.Status().LifecycleGeneration,
            authorityOwnerGeneration,
            ownerLeaseGeneration
        );

        using var request = Message.From(new byte[] { 31 });
        Assert.Equal(
            SubmitResult.Ok,
            caller.RequestToActor(actor, [request], out var operation, TimeSpan.FromSeconds(3))
        );

        MeshReceiveRecord inbound = default;
        await WaitUntilAsync(() =>
        {
            using var ready = new MeshReadyBatch();
            owner.DrainReady(MeshReadyDomains.Application, ready, RecvFlags.DontWait);
            if (ready.Count == 0)
                return false;
            using var claim = ready.TakeClaim(0);
            using var received = new MeshReceiveBatch();
            if (!claim.Receive(received, RecvFlags.DontWait))
                return false;
            inbound = received[0];
            return true;
        });
        Assert.NotEqual(caller.RoutingId, owner.RoutingId);
        Assert.Equal(MeshRecordKind.ActorRequest, inbound.Kind);
        Assert.Equal(operation, inbound.OperationId);
        Assert.Equal(operation.Low, inbound.ReplyRouteId);

        var relay = new ZLinkServiceWireCodec.ReplyRelayRecord(
            operation,
            inbound.ReplyRouteId,
            new ZLinkServiceWireCodec.RelocationWireId(47, 53),
            71,
            new ZLinkServiceWireCodec.RelocationCoordinatorFence(
                "coordinator-owner",
                59,
                owner.RoutingId,
                owner.Status().LifecycleGeneration,
                "relocation-root"
            ),
            61,
            67,
            (uint)RequestResult.Ok,
            Pb.FrameworkErrorCode.Unspecified
        );
        Assert.NotEqual(relay.TargetAttemptGeneration, relay.Coordinator.NodeGeneration);
        var response = new[] { Message.From(new byte[] { 37 }) };
        try
        {
            var firstAck = await owner.RelayRelocationReplyAsync(
                caller.RoutingId,
                relay,
                requestSource,
                response,
                TimeSpan.FromSeconds(3),
                CancellationToken.None
            );
            Assert.Equal(
                (byte)ZLinkRelocationReplyCompletionState.TerminalReceived,
                firstAck.Status
            );
            Assert.Equal(requestSource, firstAck.RequestSource);

            await WaitUntilAsync(() => caller.Status().PendingInfrastructureMessages > 0);
            var completions = DrainRecords(caller);
            Assert.Single(
                completions.Where(record =>
                    record.Kind == MeshRecordKind.Completion && record.OperationId == operation
                )
            );

            // A lost ACK causes the coordinator to resend the same immutable
            // relay. The caller acknowledges its tombstone without publishing
            // a second completion.
            var duplicateAck = await owner.RelayRelocationReplyAsync(
                caller.RoutingId,
                relay,
                requestSource,
                response,
                TimeSpan.FromSeconds(3),
                CancellationToken.None
            );
            Assert.Equal(
                (byte)ZLinkRelocationReplyCompletionState.AlreadyTerminal,
                duplicateAck.Status
            );
            Assert.Equal(requestSource, duplicateAck.RequestSource);
            await Task.Delay(50);
            Assert.DoesNotContain(
                DrainRecords(caller),
                record =>
                    record.Kind == MeshRecordKind.Completion && record.OperationId == operation
            );
            Assert.Equal(
                SubmitResult.Ok,
                caller.RequestToActor(
                    actor,
                    [request],
                    out var nextOperation,
                    TimeSpan.FromSeconds(3)
                )
            );
            Assert.NotEqual(default, nextOperation);
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(response);
        }
    }

    [Fact]
    public async Task CallerTerminalPathsRetainTheExactRelocationReplyTombstone()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var caller = NewNode(context, "reply-terminal-caller");
        // Drive the receive management owner that processes operation deadlines.
        caller.Start();
        var requestSource = new ZLinkServiceWireCodec.RequestSourceFence(
            "reply-terminal-owner",
            1,
            caller.RoutingId,
            caller.Status().LifecycleGeneration
        );
        caller.SetLocalRequestSourceFence(requestSource);
        var actor = caller.CreateActor("reply-terminal-actor");
        DrainAndDispose(caller);
        using var request = Message.From(new byte[] { 101 });

        Assert.Equal(
            SubmitResult.Ok,
            caller.RequestToActor(
                actor,
                [request],
                out var completedOperation,
                TimeSpan.FromSeconds(1)
            )
        );
        using (var ready = new MeshReadyBatch())
        {
            caller.DrainReady(MeshReadyDomains.Application, ready, RecvFlags.DontWait);
            using var claim = ready.TakeClaim(0);
            using var received = new MeshReceiveBatch();
            Assert.True(claim.Receive(received, RecvFlags.DontWait));
            Assert.Equal(SubmitResult.Ok, received[0].Reply(Array.Empty<Message>()));
        }
        Assert.Contains(
            DrainRecords(caller),
            record =>
                record.Kind == MeshRecordKind.Completion && record.OperationId == completedOperation
        );

        var relay = new ZLinkServiceWireCodec.ReplyRelayRecord(
            completedOperation,
            completedOperation.Low,
            new ZLinkServiceWireCodec.RelocationWireId(103, 107),
            109,
            new ZLinkServiceWireCodec.RelocationCoordinatorFence(
                "reply-terminal-target",
                113,
                RoutingId.From("reply-terminal-target"),
                127,
                "reply-terminal-root"
            ),
            131,
            137,
            (uint)RequestResult.Ok,
            Pb.FrameworkErrorCode.Unspecified
        );
        var duplicatePayload = new[] { Message.From(new byte[] { 139 }) };
        var duplicate = caller.TryCompleteRelocationReply(relay, duplicatePayload);
        Assert.Equal(ZLinkRelocationReplyCompletionState.AlreadyTerminal, duplicate.State);
        Assert.Equal(requestSource, duplicate.RequestSource);
        Assert.True(MessageTestAssertions.IsDisposed(duplicatePayload[0]));

        Assert.Equal(
            SubmitResult.Ok,
            caller.RequestToActor(
                actor,
                [request],
                out var timedOutOperation,
                TimeSpan.FromMilliseconds(30)
            )
        );
        await WaitUntilAsync(() => caller.Status().PendingInfrastructureMessages > 0);
        Assert.Contains(
            DrainRecords(caller),
            record =>
                record.Kind == MeshRecordKind.Completion
                && record.OperationId == timedOutOperation
                && record.TerminalResult == (int)RequestResult.TimedOut
        );

        var timedOutPayload = new[] { Message.From(new byte[] { 149 }) };
        var timedOutDuplicate = caller.TryCompleteRelocationReply(
            relay with
            {
                OperationId = timedOutOperation,
                ReplyRouteId = timedOutOperation.Low,
                Sequence = 151,
            },
            timedOutPayload
        );
        Assert.Equal(ZLinkRelocationReplyCompletionState.AlreadyTerminal, timedOutDuplicate.State);
        Assert.Equal(requestSource, timedOutDuplicate.RequestSource);
        Assert.True(MessageTestAssertions.IsDisposed(timedOutPayload[0]));
    }

    [Fact]
    public async Task RelocatedUserSpotReplyCompletesTheOriginalRemoteCallerExactlyOnce()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var caller = new ZLinkManagedMeshNode(context, "mesh");
        caller.SetRoutingId(RoutingId.From("relocated-spot-caller"));
        await using var oldOwner = NewNode(context, "relocated-spot-old-owner");
        await using var target = NewNode(context, "relocated-spot-target");
        caller.SetLocalOwnerLeaseGeneration(131);
        oldOwner.SetLocalOwnerLeaseGeneration(137);
        var suffix = Guid.NewGuid().ToString("N");
        var callerEndpoint = $"inproc://relocated-spot-caller-{suffix}";
        var oldOwnerEndpoint = $"inproc://relocated-spot-old-owner-{suffix}";
        var targetEndpoint = $"inproc://relocated-spot-target-{suffix}";
        caller.SetBind(callerEndpoint);
        oldOwner.SetBind(oldOwnerEndpoint);
        target.SetBind(targetEndpoint);
        caller.ConnectPeer(oldOwnerEndpoint, oldOwner.RoutingId);
        oldOwner.ConnectPeer(callerEndpoint, caller.RoutingId);
        caller.ConnectPeer(targetEndpoint, target.RoutingId);
        target.ConnectPeer(callerEndpoint, caller.RoutingId);
        var requestSource = new ZLinkServiceWireCodec.RequestSourceFence(
            "relocated-spot-caller-owner",
            131,
            caller.RoutingId,
            caller.Status().LifecycleGeneration
        );
        caller.SetLocalRequestSourceFence(requestSource);
        var replyTarget = new ZLinkRelocationReplyTarget(
            new ZLinkBackendSpotNodeWrapper(caller).TryCompleteRelocationReply
        );
        caller.SetRelocationReplyRelayTarget(replyTarget);
        caller.Start();
        oldOwner.Start();
        target.Start();
        await WaitUntilAsync(() =>
            caller.Status().AdmittedPeerCount == 2
            && oldOwner.Status().AdmittedPeerCount == 1
            && target.Status().AdmittedPeerCount == 1
        );

        const string spotId = "relocated-user-spot";
        var spot = (ZLinkManagedSpot)oldOwner.GetOrCreateSpot(spotId, out _);
        DrainAndDispose(oldOwner);
        caller.ObserveSpotAuthority(
            oldOwner.RoutingId,
            spotId,
            spot.LifecycleGeneration,
            oldOwner.Status().LifecycleGeneration,
            spot.AuthorityOwnerGeneration,
            137
        );

        using var request = Message.From(new byte[] { 139 });
        Assert.Equal(
            SubmitResult.Ok,
            caller
                .EntrySpot()
                .RequestToSpot(
                    oldOwner.RoutingId,
                    spotId,
                    spot.LifecycleGeneration,
                    [request],
                    out var operation,
                    TimeSpan.FromSeconds(3)
                )
        );
        // A second request is admitted too; nothing is refused for want of a completion slot.
        Assert.Equal(
            SubmitResult.Ok,
            caller
                .EntrySpot()
                .RequestToSpot(
                    oldOwner.RoutingId,
                    spotId,
                    spot.LifecycleGeneration,
                    [request],
                    out var second,
                    TimeSpan.FromSeconds(3)
                )
        );
        Assert.NotEqual(default, second);
        Assert.NotEqual(operation, second);

        await WaitUntilAsync(() => oldOwner.Status().PendingApplicationMessages == 2);
        var inboundRecords = new List<MeshReceiveRecord>();
        await WaitUntilAsync(() =>
        {
            using var ready = new MeshReadyBatch();
            oldOwner.DrainReady(MeshReadyDomains.Application, ready, RecvFlags.DontWait);
            for (var index = 0; index < ready.Count; index++)
            {
                using var claim = ready.TakeClaim(index);
                using var received = new MeshReceiveBatch();
                if (!claim.Receive(received, RecvFlags.DontWait))
                    continue;
                for (var item = 0; item < received.Count; item++)
                    inboundRecords.Add(received[item]);
            }
            return inboundRecords.Count >= 2;
        });
        var inbound = Assert.Single(
            inboundRecords.Where(record => record.OperationId == operation)
        );
        Assert.NotEqual(caller.RoutingId, oldOwner.RoutingId);
        Assert.NotEqual(oldOwner.RoutingId, target.RoutingId);
        Assert.Equal(MeshRecordKind.SpotRequest, inbound.Kind);
        Assert.Equal(operation, inbound.OperationId);
        Assert.Equal(operation.Low, inbound.ReplyRouteId);

        var relay = new ZLinkServiceWireCodec.ReplyRelayRecord(
            operation,
            inbound.ReplyRouteId,
            new ZLinkServiceWireCodec.RelocationWireId(149, 151),
            target.Status().LifecycleGeneration,
            new ZLinkServiceWireCodec.RelocationCoordinatorFence(
                "relocated-spot-target-owner",
                157,
                target.RoutingId,
                target.Status().LifecycleGeneration,
                "relocated-spot-root"
            ),
            163,
            167,
            (uint)RequestResult.Ok,
            Pb.FrameworkErrorCode.Unspecified
        );
        var response = new[] { Message.From(new byte[] { 173 }) };
        try
        {
            var unauthenticatedPayload = new[] { Message.From(new byte[] { 171 }) };
            var unauthenticatedAck = await replyTarget.RelayAsync(
                relay,
                target.RoutingId,
                checked(target.Status().LifecycleGeneration + 1),
                unauthenticatedPayload,
                CancellationToken.None
            );
            Assert.Null(unauthenticatedAck);
            Assert.True(MessageTestAssertions.IsDisposed(unauthenticatedPayload[0]));

            var firstAck = await target.RelayRelocationReplyAsync(
                caller.RoutingId,
                relay,
                requestSource,
                response,
                TimeSpan.FromSeconds(3),
                CancellationToken.None
            );
            Assert.Equal(
                (byte)ZLinkRelocationReplyCompletionState.TerminalReceived,
                firstAck.Status
            );
            Assert.Equal(requestSource, firstAck.RequestSource);

            await WaitUntilAsync(() => caller.Status().PendingInfrastructureMessages > 0);
            var completion = Assert.Single(
                DrainRecords(caller)
                    .Where(record =>
                        record.Kind == MeshRecordKind.Completion && record.OperationId == operation
                    )
            );
            Assert.Equal(MeshOperationKind.SpotRequest, completion.OperationKind);

            var duplicateAck = await target.RelayRelocationReplyAsync(
                caller.RoutingId,
                relay,
                requestSource,
                response,
                TimeSpan.FromSeconds(3),
                CancellationToken.None
            );
            Assert.Equal(
                (byte)ZLinkRelocationReplyCompletionState.AlreadyTerminal,
                duplicateAck.Status
            );
            await Task.Delay(50);
            Assert.DoesNotContain(
                DrainRecords(caller),
                record =>
                    record.Kind == MeshRecordKind.Completion && record.OperationId == operation
            );
            Assert.Equal(
                SubmitResult.Ok,
                caller
                    .EntrySpot()
                    .RequestToSpot(
                        oldOwner.RoutingId,
                        spotId,
                        spot.LifecycleGeneration,
                        [request],
                        out var nextOperation,
                        TimeSpan.FromSeconds(3)
                    )
            );
            Assert.NotEqual(default, nextOperation);
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(response);
        }
    }

    [Fact]
    public async Task RelocationReplyFromAnOldCallerLifecycleCannotCompleteAReusedRoute()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        const string rid = "restarted-reply-caller";
        MeshOperationId oldOperation;
        ZLinkServiceWireCodec.RequestSourceFence oldSource;
        await using (var oldCaller = NewNode(context, rid))
        {
            oldSource = new ZLinkServiceWireCodec.RequestSourceFence(
                "old-caller-owner",
                71,
                oldCaller.RoutingId,
                oldCaller.Status().LifecycleGeneration
            );
            oldCaller.SetLocalRequestSourceFence(oldSource);
            var actor = oldCaller.CreateActor("old-caller-actor");
            DrainAndDispose(oldCaller);
            using var request = Message.From(new byte[] { 73 });
            Assert.Equal(
                SubmitResult.Ok,
                oldCaller.RequestToActor(
                    actor,
                    [request],
                    out oldOperation,
                    TimeSpan.FromSeconds(30)
                )
            );
        }

        await using var restartedCaller = NewNode(context, rid);
        Assert.NotEqual(oldOperation.High, restartedCaller.Status().LifecycleGeneration);
        var restartedSource = new ZLinkServiceWireCodec.RequestSourceFence(
            "new-caller-owner",
            79,
            restartedCaller.RoutingId,
            restartedCaller.Status().LifecycleGeneration
        );
        restartedCaller.SetLocalRequestSourceFence(restartedSource);
        var restartedActor = restartedCaller.CreateActor("new-caller-actor");
        DrainAndDispose(restartedCaller);
        using var restartedRequest = Message.From(new byte[] { 83 });
        Assert.Equal(
            SubmitResult.Ok,
            restartedCaller.RequestToActor(
                restartedActor,
                [restartedRequest],
                out var restartedOperation,
                TimeSpan.FromSeconds(30)
            )
        );
        Assert.Equal(oldOperation.Low, restartedOperation.Low);
        Assert.NotEqual(oldOperation.High, restartedOperation.High);

        var oldRelay = new ZLinkServiceWireCodec.ReplyRelayRecord(
            oldOperation,
            oldOperation.Low,
            new ZLinkServiceWireCodec.RelocationWireId(89, 97),
            101,
            new ZLinkServiceWireCodec.RelocationCoordinatorFence(
                "old-coordinator",
                103,
                RoutingId.From("old-coordinator-node"),
                101,
                "old-root"
            ),
            107,
            109,
            (uint)RequestResult.Ok,
            Pb.FrameworkErrorCode.Unspecified
        );
        using var stalePayload = Message.From(new byte[] { 113 });
        var completion = restartedCaller.TryCompleteRelocationReply(oldRelay, [stalePayload]);
        Assert.Equal(ZLinkRelocationReplyCompletionState.AlreadyTerminal, completion.State);
        Assert.Equal(restartedSource, completion.RequestSource);
        Assert.True(MessageTestAssertions.IsDisposed(stalePayload));

        using var ready = new MeshReadyBatch();
        restartedCaller.DrainReady(MeshReadyDomains.Application, ready, RecvFlags.DontWait);
        using var claim = ready.TakeClaim(0);
        using var received = new MeshReceiveBatch();
        Assert.True(claim.Receive(received, RecvFlags.DontWait));
        Assert.Equal(SubmitResult.Ok, received[0].Reply(Array.Empty<Message>()));
        Assert.Contains(
            DrainRecords(restartedCaller),
            record =>
                record.Kind == MeshRecordKind.Completion && record.OperationId == restartedOperation
        );
    }

    [Fact]
    public async Task LocalSpotCatalogRejectsPreparedActivationAfterSpotCapacityIsReached()
    {
        ProductionUserSpot.Reset();
        var services = new ServiceCollection();
        services.AddZLinkFramework(options =>
        {
            options.UseTestLocationStore();
            var node = options.AddRouteMesh("objects").Listen("tcp://127.0.0.1:0").SetSpotLimit(1);
            node.Objects()
                .Server()
                .AddSpotFactory<ProductionUserSpot>(
                    "Tests.ProductionUserSpot",
                    factory => factory.StableTypeLimit(1).DisableRelocation()
                );
        });

        await using var provider = services.BuildServiceProvider();
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        var locations = provider.GetRequiredService<ZLinkLocationRuntime>();
        await locations.StartAsync(runtime.PrepareLocationNodeRoutingId(), CancellationToken.None);
        PreparedReservedSpot? prepared = null;
        ZLinkSpotNodeRuntime? node = null;
        ZLinkSpotNodeCatalog? generatedCatalog = null;
        await using var timerScheduler = new ZLinkTimerScheduler();
        try
        {
            await runtime.StartAsync(CancellationToken.None);
            await provider
                .GetRequiredService<ZLinkLocationAutoConnectHost>()
                .StartAsync(
                    await runtime.GetStartedStateForRoutingAsync(CancellationToken.None),
                    CancellationToken.None
                );
            node = runtime.GetSpotNodeRuntime("objects");
            prepared = await node.Catalog.PrepareReservedAsync(
                typeof(ProductionUserSpot),
                $"prepared-{Guid.NewGuid():D}",
                objectGeneration: 1,
                authorityOwnerGeneration: 1,
                ZLinkMessage.Empty,
                CancellationToken.None
            );

            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                node
                    .Catalog.PrepareReservedAsync(
                        typeof(ProductionUserSpot),
                        $"prepared-{Guid.NewGuid():D}",
                        objectGeneration: 2,
                        authorityOwnerGeneration: 2,
                        ZLinkMessage.Empty,
                        CancellationToken.None
                    )
                    .AsTask()
            );
            Assert.Equal(
                ZLinkFrameworkErrorKind.Unavailable,
                Assert.IsType<ZLinkFrameworkException>(error).Kind
            );

            if (prepared is { } reservedPrepared)
            {
                await node.Catalog.DiscardReservedAsync(reservedPrepared);
                prepared = null;
            }
            generatedCatalog = new ZLinkSpotNodeCatalog(
                provider,
                runtime,
                runtime.Registration,
                node.Registration,
                node.Node,
                "objects",
                lifecycle: null,
                timerScheduler: timerScheduler
            );
            var createGate = ProductionUserSpot.BlockNextCreate();
            var firstCreate = generatedCatalog
                .CreateAsync(typeof(ProductionUserSpot), ZLinkMessage.Empty, CancellationToken.None)
                .AsTask();
            try
            {
                await createGate.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                var generatedError = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                    generatedCatalog
                        .CreateAsync(
                            typeof(ProductionUserSpot),
                            ZLinkMessage.Empty,
                            CancellationToken.None
                        )
                        .AsTask()
                );
                Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, generatedError.Kind);
            }
            finally
            {
                createGate.Release.TrySetResult();
            }
            var generated = await firstCreate;
            Assert.Equal(ZLinkSpotCreateState.Created, generated.State);
        }
        finally
        {
            if (prepared is { } reserved && node is { } spotNode)
                await spotNode.Catalog.DiscardReservedAsync(reserved);
            if (generatedCatalog is not null)
                await generatedCatalog.DisposeAsync();
            await timerScheduler.DisposeAsync();
            await runtime.StopAsync(CancellationToken.None);
            await locations.RemoveOwnedRowsBeforeRoutingIdReleaseAsync(CancellationToken.None);
            await locations.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task InstanceSpotMonitoringIncludesPreparedActivation()
    {
        var services = new ServiceCollection();
        services.AddZLinkFramework(options =>
        {
            options.UseTestLocationStore();
            var node = options.AddRouteMesh("objects").Listen("tcp://127.0.0.1:0");
            node.Objects()
                .Server()
                .AddInstanceSpotFactory<MonitoringInstanceSpot>(
                    "Tests.MonitoringInstanceSpot",
                    factory => factory.StableTypeLimit(1).DisableRelocation()
                );
        });

        await using var provider = services.BuildServiceProvider();
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        var locations = provider.GetRequiredService<ZLinkLocationRuntime>();
        await locations.StartAsync(runtime.PrepareLocationNodeRoutingId(), CancellationToken.None);
        PreparedReservedSpot? prepared = null;
        try
        {
            await runtime.StartAsync(CancellationToken.None);
            await provider
                .GetRequiredService<ZLinkLocationAutoConnectHost>()
                .StartAsync(
                    await runtime.GetStartedStateForRoutingAsync(CancellationToken.None),
                    CancellationToken.None
                );
            var node = runtime.GetSpotNodeRuntime("objects");
            prepared = await node.Catalog.PrepareInstanceReservedAsync(
                "Tests.MonitoringInstanceSpot",
                $"instance-{Guid.NewGuid():D}",
                objectGeneration: 1,
                authorityOwnerGeneration: 1,
                CancellationToken.None
            );

            var snapshot = Assert.Single(node.GetInstanceSpotMonitoringSnapshots());
            Assert.Equal(0UL, snapshot.ActiveCount);
            Assert.Equal(1UL, snapshot.ActivatingCount);
            Assert.Equal(0UL, snapshot.ClosingCount);
        }
        finally
        {
            if (prepared is { } reserved)
                await runtime.GetSpotNodeRuntime("objects").Catalog.DiscardReservedAsync(reserved);
            await runtime.StopAsync(CancellationToken.None);
            await locations.RemoveOwnedRowsBeforeRoutingIdReleaseAsync(CancellationToken.None);
            await locations.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task InstanceSpotIdleInspectionRotatesWithABoundedBatch()
    {
        const string stableType = "Tests.IdleBatchInstanceSpot";
        var services = new ServiceCollection();
        services.AddZLinkFramework(options =>
        {
            options.UseTestLocationStore();
            var node = options
                .AddRouteMesh("objects")
                .Listen("tcp://127.0.0.1:0")
                .SetSpotLimit(128);
            node.Objects()
                .Server()
                .AddInstanceSpotFactory<MonitoringInstanceSpot>(
                    stableType,
                    factory => factory.StableTypeLimit(128).DisableRelocation()
                );
        });

        await using var provider = services.BuildServiceProvider();
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        var locations = provider.GetRequiredService<ZLinkLocationRuntime>();
        await locations.StartAsync(runtime.PrepareLocationNodeRoutingId(), CancellationToken.None);
        ZLinkSpotNodeCatalog? catalog = null;
        ZLinkTimerScheduler? timerScheduler = null;
        ZLinkSpotNodeCatalog? singleCatalog = null;
        ZLinkTimerScheduler? singleTimerScheduler = null;
        try
        {
            await runtime.StartAsync(CancellationToken.None);
            await provider
                .GetRequiredService<ZLinkLocationAutoConnectHost>()
                .StartAsync(
                    await runtime.GetStartedStateForRoutingAsync(CancellationToken.None),
                    CancellationToken.None
                );
            var nodeRuntime = runtime.GetSpotNodeRuntime("objects");
            timerScheduler = new ZLinkTimerScheduler();
            catalog = new ZLinkSpotNodeCatalog(
                provider,
                runtime,
                runtime.Registration,
                nodeRuntime.Registration,
                nodeRuntime.Node,
                "objects",
                lifecycle: null,
                timerScheduler: timerScheduler!
            );
            var total = ZLinkSpotNodeCatalog.IdleEvictionBatchSize + 1;

            for (var index = 0; index < total; index++)
            {
                var prepared = await catalog.PrepareInstanceReservedAsync(
                    stableType,
                    $"idle-batch-{index}-{Guid.NewGuid():N}",
                    objectGeneration: 1,
                    authorityOwnerGeneration: 1,
                    CancellationToken.None
                );
                await PublishIdleAsync(catalog, prepared);
            }

            var first = await catalog.SnapshotIdleEvictionCandidatesAsync();
            var second = await catalog.SnapshotIdleEvictionCandidatesAsync();
            var distinct = first
                .Concat(second)
                .Select(static activation => activation.SpotId)
                .Distinct(StringComparer.Ordinal)
                .Count();

            Assert.Equal(ZLinkSpotNodeCatalog.IdleEvictionBatchSize, first.Count);
            Assert.Equal(ZLinkSpotNodeCatalog.IdleEvictionBatchSize, second.Count);
            Assert.Equal(total, distinct);

            singleTimerScheduler = new ZLinkTimerScheduler();
            singleCatalog = new ZLinkSpotNodeCatalog(
                provider,
                runtime,
                runtime.Registration,
                nodeRuntime.Registration,
                nodeRuntime.Node,
                "objects",
                lifecycle: null,
                timerScheduler: singleTimerScheduler
            );
            var singlePrepared = await singleCatalog.PrepareInstanceReservedAsync(
                stableType,
                $"idle-single-{Guid.NewGuid():N}",
                objectGeneration: 1,
                authorityOwnerGeneration: 1,
                CancellationToken.None
            );
            await PublishIdleAsync(singleCatalog, singlePrepared);

            var singleFirst = await singleCatalog.SnapshotIdleEvictionCandidatesAsync();
            var singleSecond = await singleCatalog.SnapshotIdleEvictionCandidatesAsync();
            Assert.Single(singleFirst);
            Assert.Single(singleSecond);
            Assert.Equal(singleFirst[0].SpotId, singleSecond[0].SpotId);
        }
        finally
        {
            if (singleCatalog is not null)
                await singleCatalog.DisposeAsync();
            if (singleTimerScheduler is not null)
                await singleTimerScheduler.DisposeAsync();
            if (catalog is not null)
                await catalog.DisposeAsync();
            if (timerScheduler is not null)
                await timerScheduler.DisposeAsync();
            await runtime.StopAsync(CancellationToken.None);
            await locations.RemoveOwnedRowsBeforeRoutingIdReleaseAsync(CancellationToken.None);
            await locations.StopAsync(CancellationToken.None);
        }
    }

    // The catalog has no Location Store here, so no committed authority. The message that
    // activated the Spot is already handled.
    private static async Task PublishIdleAsync(
        ZLinkSpotNodeCatalog catalog,
        PreparedReservedSpot prepared
    )
    {
        Assert.True(
            await catalog.PublishReservedAsync(prepared, prepared.InstanceStableType!, null!)
        );
        await catalog.OpenInstanceAsync(prepared, Task.CompletedTask);
    }

    [Fact]
    public async Task FrameworkHostAutomaticallyExecutesRemoteUserSpotCreateAndCloseAgainstAuthorityStore()
    {
        ProductionUserSpot.Reset();
        var suffix = Guid.NewGuid().ToString("N");
        var targetRid = RoutingId.From($"production-target-{suffix}");
        var sourceRid = RoutingId.From($"production-source-{suffix}");
        const string bindEndpoint = "tcp://127.0.0.1:0";
        const string stableType = "Tests.ProductionUserSpot";

        var services = new ServiceCollection();
        services.AddZLinkFramework(options =>
        {
            options.UseTestLocationStore();
            var node = options
                .AddRouteMesh("objects")
                .Listen(bindEndpoint)
                .SetRoutingIdPrefix($"production-target-{suffix}")
                .SetSpotLimit(100);
            node.Objects()
                .Server()
                .AddSpotFactory<ProductionUserSpot>(
                    stableType,
                    factory => factory.StableTypeLimit(100).DisableRelocation()
                );
        });

        await using var provider = services.BuildServiceProvider();
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        var locations = provider.GetRequiredService<ZLinkLocationRuntime>();
        var autoConnect = provider.GetRequiredService<ZLinkLocationAutoConnectHost>();
        targetRid = runtime.PrepareLocationNodeRoutingId();
        await locations.StartAsync(targetRid, CancellationToken.None);
        await runtime.StartAsync(CancellationToken.None);
        await autoConnect.StartAsync(
            await runtime.GetStartedStateForRoutingAsync(CancellationToken.None),
            CancellationToken.None
        );
        var targetEndpoint = Assert.IsType<string>(
            runtime.GetSpotNodeRuntime("objects").Node.MeshStatus().LocalEndpoint
        );
        try
        {
            var target = runtime.GetSpotNodeRuntime("objects");
            Assert.NotNull(target.StartupState);
            targetRid = target.Node.RoutingId;
            await using var sourceContext = Systems.Zlink.Zlink.CreateContext();
            await using var source = new ZLinkManagedMeshNode(sourceContext, "objects");
            source.SetRoutingId(sourceRid);
            source.SetBind(bindEndpoint);
            source.Start();
            var sourceEndpoint = Assert.IsType<string>(source.Status().LocalEndpoint);
            source.ConnectPeer(targetEndpoint, targetRid);
            target.Node.ConnectPeer(sourceRid, sourceEndpoint);
            await WaitUntilAsync(() =>
                source.Status().AdmittedPeerCount == 1
                && target.Node.MeshStatus().AdmittedPeerCount == 1
            );

            var store = Assert.IsAssignableFrom<IZLinkLocationRepository>(
                runtime.Registration.Locations.ResolveStore()
            );
            var owner = locations.OwnerToken;
            var targetGeneration = target.Node.MeshStatus().LifecycleGeneration;
            var descriptorKey = new ZLinkMeshNodeDescriptorKey("objects", targetRid);
            var expectedDescriptor = new ZLinkMeshNodeDescriptor(
                "objects",
                targetRid,
                targetGeneration,
                1,
                targetEndpoint,
                new Dictionary<string, int>(StringComparer.Ordinal) { ["objects"] = 100 },
                string.Empty,
                owner.OwnerId,
                owner.LeaseGeneration,
                DateTimeOffset.UtcNow
            )
            {
                ObjectRole = ZLinkMeshNodeObjectRole.Server,
                EntrySpotId = $"production-entry-{Guid.NewGuid():D}",
                State = ZLinkFrameworkRuntimeState.Serving,
                ObjectCapabilities =
                [
                    new ZLinkObjectCapability(
                        ZLinkPlacementObjectKind.UserSpot,
                        stableType,
                        ZLinkObjectMaintenancePolicyKind.Disabled,
                        false,
                        100
                    ),
                ],
                Capacity = new ZLinkPlacementCapacity(
                    new ZLinkPopulationCapacity(0, 0, 0),
                    new ZLinkPopulationCapacity(0, 0, 100),
                    [
                        new ZLinkSpotTypeCapacity(
                            ZLinkPlacementObjectKind.UserSpot,
                            stableType,
                            0,
                            0,
                            100
                        ),
                    ]
                ),
            };
            var descriptors = (
                await store.ListMeshNodesAsync(
                    "objects",
                    new ZLinkPageRequest(100),
                    CancellationToken.None
                )
            ).Items;
            var descriptor = Assert.Single(descriptors, row => row.Rid == targetRid);
            Assert.Equal(targetGeneration, descriptor.LifecycleGeneration);
            Assert.Equal(expectedDescriptor.OwnerId, descriptor.OwnerId);
            Assert.Equal(expectedDescriptor.LeaseGeneration, descriptor.LeaseGeneration);

            var spotId = $"production-spot-{suffix}";
            var authorityKey = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId);
            var creationPayload = ZLinkApplicationPayloadEnvelopeCodec.Encode(
                ZLinkApplicationPayloadEnvelopeCodec.CreationPacketName,
                ZLinkEnvelopeCodec.DefaultContentType,
                "{}"u8
            );
            var deadline = checked(
                (ulong)DateTimeOffset.UtcNow.AddSeconds(5).ToUnixTimeMilliseconds()
            );

            Assert.Equal(
                SubmitResult.Ok,
                source.CreateUserSpot(
                    targetRid,
                    targetGeneration,
                    spotId,
                    stableType,
                    ZLinkEnvelopeCodec.DefaultContentType,
                    ReadOnlyMemory<byte>.Empty,
                    deadline,
                    out var createOperation,
                    TimeSpan.FromSeconds(3)
                )
            );
            await WaitUntilAsync(() => source.Status().PendingInfrastructureMessages > 0);
            var (createCompletion, replyParts) = DrainCompletion(source, createOperation);
            try
            {
                Assert.Equal((int)RequestResult.Ok, createCompletion.TerminalResult);
                Assert.Equal(
                    UserSpotCreateResult.Created,
                    createCompletion.UserSpotCreateCompletion?.Result
                );
                Assert.Equal(1, ProductionUserSpot.CreateCount);
                Assert.Equal(
                    createCompletion.UserSpotCreateCompletion?.ObjectGeneration,
                    ProductionUserSpot.ObjectGenerationObservedDuringCreate
                );
                Assert.Equal(2, replyParts.Count);
                var replyHeader = ZLinkEnvelopeCodec.DecodeHeader(replyParts);
                Assert.Equal(ZLinkMessageKind.Response, replyHeader.Kind);
                Assert.Equal(string.Empty, replyHeader.MessageName);
                Assert.Contains(
                    "production-created",
                    System.Text.Encoding.UTF8.GetString(replyParts[1].AsReadOnlySpan()),
                    StringComparison.Ordinal
                );
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(replyParts);
            }

            var active = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await store.ReadAuthorityAsync(authorityKey)
            );
            var closeFence = new UserSpotCloseFence(
                spotId,
                active.Snapshot.ObjectGeneration,
                targetRid,
                targetGeneration,
                active.Snapshot.AuthorityOwnerGeneration,
                active.Snapshot.StoreVersion
            );
            Assert.Equal(
                SubmitResult.Ok,
                source.CloseUserSpot(
                    targetRid,
                    closeFence,
                    deadline,
                    out var closeOperation,
                    TimeSpan.FromSeconds(3)
                )
            );
            await WaitUntilAsync(() => source.Status().PendingInfrastructureMessages > 0);
            var (closeCompletion, closeParts) = DrainCompletion(source, closeOperation);
            ZLinkMessageParts.DisposeAll(closeParts);
            Assert.Equal(
                new UserSpotCloseCompletion(true),
                closeCompletion.UserSpotCloseCompletion
            );
            Assert.Equal(1, ProductionUserSpot.CloseCount);
            Assert.Equal(
                ZLinkSpotCloseReason.ExplicitClose,
                ProductionUserSpot.LastClosingContext?.Reason
            );
            Assert.True(ProductionUserSpot.LastClosingContext?.Deadline > DateTimeOffset.UtcNow);
            Assert.False(ProductionUserSpot.CleanupTokenWasCanceledAtInvocation);
            Assert.IsType<ZLinkAuthorityReadResult.Missing>(
                await store.ReadAuthorityAsync(authorityKey)
            );

            var orphanRid = $"production-orphan-{suffix}";
            var orphanKey = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(orphanRid);
            var orphanReservation = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
                await store.ReserveAsync(
                    new ZLinkObjectReservationRequest(
                        ZLinkPlacementObjectKind.UserSpot,
                        orphanKey,
                        stableType,
                        ReadOnlyMemory<byte>.Empty,
                        descriptorKey,
                        targetGeneration,
                        owner,
                        ZLinkUserSpotAuthorityPayloadCodec.Encode(
                            new ZLinkUserSpotAuthorityPayload(
                                ZLinkUserSpotAuthorityState.Creating,
                                stableType,
                                orphanRid,
                                owner.OwnerId,
                                checked((ulong)owner.LeaseGeneration),
                                "objects",
                                targetRid,
                                targetGeneration
                            )
                        ),
                        new ZLinkCapacityVector(
                            0,
                            1,
                            new ZLinkSpotTypeCapacityDelta(
                                ZLinkPlacementObjectKind.UserSpot,
                                stableType,
                                1
                            )
                        )
                    )
                )
            );
            var orphanActive = Assert.IsType<ZLinkObjectCommitResult.Committed>(
                await store.CommitAsync(
                    orphanReservation.Reservation,
                    ZLinkUserSpotAuthorityPayloadCodec.Encode(
                        new ZLinkUserSpotAuthorityPayload(
                            ZLinkUserSpotAuthorityState.Ready,
                            stableType,
                            orphanRid,
                            owner.OwnerId,
                            checked((ulong)owner.LeaseGeneration),
                            "objects",
                            targetRid,
                            targetGeneration
                        )
                    )
                )
            );
            var orphanFence = new UserSpotCloseFence(
                orphanRid,
                orphanActive.Snapshot.ObjectGeneration,
                targetRid,
                targetGeneration,
                orphanActive.Snapshot.AuthorityOwnerGeneration,
                orphanActive.Snapshot.StoreVersion
            );
            Assert.Equal(
                SubmitResult.Ok,
                source.CloseUserSpot(
                    targetRid,
                    orphanFence,
                    checked((ulong)DateTimeOffset.UtcNow.AddSeconds(5).ToUnixTimeMilliseconds()),
                    out var orphanCloseOperation,
                    TimeSpan.FromSeconds(3)
                )
            );
            await WaitUntilAsync(() => source.Status().PendingInfrastructureMessages > 0);
            var (orphanCompletion, orphanParts) = DrainCompletion(source, orphanCloseOperation);
            ZLinkMessageParts.DisposeAll(orphanParts);
            Assert.Equal((int)RequestResult.Conflict, orphanCompletion.TerminalResult);
            Assert.Equal((int)Pb.FrameworkErrorCode.SpotMoving, orphanCompletion.FailureErrno);
            Assert.Null(orphanCompletion.UserSpotCloseCompletion);
            var retainedOrphan = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await store.ReadAuthorityAsync(orphanKey)
            );
            Assert.True(
                ZLinkUserSpotAuthorityPayloadCodec.TryDecode(
                    retainedOrphan.Snapshot.Payload.Span,
                    out var retainedPayload
                )
            );
            Assert.Equal(ZLinkUserSpotAuthorityState.Ready, retainedPayload.State);

            // Spec §7: the owner has no local incarnation and the Store holds
            // another generation of this Spot ID. The command 48 owner path and
            // the owner's own manager Close both end InvalidOperation.
            var staleOrphanFence = orphanFence with
            {
                ObjectGeneration = orphanFence.ObjectGeneration + 1,
            };
            Assert.Equal(
                SubmitResult.Ok,
                source.CloseUserSpot(
                    targetRid,
                    staleOrphanFence,
                    checked((ulong)DateTimeOffset.UtcNow.AddSeconds(5).ToUnixTimeMilliseconds()),
                    out var staleOrphanOperation,
                    TimeSpan.FromSeconds(3)
                )
            );
            await WaitUntilAsync(() => source.Status().PendingInfrastructureMessages > 0);
            var (staleCompletion, staleParts) = DrainCompletion(source, staleOrphanOperation);
            ZLinkMessageParts.DisposeAll(staleParts);
            Assert.Equal((int)RequestResult.Conflict, staleCompletion.TerminalResult);
            Assert.Equal(
                (int)Pb.FrameworkErrorCode.SpotGenerationStale,
                staleCompletion.FailureErrno
            );
            var directStale = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await runtime.CloseAsync(
                    new SpotRef(orphanRid, staleOrphanFence.ObjectGeneration, "objects", targetRid)
                )
            );
            Assert.Equal(ZLinkFrameworkErrorKind.InvalidOperation, directStale.Kind);
        }
        finally
        {
            await autoConnect.StopAsync(CancellationToken.None);
            await runtime.StopAsync(CancellationToken.None);
            await locations.RemoveOwnedRowsBeforeRoutingIdReleaseAsync(CancellationToken.None);
            await locations.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public Task PublicSpotManagerUsesReserveAndRemoteUserSpotCommands() =>
        RunPublicUserSpotCreationAsync();

    [Theory]
    [InlineData("reference")]
    [InlineData("callback")]
    public Task InvalidUserSpotCreationRequestRecordsFailed(string damage) =>
        RunPublicUserSpotCreationAsync(damage);

    private static async Task RunPublicUserSpotCreationAsync(string? damage = null)
    {
        ProductionUserSpot.Reset();
        var suffix = Guid.NewGuid().ToString("N");
        var locationProvider = new ZLinkInMemoryProviderLocationStore();
        var locationStore = new ZLinkProviderLocationRepository(locationProvider);
        var sourceRid = RoutingId.From($"public-source-{suffix}");
        var targetRid = RoutingId.From($"public-target-{suffix}");
        const string bindEndpoint = "tcp://127.0.0.1:0";

        ServiceProvider Build(RoutingId rid, bool server)
        {
            var services = new ServiceCollection();
            services.AddZLinkFramework(options =>
            {
                options.AddLocationStore(locationProvider);
                var node = options
                    .AddRouteMesh("objects")
                    .Listen(bindEndpoint)
                    .SetRoutingIdPrefix(rid.ToString())
                    .SetSpotLimit(100);
                var objects = node.Objects();
                if (server)
                {
                    objects
                        .Server()
                        .AddSpotFactory<ProductionUserSpot>(
                            "Tests.ProductionUserSpot",
                            factory => factory.StableTypeLimit(100).DisableRelocation()
                        );
                }
                else
                {
                    objects.Client();
                }
            });
            return services.BuildServiceProvider();
        }

        await using var targetProvider = Build(targetRid, true);
        await using var sourceProvider = Build(sourceRid, false);
        var target = targetProvider.GetRequiredService<ZLinkFrameworkRuntime>();
        var source = sourceProvider.GetRequiredService<ZLinkFrameworkRuntime>();
        var targetLocations = targetProvider.GetRequiredService<ZLinkLocationRuntime>();
        var sourceLocations = sourceProvider.GetRequiredService<ZLinkLocationRuntime>();
        var targetAutoConnect = targetProvider.GetRequiredService<ZLinkLocationAutoConnectHost>();
        var sourceAutoConnect = sourceProvider.GetRequiredService<ZLinkLocationAutoConnectHost>();
        targetRid = target.PrepareLocationNodeRoutingId();
        sourceRid = source.PrepareLocationNodeRoutingId();
        await targetLocations.StartAsync(targetRid, CancellationToken.None);
        await sourceLocations.StartAsync(sourceRid, CancellationToken.None);
        await target.StartAsync(CancellationToken.None);
        await source.StartAsync(CancellationToken.None);
        await targetAutoConnect.StartAsync(
            await target.GetStartedStateForRoutingAsync(CancellationToken.None),
            CancellationToken.None
        );
        await sourceAutoConnect.StartAsync(
            await source.GetStartedStateForRoutingAsync(CancellationToken.None),
            CancellationToken.None
        );
        var sourceEndpoint = Assert.IsType<string>(
            source.GetSpotNodeRuntime("objects").Node.MeshStatus().LocalEndpoint
        );
        var targetEndpoint = Assert.IsType<string>(
            target.GetSpotNodeRuntime("objects").Node.MeshStatus().LocalEndpoint
        );
        targetRid = target.GetSpotNodeRuntime("objects").Node.RoutingId;
        sourceRid = source.GetSpotNodeRuntime("objects").Node.RoutingId;
        try
        {
            target.GetSpotNodeRuntime("objects").Node.ConnectPeer(sourceRid, sourceEndpoint);
            await WaitUntilAsync(() =>
                source.GetSpotNodeRuntime("objects").Node.MeshStatus().AdmittedPeerCount > 0
            );
            ZLinkMeshNodeDescriptor? currentDescriptor = null;
            for (var attempt = 0; attempt < 500 && currentDescriptor is null; attempt++)
            {
                currentDescriptor = (
                    await locationStore.ListMeshNodesAsync("objects", default)
                ).Items.SingleOrDefault(row => row.Rid == targetRid);
                if (currentDescriptor is null)
                    await Task.Delay(10);
            }
            var descriptor = Assert.IsType<ZLinkMeshNodeDescriptor>(currentDescriptor);
            Assert.Contains(
                descriptor.ObjectCapabilities,
                capability =>
                    capability.ObjectKind == ZLinkPlacementObjectKind.UserSpot
                    && capability.StableType == "Tests.ProductionUserSpot"
            );
            if (damage is not null)
            {
                await AssertInvalidUserSpotCreationAsync(
                    damage,
                    locationProvider,
                    (ZLinkProviderLocationRepository)
                        target.Services.GetRequiredService<ZLinkLocationRuntime>().Store,
                    target,
                    descriptor,
                    sourceRid
                );
                return;
            }

            var spotId = $"public-spot-{suffix}";
            using var operationTimeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            using var customPayload = Message.From([9, 8, 7]);
            var allocated = await source
                .Create("Tests.ProductionUserSpot")
                .Request(
                    ZLinkMessage.FromEnvelopePayload(
                        "application/x-zlink-test",
                        customPayload,
                        source.Registration.Codecs
                    )
                )
                .Async(operationTimeout.Token);
            Assert.Equal(ZLinkSpotCreateState.Created, allocated.State);
            Assert.Equal("application/x-zlink-test", ProductionUserSpot.LastCreateContentType);
            Assert.Equal(allocated.Spot, await source.FindAsync(allocated.Spot.SpotId));
            Assert.NotNull(await target.FindAsync(allocated.Spot.SpotId));
            Assert.True(await source.CloseAsync(allocated.Spot, operationTimeout.Token));
            Assert.Null(await target.FindAsync(allocated.Spot.SpotId));

            var created = await source
                .GetOrCreate(spotId, "Tests.ProductionUserSpot")
                .Request(new { Name = "created" })
                .Async(operationTimeout.Token);
            Assert.Equal(ZLinkSpotCreateState.Created, created.State);
            Assert.Equal(created.Spot, await source.FindAsync(spotId));
            Assert.NotNull(await target.FindAsync(spotId));
            var existing = await source
                .GetOrCreate(spotId, "Tests.ProductionUserSpot")
                .Async(operationTimeout.Token);
            Assert.Equal(ZLinkSpotCreateState.Existing, existing.State);
            Assert.Equal(created.Spot, existing.Spot);
            Assert.True(await source.CloseAsync(created.Spot, operationTimeout.Token));
            Assert.Null(await target.FindAsync(spotId));

            var joiningRid = $"joining-spot-{suffix}";
            var createGate = ProductionUserSpot.BlockNextCreate();
            var ownerCreate = source
                .GetOrCreate(joiningRid, "Tests.ProductionUserSpot")
                .Async(operationTimeout.Token)
                .AsTask();
            await createGate.Entered.Task.WaitAsync(operationTimeout.Token);
            var joiningPending = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await locationStore.ReadAuthorityAsync(
                    ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(joiningRid),
                    operationTimeout.Token
                )
            );
            Assert.Equal(
                ZLinkPlacementAllocationState.Reserved,
                joiningPending.Snapshot.Allocation.State
            );
            var pending = Assert.IsType<ZLinkReservedObjectCreation>(
                joiningPending.Snapshot.ReservedCreation
            );
            Assert.NotEmpty(pending.ReservationId);
            Assert.Empty(
                Assert
                    .IsType<ZLinkStoreScanResult.Page>(
                        await locationProvider.ScanAsync(new("creation-request\0", null, 10))
                    )
                    .Value.Items
            );
            var joinedCreate = source
                .GetOrCreate(joiningRid, "Tests.ProductionUserSpot")
                .Async(operationTimeout.Token)
                .AsTask();
            Assert.False(joinedCreate.IsCompleted);
            createGate.Release.TrySetResult();
            var ownerResult = await ownerCreate;
            var joinedResult = await joinedCreate;
            Assert.Equal(ZLinkSpotCreateState.Created, ownerResult.State);
            Assert.Equal(ZLinkSpotCreateState.Existing, joinedResult.State);
            Assert.Equal(ownerResult.Spot, joinedResult.Spot);
            Assert.True(await source.CloseAsync(ownerResult.Spot, operationTimeout.Token));
        }
        finally
        {
            await sourceAutoConnect.StopAsync(CancellationToken.None);
            await source.StopAsync(CancellationToken.None);
            await sourceLocations.RemoveOwnedRowsBeforeRoutingIdReleaseAsync(
                CancellationToken.None
            );
            await sourceLocations.StopAsync(CancellationToken.None);
            await targetAutoConnect.StopAsync(CancellationToken.None);
            await target.StopAsync(CancellationToken.None);
            await targetLocations.RemoveOwnedRowsBeforeRoutingIdReleaseAsync(
                CancellationToken.None
            );
            await targetLocations.StopAsync(CancellationToken.None);
        }
    }

    private static async Task AssertInvalidUserSpotCreationAsync(
        string damage,
        IZLinkLocationStore provider,
        ZLinkProviderLocationRepository repository,
        ZLinkFrameworkRuntime target,
        ZLinkMeshNodeDescriptor descriptor,
        RoutingId sourceRid
    )
    {
        const string spotId = "invalid-request";
        const string stableType = "Tests.ProductionUserSpot";
        var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId);
        var node = target.GetSpotNodeRuntime(descriptor.MeshName);
        var operationTarget = new ZLinkUserSpotOperationTarget(
            repository,
            node.Catalog,
            node.Node,
            node.Registration,
            target.Registration.Codecs,
            target.Services.GetRequiredService<ZLinkLocationLifecycle>()
        );
        var operation = new UserSpotCreateOperation(
            1,
            new MeshOperationId(0, 1),
            sourceRid,
            1,
            spotId,
            stableType,
            checked((ulong)DateTimeOffset.UtcNow.AddSeconds(5).ToUnixTimeMilliseconds()),
            descriptor.Rid,
            descriptor.LifecycleGeneration,
            ZLinkMessage.DefaultContentType,
            "{}"u8.ToArray()
        );
        if (damage == "reference")
        {
            var owner = new ZLinkLocationOwnerToken(descriptor.OwnerId, descriptor.LeaseGeneration);
            var capacity = new ZLinkCapacityVector(
                0,
                1,
                new ZLinkSpotTypeCapacityDelta(ZLinkPlacementObjectKind.UserSpot, stableType, 1)
            );
            Assert.IsType<ZLinkObjectReserveResult.Reserved>(
                await repository.ReserveAsync(
                    new ZLinkObjectReservationRequest(
                        ZLinkPlacementObjectKind.UserSpot,
                        key,
                        stableType,
                        ReadOnlyMemory<byte>.Empty,
                        new(descriptor.MeshName, descriptor.Rid),
                        descriptor.LifecycleGeneration,
                        owner,
                        ZLinkUserSpotAuthorityPayloadCodec.Encode(
                            new ZLinkUserSpotAuthorityPayload(
                                ZLinkUserSpotAuthorityState.Creating,
                                stableType,
                                spotId,
                                owner.OwnerId,
                                checked((ulong)owner.LeaseGeneration),
                                descriptor.MeshName,
                                descriptor.Rid,
                                descriptor.LifecycleGeneration
                            )
                        ),
                        capacity
                    )
                )
            );
            var authorityKey = ZLinkProviderLocationRepository.AuthorityMetaKey(key);
            var row = Assert.IsType<ZLinkStoreReadResult.Found>(
                await provider.ReadAsync(authorityKey)
            );
            var json = System.Text.Json.Nodes.JsonNode.Parse(row.Value.Bytes.Span)!;
            json["pendingCreation"]!["requestContentReference"] = "unknown-reference";
            Assert.IsType<ZLinkStoreWriteResult.Applied>(
                await provider.WriteAsync(
                    new(
                        [],
                        [
                            new ZLinkStoreMutation.Put(
                                authorityKey,
                                System.Text.Encoding.UTF8.GetBytes(json.ToJsonString()),
                                null
                            ),
                        ]
                    )
                )
            );
            var dataLost = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                operationTarget.CreateAsync(operation, CancellationToken.None).AsTask()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DataLost, dataLost.Kind);
            Assert.Equal(0, ProductionUserSpot.CreateCount);
            return;
        }
        Assert.Empty(
            await provider.ScanAsync(new("creation-request\0", null, 10))
                is ZLinkStoreScanResult.Page p
                ? p.Value.Items
                : []
        );
        ProductionUserSpot.FailNextCreate();
        var failed = await operationTarget.CreateAsync(operation, CancellationToken.None);
        Assert.Equal(RequestResult.InternalError, failed.Result);
        Assert.Equal(Pb.FrameworkErrorCode.SpotCreateFailed, failed.FailureCode);
        Assert.Null(failed.Completion);
        Assert.Equal(1, ProductionUserSpot.CreateCount);
        Assert.IsType<ZLinkCreationTerminalReadResult.Found>(
            await repository.ReadCreationTerminalAsync(new(sourceRid, 1, 0, 1))
        );
        Assert.Equal(failed, await operationTarget.CreateAsync(operation, CancellationToken.None));
        Assert.IsType<ZLinkAuthorityReadResult.Missing>(await repository.ReadAuthorityAsync(key));
        Assert.Empty(
            Assert
                .IsType<ZLinkStoreScanResult.Page>(
                    await provider.ScanAsync(new("creation-request\0", null, 10))
                )
                .Value.Items
        );
    }

    [Fact]
    public async Task RemoteUserSpotCreateAndCloseUseGenerationFencedTerminalOperations()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(StatefulServiceRuntimeTests),
                nameof(RemoteUserSpotCreateAndCloseUseGenerationFencedTerminalOperations)
            )
        )
            return;
        await using var native = Systems.Zlink.Zlink.CreateContext();
        var context = new MeshNodeShutdownSealTests.CanonicalRequestContext(native);
        var time = new ControllableTimeProvider();
        await using var source = new ZLinkManagedMeshNode(
            context,
            "mesh",
            deadlineTimeProvider: time,
            receivePollerFactory: () =>
                new MeshNodeShutdownSealTests.CanonicalRequestPoller(
                    Systems.Zlink.Zlink.CreatePoller()
                )
        );
        source.SetRoutingId(RoutingId.From("user-spot-source"));
        await using var target = NewNode(native, "user-spot-target");
        var suffix = Guid.NewGuid().ToString("N");
        var sourceEndpoint = $"inproc://user-spot-source-{suffix}";
        var targetEndpoint = $"inproc://user-spot-target-{suffix}";
        source.SetBind(sourceEndpoint);
        target.SetBind(targetEndpoint);
        source.ConnectPeer(targetEndpoint, target.RoutingId);
        var operationTarget = new RecordingUserSpotOperationTarget();
        target.SetUserSpotOperationTarget(operationTarget);
        source.Start();
        target.Start();
        await WaitUntilAsync(() =>
            source.Status().AdmittedPeerCount == 1 && target.Status().AdmittedPeerCount == 1
        );

        var sourceGeneration = source.Status().LifecycleGeneration;
        var targetGeneration = target.Status().LifecycleGeneration;
        const string spotId = "remote-created-spot";
        var deadline = checked((ulong)DateTimeOffset.UtcNow.AddSeconds(5).ToUnixTimeMilliseconds());

        Assert.Equal(
            SubmitResult.Ok,
            source.CreateUserSpot(
                target.RoutingId,
                targetGeneration,
                spotId,
                "Sample.RemoteSpot",
                ZLinkEnvelopeCodec.DefaultContentType,
                ReadOnlyMemory<byte>.Empty,
                deadline,
                out var createOperation,
                TimeSpan.FromSeconds(3)
            )
        );
        await WaitUntilAsync(() => source.Status().PendingInfrastructureMessages > 0);
        var createRecords = DrainRecords(source);
        var createCompletion = Assert.Single(
            createRecords.Where(record =>
                record.Kind == MeshRecordKind.Completion && record.OperationId == createOperation
            )
        );
        Assert.Equal(MeshOperationKind.UserSpotCreate, createCompletion.OperationKind);
        Assert.Equal((int)RequestResult.Ok, createCompletion.TerminalResult);
        Assert.Equal(
            new UserSpotCreateCompletion(UserSpotCreateResult.Created, spotId, 101),
            createCompletion.UserSpotCreateCompletion
        );
        Assert.Equal(1, createCompletion.PartCount);
        Assert.Equal(1, operationTarget.CreateCount);
        Assert.Equal(source.RoutingId, operationTarget.LastCreate.SourceNodeRid);
        Assert.Equal(sourceGeneration, operationTarget.LastCreate.SourceNodeGeneration);
        Assert.Equal(target.RoutingId, operationTarget.LastCreate.TargetNodeRid);
        Assert.Equal(targetGeneration, operationTarget.LastCreate.TargetNodeGeneration);

        var closeFence = new UserSpotCloseFence(
            spotId,
            101,
            target.RoutingId,
            targetGeneration,
            73,
            "store-runtime-2"
        );
        Assert.Equal(
            SubmitResult.Ok,
            source.CloseUserSpot(
                target.RoutingId,
                closeFence,
                deadline,
                out var closeOperation,
                TimeSpan.FromSeconds(3)
            )
        );
        await WaitUntilAsync(() => source.Status().PendingInfrastructureMessages > 0);
        var closeRecords = DrainRecords(source);
        var closeCompletion = Assert.Single(
            closeRecords.Where(record =>
                record.Kind == MeshRecordKind.Completion && record.OperationId == closeOperation
            )
        );
        Assert.Equal(MeshOperationKind.UserSpotClose, closeCompletion.OperationKind);
        Assert.Equal((int)RequestResult.Ok, closeCompletion.TerminalResult);
        Assert.Equal(new UserSpotCloseCompletion(true), closeCompletion.UserSpotCloseCompletion);
        Assert.Equal(1, operationTarget.CloseCount);
        Assert.Equal(closeFence, operationTarget.LastClose.Target);

        operationTarget.CloseError = new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.Unavailable,
            "The User Spot is sealed for relocation.",
            ZLinkRetryAdvice.RetryAfterBackoff
        )
        {
            FrameworkFailureCode = (int)Pb.FrameworkErrorCode.SpotMoving,
        };
        Assert.Equal(
            SubmitResult.Ok,
            source.CloseUserSpot(
                target.RoutingId,
                closeFence,
                deadline,
                out var movingOperation,
                TimeSpan.FromSeconds(3)
            )
        );
        await WaitUntilAsync(() => source.Status().PendingInfrastructureMessages > 0);
        var movingRecords = DrainRecords(source);
        var movingCompletion = Assert.Single(
            movingRecords.Where(record =>
                record.Kind == MeshRecordKind.Completion && record.OperationId == movingOperation
            )
        );
        Assert.Equal((int)RequestResult.Conflict, movingCompletion.TerminalResult);
        Assert.Equal((int)Pb.FrameworkErrorCode.SpotMoving, movingCompletion.FailureErrno);
        Assert.Null(movingCompletion.UserSpotCloseCompletion);
        Assert.Equal(2, operationTarget.CloseCount);

        var submittedBeforeStale = context.NativeRequests;
        var staleCompleted = new TaskCompletionSource<MeshReceiveRecord>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        source.SetCompletionHandlerCore(
            (record, parts) =>
            {
                Assert.Empty(parts);
                staleCompleted.TrySetResult(record);
                return true;
            }
        );
        Assert.Equal(
            SubmitResult.Ok,
            source.CloseUserSpot(
                target.RoutingId,
                closeFence with
                {
                    TargetNodeGeneration = targetGeneration == 1UL ? 2UL : 1UL,
                },
                deadline,
                out var staleOperation,
                TimeSpan.FromSeconds(1)
            )
        );
        Assert.NotEqual(default, staleOperation);
        Assert.False(staleCompleted.Task.IsCompleted);
        Assert.Equal(submittedBeforeStale, context.NativeRequests);
        time.AdvanceMonotonic(TimeSpan.FromSeconds(1));
        var staleCompletion = await staleCompleted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(staleOperation, staleCompletion.OperationId);
        Assert.Equal((int)RequestResult.TimedOut, staleCompletion.TerminalResult);
        Assert.Equal(submittedBeforeStale, context.NativeRequests);
        Assert.Equal(2, operationTarget.CloseCount);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RemoteActorCreateUsesNativeRequestReplyTerminal(bool preparationFails)
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = NewNode(context, "actor-create-source");
        await using var target = NewNode(context, "actor-create-target");
        var suffix = Guid.NewGuid().ToString("N");
        var sourceEndpoint = $"inproc://actor-create-source-{suffix}";
        var targetEndpoint = $"inproc://actor-create-target-{suffix}";
        source.SetBind(sourceEndpoint);
        target.SetBind(targetEndpoint);
        source.ConnectPeer(targetEndpoint, target.RoutingId);
        var operationTarget = new RecordingActorCreateOperationTarget("mesh")
        {
            PreparationError = preparationFails
                ? new InvalidOperationException("Actor preparation failed before the callback.")
                : null,
        };
        target.SetActorCreateOperationTarget(operationTarget);
        source.Start();
        target.Start();
        await WaitUntilAsync(() =>
            source.Status().AdmittedPeerCount == 1 && target.Status().AdmittedPeerCount == 1
        );

        var targetGeneration = target.Status().LifecycleGeneration;
        var deadline = checked((ulong)DateTimeOffset.UtcNow.AddSeconds(5).ToUnixTimeMilliseconds());

        Assert.Equal(
            SubmitResult.Ok,
            source.CreateActorRemote(
                target.RoutingId,
                targetGeneration,
                "remote-actor",
                "Sample.RemoteActor",
                ZLinkEnvelopeCodec.DefaultContentType,
                ReadOnlyMemory<byte>.Empty,
                deadline,
                out var operation,
                TimeSpan.FromSeconds(3)
            )
        );

        await WaitUntilAsync(() => operationTarget.CreateCount == 1);
        var (completion, _) = DrainCompletion(source, operation);
        Assert.Equal(MeshOperationKind.ActorCreate, completion.OperationKind);
        if (preparationFails)
        {
            Assert.Equal((int)RequestResult.InternalError, completion.TerminalResult);
            Assert.Equal((int)Pb.FrameworkErrorCode.RequestFailed, completion.FailureErrno);
            Assert.Null(completion.ActorCreateCompletion);
            return;
        }
        Assert.Equal((int)RequestResult.Ok, completion.TerminalResult);
        Assert.Equal(
            new ActorCreateCompletion(
                ActorCreateResult.Created,
                new ActorRef("remote-actor", 71, "mesh", target.RoutingId)
            ),
            completion.ActorCreateCompletion
        );
        Assert.Equal(1, operationTarget.CreateCount);
        Assert.Equal(source.RoutingId, operationTarget.LastOperation.SourceNodeRid);
        Assert.Equal(target.RoutingId, operationTarget.LastOperation.TargetNodeRid);
        Assert.Equal(targetGeneration, operationTarget.LastOperation.TargetNodeGeneration);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Unadmitted_records_are_silently_discarded_before_validation(
        bool infrastructure
    )
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = NewNode(context, "unadmitted-record-node");
        await using var peer = context.CreateRouterSocket();
        using var completions = new TestCompletionPollerDriver(peer);
        await using var monitor = node.OpenMonitor();
        var suffix = Guid.NewGuid().ToString("N");
        var nodeEndpoint = $"inproc://unadmitted-node-{suffix}";
        var peerEndpoint = $"inproc://unadmitted-peer-{suffix}";
        var peerRid = RoutingId.From($"unadmitted-peer-{suffix}");
        peer.SetRoutingId(peerRid);
        peer.Bind(peerEndpoint);
        node.SetBind(nodeEndpoint);
        node.ConnectPeer(peerEndpoint, peerRid);
        node.Start();
        using (var hello = await ReceiveRouterEnvelopeAsync(peer)) { }

        var unadmittedRecord = infrastructure
            ? ZLinkServiceWireCodec.EncodeRouteAdmission(
                WireCommand.Update,
                "mesh",
                peerEndpoint,
                lifecycleGeneration: 1,
                descriptorRevision: 1,
                new Dictionary<string, uint>(StringComparer.Ordinal),
                objectRole: (byte)ZLinkMeshNodeObjectRole.Server
            )
            // Protobuf field 21 with an empty SpotSend body.
            : Convert.FromHexString("AA0100");
        using var record = ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, unadmittedRecord);
        await peer.Send(node.RoutingId).Message(record).Async(CancellationToken.None).Admitted;

        // Admission is an ordered barrier after the unadmitted record. The
        // application header above is deliberately incomplete: admission must
        // fence it before application validation can report a protocol error.
        using var admit = ZLinkRecordCodec.Encode(
            ZLinkRecordKind.Service,
            ZLinkServiceWireCodec.EncodeRouteAdmission(
                WireCommand.Admit,
                "mesh",
                peerEndpoint,
                lifecycleGeneration: 1,
                descriptorRevision: 1,
                new Dictionary<string, uint>(StringComparer.Ordinal),
                objectRole: (byte)ZLinkMeshNodeObjectRole.Server
            )
        );
        await peer.Send(node.RoutingId).Message(admit).Async(CancellationToken.None).Admitted;
        await WaitUntilAsync(() => node.Status().AdmittedPeerCount == 1);
        Assert.Equal(0UL, monitor.Status().ProtocolErrors);
        Assert.Equal(0UL, node.Status().PendingApplicationMessages);

        using var invalidAdmittedRecord = ZLinkRecordCodec.Encode(
            ZLinkRecordKind.Service,
            infrastructure
                ? ZLinkServiceWireCodec.EncodeRouteAdmission(
                    WireCommand.Update,
                    "mesh",
                    peerEndpoint,
                    lifecycleGeneration: 2,
                    descriptorRevision: 1,
                    new Dictionary<string, uint>(StringComparer.Ordinal),
                    objectRole: (byte)ZLinkMeshNodeObjectRole.Server
                )
                : unadmittedRecord
        );
        await peer.Send(node.RoutingId)
            .Message(invalidAdmittedRecord)
            .Async(CancellationToken.None)
            .Admitted;
        await WaitUntilAsync(() => monitor.Status().ProtocolErrors != 0);
    }

    [Fact]
    public async Task RawReplyCannotCompleteNativeInfrastructureRequests()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = NewNode(context, "raw-reply-source");
        await using var target = context.CreateRouterSocket();
        await using var monitor = source.OpenMonitor();
        var targetRid = await ConnectRawReplyTargetAsync(source, target);

        var deadline = checked((ulong)DateTimeOffset.UtcNow.AddSeconds(5).ToUnixTimeMilliseconds());

        Assert.Equal(
            SubmitResult.Ok,
            source.CreateUserSpot(
                targetRid,
                1,
                "raw-reply-spot",
                "Sample.RawReplySpot",
                ZLinkEnvelopeCodec.DefaultContentType,
                ReadOnlyMemory<byte>.Empty,
                deadline,
                out var createOperation,
                TimeSpan.FromSeconds(3)
            )
        );
        var create = await RejectRawReplyThenReceiveNativeTerminalAsync(
            source,
            target,
            monitor,
            createOperation,
            ZLinkServiceWireCodec.EncodeUserSpotCreateReply(
                createOperation.Low,
                RequestResult.Ok,
                Pb.FrameworkErrorCode.Unspecified,
                new UserSpotCreateCompletion(UserSpotCreateResult.Created, "raw-reply-spot", 17)
            )
        );
        Assert.Equal(MeshOperationKind.UserSpotCreate, create.OperationKind);
        Assert.Equal((int)RequestResult.Ok, create.TerminalResult);

        var closeFence = new UserSpotCloseFence(
            "raw-reply-spot",
            17,
            targetRid,
            1,
            19,
            "raw-reply-close-store"
        );
        Assert.Equal(
            SubmitResult.Ok,
            source.CloseUserSpot(
                targetRid,
                closeFence,
                deadline,
                out var closeOperation,
                TimeSpan.FromSeconds(3)
            )
        );
        var close = await RejectRawReplyThenReceiveNativeTerminalAsync(
            source,
            target,
            monitor,
            closeOperation,
            ZLinkServiceWireCodec.EncodeUserSpotCloseReply(
                closeOperation.Low,
                RequestResult.Ok,
                Pb.FrameworkErrorCode.Unspecified,
                new UserSpotCloseCompletion(true)
            )
        );
        Assert.Equal(MeshOperationKind.UserSpotClose, close.OperationKind);
        Assert.Equal((int)RequestResult.Ok, close.TerminalResult);

        Assert.Equal(
            SubmitResult.Ok,
            source.CreateActorRemote(
                targetRid,
                1,
                "raw-reply-actor",
                "Sample.RawReplyActor",
                ZLinkEnvelopeCodec.DefaultContentType,
                ReadOnlyMemory<byte>.Empty,
                deadline,
                out var actorCreateOperation,
                TimeSpan.FromSeconds(3)
            )
        );
        var actorCreate = await RejectRawReplyThenReceiveNativeTerminalAsync(
            source,
            target,
            monitor,
            actorCreateOperation,
            ZLinkServiceWireCodec.EncodeActorCreateReply(
                actorCreateOperation.Low,
                RequestResult.Ok,
                Pb.FrameworkErrorCode.Unspecified,
                new ActorCreateCompletion(
                    ActorCreateResult.Created,
                    new ActorRef("raw-reply-actor", 17, "mesh", targetRid)
                )
            )
        );
        Assert.Equal(MeshOperationKind.ActorCreate, actorCreate.OperationKind);
        Assert.Equal((int)RequestResult.Ok, actorCreate.TerminalResult);
        using var first = Message.From([1, 2]);
        Assert.Equal(
            SubmitResult.Ok,
            source.ActivateInstanceSpot(
                new InstanceSpotActivationTarget(
                    "mesh",
                    targetRid,
                    1,
                    "raw-cold",
                    "sample",
                    "descriptor"
                ),
                "caller",
                [first],
                true,
                out var coldOperation,
                checked((ulong)DateTimeOffset.UtcNow.AddSeconds(5).ToUnixTimeMilliseconds()),
                TimeSpan.FromSeconds(3)
            )
        );
        var coldPayload = ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload(
            new ReadOnlyMemory<byte>[] { new byte[] { 9 } }
        );
        var cold = await RejectRawReplyThenReceiveNativeTerminalAsync(
            source,
            target,
            monitor,
            coldOperation,
            ZLinkServiceWireCodec.EncodeInstanceSpotReply(
                coldOperation.Low,
                RequestResult.Ok,
                0,
                coldPayload.Length
            ),
            coldPayload,
            ZLinkServiceWireCodec.EncodeInstanceSpotReply(
                coldOperation.Low,
                RequestResult.ProtocolError,
                (uint)Pb.FrameworkErrorCode.RequestProtocolError,
                null
            )
        );
        Assert.Equal(MeshOperationKind.InstanceSpotRequest, cold.OperationKind);
        Assert.Equal((int)RequestResult.Ok, cold.TerminalResult);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task BoundSessionCloseReply_RejectsApplicationPayload(bool hasPayload)
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = NewNode(context, "close-reply-source");
        await using var target = context.CreateRouterSocket();
        var targetRid = await ConnectRawReplyTargetAsync(source, target);
        var request = new Pb.BoundSessionClose
        {
            Correlation = 41,
            ActorId = "close-reply-actor",
            ActorObjectGeneration = 1,
            Session = ZLinkServiceWireCodec.ToWireRetiredSessionFence(
                targetRid,
                1,
                "close-reply-owner",
                1,
                RoutingId.From("close-reply-session"),
                1
            ),
        };
        var completion = source
            .CloseBoundSessionAsync(request, TimeSpan.FromSeconds(5), CancellationToken.None)
            .AsTask();

        using var received = await ReceiveRouterRequestAsync(target);
        Assert.True(
            ZLinkServiceWireCodec.TryDecodeServiceRecord(
                RawMeshPeerAdmission.ServiceHead(received.Parts),
                out var wire,
                out _
            )
        );
        Assert.Equal(request, wire.BoundSessionClose);
        using var terminal = Message.From(
            ZLinkServiceWireCodec.EncodeBoundSessionTerminal(
                request.Correlation,
                RequestResult.Ok,
                0,
                new() { OtherwiseCase = new() },
                Pb.MeshOperationKind.StreamClose
            )
        );

        if (hasPayload)
        {
            using var payload = Message.From(
                ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload(
                    new ReadOnlyMemory<byte>[] { new byte[] { 9 } }
                )
            );
            using var record = ZLinkRecordCodec.Encode(
                ZLinkRecordKind.Service,
                terminal.AsReadOnlySpan(),
                payload.AsReadOnlySpan()
            );
            received.Reply().Message(record).Submit();
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() => completion);
            Assert.Equal(ZLinkFrameworkErrorKind.ProtocolError, error.Kind);
        }
        else
        {
            using var record = ZLinkRecordCodec.Encode(
                ZLinkRecordKind.Service,
                terminal.AsReadOnlySpan()
            );
            received.Reply().Message(record).Submit();
            await completion;
        }
    }

    [Fact]
    public async Task RelocationReplyRelayCompletesOnTheRequesterNodeAndValidatesItsAck()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = NewNode(context, "relay-local");
        node.SetBind($"inproc://relay-local-{Guid.NewGuid():N}");
        var source = new ZLinkServiceWireCodec.RequestSourceFence(
            "request-owner",
            17,
            node.RoutingId,
            node.Status().LifecycleGeneration
        );
        var target = new RecordingReplyRelayTarget(
            source,
            dropFirstAcknowledgement: false,
            corruptSecondSource: true
        );
        node.SetRelocationReplyRelayTarget(target);
        node.Start();
        var relay = new ZLinkServiceWireCodec.ReplyRelayRecord(
            new MeshOperationId(21, 22),
            23,
            new ZLinkServiceWireCodec.RelocationWireId(24, 25),
            node.Status().LifecycleGeneration,
            new ZLinkServiceWireCodec.RelocationCoordinatorFence(
                "request-owner",
                17,
                node.RoutingId,
                node.Status().LifecycleGeneration,
                "store-27"
            ),
            28,
            29,
            0,
            Pb.FrameworkErrorCode.Unspecified
        );
        using var payload = Message.From(new byte[] { 7, 8, 9 });
        var ack = await node.RelayRelocationReplyAsync(
            node.RoutingId,
            relay,
            source,
            [payload],
            TimeSpan.FromSeconds(3),
            CancellationToken.None
        );
        Assert.Equal(source, ack.RequestSource);
        Assert.Equal(relay.OperationId, ack.OperationId);
        Assert.Equal(1, target.InvocationCount);
        Assert.Equal(new byte[] { 7, 8, 9 }, payload.ToArray());
        await Assert.ThrowsAsync<TimeoutException>(async () =>
            await node.RelayRelocationReplyAsync(
                node.RoutingId,
                relay,
                source,
                [payload],
                TimeSpan.FromMilliseconds(50),
                CancellationToken.None
            )
        );
        Assert.Equal(2, target.InvocationCount);
        Assert.Equal(new byte[] { 7, 8, 9 }, payload.ToArray());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Reconnect_replays_unacknowledged_reply_before_the_next_record(bool close)
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = NewNode(context, "relay-source");
        await using var target = NewNode(context, "relay-target");
        var suffix = Guid.NewGuid().ToString("N");
        var sourceEndpoint = $"inproc://relay-source-{suffix}";
        var targetEndpoint = $"inproc://relay-target-{suffix}";
        source.SetBind(sourceEndpoint);
        target.SetBind(targetEndpoint);
        source.ConnectPeer(targetEndpoint, target.RoutingId);
        target.ConnectPeer(sourceEndpoint, source.RoutingId);
        var requestSource = new ZLinkServiceWireCodec.RequestSourceFence(
            "request-owner",
            17,
            target.RoutingId,
            target.Status().LifecycleGeneration
        );
        target.SetLocalRequestSourceFence(requestSource);
        var operation = target.AllocateOperationId();
        var frames = new List<byte[]>();
        using var lifetime = new CancellationTokenSource();
        target.RegisterBoundRequest(
            new Pb.ActorRequest
            {
                Operation = new() { High = operation.High, Low = operation.Low },
                BoundSessionTail = new() { SourceBindingGeneration = 5, SourceSessionSequence = 3 },
            },
            (frame, failure) =>
            {
                Assert.Null(failure);
                frames.Add(Assert.IsType<byte[]>(frame));
                return ValueTask.CompletedTask;
            },
            lifetime.Token
        );
        var receiver = new DropFirstRelayAck(
            new ZLinkRelocationReplyTarget(
                (record, parts) => target.TryCompleteRelocationReply(record, parts, requestSource)
            )
        );
        target.SetRelocationReplyRelayTarget(receiver);
        var pushed = new TaskCompletionSource<int>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        target.SetBoundSessionSendHandler(
            (_, _, _) =>
            {
                pushed.TrySetResult(receiver.InvocationCount);
                return ValueTask.CompletedTask;
            }
        );
        target.SetBoundSessionCloseHandler(
            (_, _) =>
            {
                pushed.TrySetResult(receiver.InvocationCount);
                return ValueTask.CompletedTask;
            }
        );
        source.Start();
        target.Start();
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var token = deadline.Token;
        async Task ReadyAsync()
        {
            while (source.Status().AdmittedPeerCount != 1 || target.Status().AdmittedPeerCount != 1)
            {
                token.ThrowIfCancellationRequested();
                await Task.Yield();
            }
        }

        await ReadyAsync();
        var relay = new ZLinkServiceWireCodec.ReplyRelayRecord(
            operation,
            operation.Low,
            new ZLinkServiceWireCodec.RelocationWireId(24, 25),
            source.Status().LifecycleGeneration,
            new ZLinkServiceWireCodec.RelocationCoordinatorFence(
                "coordinator",
                26,
                source.RoutingId,
                source.Status().LifecycleGeneration,
                "store-27"
            ),
            28,
            29,
            (uint)RequestResult.Ok,
            Pb.FrameworkErrorCode.Unspecified
        );
        using var row = new ZLinkManagedMeshNode.BindingRelay(
            new ZLinkManagedMeshNode.BoundSessionOrderKey(
                "actor",
                target.RoutingId,
                RoutingId.From("session"),
                5
            )
        );
        using var part = Message.From(new byte[] { 7, 8, 9 });
        var delivery = source
            .RelayRelocationReplyAsync(
                target.RoutingId,
                relay,
                requestSource,
                [part],
                TimeSpan.FromSeconds(10),
                token,
                row
            )
            .AsTask();
        await row.Submitted.Task.WaitAsync(token);
        await receiver.Dropped.Task.WaitAsync(token);
        Assert.Equal(new byte[] { 7, 8, 9 }, Assert.Single(frames));
        Assert.False(delivery.IsCompleted);

        var barrier = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var head = source.ScheduleBindingSubmissionAsync(
            row.Binding,
            ct => new ValueTask(barrier.Task.WaitAsync(ct)),
            token
        );
        var send = BoundSessionSendFixture.Record(
            "actor",
            1,
            source.RoutingId,
            source.Status().LifecycleGeneration,
            41,
            51,
            5
        );
        Task PushAsync() =>
            source
                .SendBoundSessionDirectAsync(
                    target.RoutingId,
                    send,
                    [42],
                    token,
                    RoutingId.From("session")
                )
                .AsTask();
        var request = new Pb.BoundSessionClose
        {
            Correlation = 41,
            ActorId = "actor",
            ActorObjectGeneration = 1,
            Session = ZLinkServiceWireCodec.ToWireRetiredSessionFence(
                target.RoutingId,
                target.Status().LifecycleGeneration,
                "request-owner",
                17,
                RoutingId.From("session"),
                5
            ),
        };
        Task CloseAsync() =>
            source.CloseBoundSessionAsync(request, TimeSpan.FromSeconds(5), token).AsTask();
        var completions = 0;
        try
        {
            var previous = PushAsync();
            var closing = CloseAsync();
            var terminal = new TaskCompletionSource<IReadOnlyList<Message>>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            Assert.Equal(
                SubmitResult.Ok,
                source.SubmitBoundReply(
                    target.RoutingId,
                    target.Status().LifecycleGeneration,
                    "actor",
                    new(71, 72),
                    new Pb.BoundSessionTail
                    {
                        SourceSessionRid = ByteString.CopyFrom("session"u8.ToArray()),
                        SourceBindingGeneration = 5,
                        SourceSessionSequence = 3,
                    },
                    () => [5],
                    parts =>
                    {
                        Interlocked.Increment(ref completions);
                        terminal.TrySetResult(parts);
                        return SubmitResult.Ok;
                    },
                    token
                )
            );
            await source.ScheduleBindingSubmissionAsync(
                new ZLinkManagedMeshNode.BoundSessionOrderKey(
                    "actor",
                    target.RoutingId,
                    RoutingId.From("session"),
                    6
                ),
                _ => ValueTask.CompletedTask,
                token
            );
            Assert.False(previous.IsCompleted);
            Assert.False(closing.IsCompleted);
            Assert.False(terminal.Task.IsCompleted);
            source.DisconnectPeer(target.RoutingId);
            target.DisconnectPeer(source.RoutingId);
            var parts = await terminal.Task.WaitAsync(token);
            Assert.Empty(parts);
            var (result, code) = ZLinkManagedMeshNode.ResolveReplyTerminal(
                parts,
                RequestResult.Ok,
                0
            );
            var error = ZLinkRequestFailureMapper.CreateCompletionException(
                result,
                (int)code,
                "Bound Actor request"
            );
            Assert.Equal(
                ZLinkFrameworkErrorKind.Unavailable,
                Assert.IsType<ZLinkFrameworkException>(error).Kind
            );
            foreach (var submission in new[] { previous, closing })
            {
                var failure = await Assert.ThrowsAsync<ZlinkSubmitException>(() =>
                    submission.WaitAsync(token)
                );
                Assert.Equal(ZlinkSubmitException.ErrorCode.NotConnected, failure.Result);
            }
            Assert.False(token.IsCancellationRequested);
            Assert.False(head.IsCompleted);
            Assert.False(pushed.Task.IsCompleted);
        }
        finally
        {
            barrier.TrySetResult();
        }
        await head.WaitAsync(token);
        source.ConnectPeer(targetEndpoint, target.RoutingId);
        target.ConnectPeer(sourceEndpoint, source.RoutingId);
        await ReadyAsync();
        // The cancelled submissions must yield the same binding to the replay and its successor.
        await (close ? CloseAsync() : PushAsync()).WaitAsync(token);
        Assert.Equal(2, await pushed.Task.WaitAsync(token));
        Assert.Equal(1, Volatile.Read(ref completions));
        Assert.Equal(requestSource, (await delivery.WaitAsync(token)).RequestSource);
        Assert.Equal(new byte[] { 7, 8, 9 }, Assert.Single(frames));
    }

    private sealed class DropFirstRelayAck(IRelocationReplyRelayTarget inner)
        : IRelocationReplyRelayTarget
    {
        private int _calls;
        internal int InvocationCount => Volatile.Read(ref _calls);
        internal TaskCompletionSource Dropped { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async ValueTask<ZLinkServiceWireCodec.ReplyRelayAckRecord?> RelayAsync(
            ZLinkServiceWireCodec.ReplyRelayRecord relay,
            RoutingId sourceNodeRid,
            ulong sourceNodeGeneration,
            IReadOnlyList<Message> payload,
            CancellationToken cancellationToken
        )
        {
            var call = Interlocked.Increment(ref _calls);
            var ack = await inner.RelayAsync(
                relay,
                sourceNodeRid,
                sourceNodeGeneration,
                payload,
                cancellationToken
            );
            if (call != 1)
                return ack;
            Assert.NotNull(ack);
            Dropped.SetResult();
            return null;
        }
    }

    [Fact]
    public async Task RelocationReplyRelayUsesRawCommandsAndRetriesAfterAckLoss()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = NewNode(context, "relay-source");
        await using var target = NewNode(context, "relay-target");
        var suffix = Guid.NewGuid().ToString("N");
        var sourceEndpoint = $"inproc://relay-source-{suffix}";
        var targetEndpoint = $"inproc://relay-target-{suffix}";
        source.SetBind(sourceEndpoint);
        target.SetBind(targetEndpoint);
        source.ConnectPeer(targetEndpoint, target.RoutingId);
        target.ConnectPeer(sourceEndpoint, source.RoutingId);
        var requestSource = new ZLinkServiceWireCodec.RequestSourceFence(
            "request-owner",
            17,
            target.RoutingId,
            target.Status().LifecycleGeneration
        );
        var relayTarget = new RecordingReplyRelayTarget(
            requestSource,
            dropFirstAcknowledgement: true,
            corruptSecondSource: true,
            corruptThirdReplyRoute: true
        );
        target.SetRelocationReplyRelayTarget(relayTarget);
        source.Start();
        target.Start();
        await WaitUntilAsync(() =>
            source.Status().AdmittedPeerCount == 1 && target.Status().AdmittedPeerCount == 1
        );

        var relay = new ZLinkServiceWireCodec.ReplyRelayRecord(
            new MeshOperationId(21, 22),
            23,
            new ZLinkServiceWireCodec.RelocationWireId(24, 25),
            source.Status().LifecycleGeneration,
            new ZLinkServiceWireCodec.RelocationCoordinatorFence(
                "coordinator",
                26,
                source.RoutingId,
                source.Status().LifecycleGeneration,
                "store-27"
            ),
            28,
            29,
            0,
            Pb.FrameworkErrorCode.Unspecified
        );
        var payload = new[] { Message.From(new byte[] { 7, 8, 9 }) };
        try
        {
            await Assert.ThrowsAsync<TimeoutException>(async () =>
                await source.RelayRelocationReplyAsync(
                    target.RoutingId,
                    relay,
                    requestSource,
                    payload,
                    TimeSpan.FromMilliseconds(50),
                    CancellationToken.None
                )
            );
            await Assert.ThrowsAsync<TimeoutException>(async () =>
                await source.RelayRelocationReplyAsync(
                    target.RoutingId,
                    relay,
                    requestSource,
                    payload,
                    TimeSpan.FromMilliseconds(50),
                    CancellationToken.None
                )
            );
            await Assert.ThrowsAsync<TimeoutException>(async () =>
                await source.RelayRelocationReplyAsync(
                    target.RoutingId,
                    relay,
                    requestSource,
                    payload,
                    TimeSpan.FromMilliseconds(50),
                    CancellationToken.None
                )
            );
            var ack = await source.RelayRelocationReplyAsync(
                target.RoutingId,
                relay,
                requestSource,
                payload,
                TimeSpan.FromSeconds(3),
                CancellationToken.None
            );

            Assert.Equal((byte)2, ack.Status);
            Assert.Equal(requestSource, ack.RequestSource);
            Assert.Equal(4, relayTarget.InvocationCount);
            Assert.All(relayTarget.Payloads, bytes => Assert.Equal(new byte[] { 7, 8, 9 }, bytes));
            await Assert.ThrowsAsync<ArgumentException>(async () =>
                await source.RelayRelocationReplyAsync(
                    target.RoutingId,
                    relay with
                    {
                        TerminalResult = 105,
                        FailureCode = Pb.FrameworkErrorCode.RequestFailed,
                    },
                    requestSource,
                    payload,
                    TimeSpan.FromSeconds(1),
                    CancellationToken.None
                )
            );
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(payload);
        }
    }

    [Fact]
    public void RelocationReplyPendingKeysSeparateTheSameOperationAcrossSources()
    {
        var sourceA = RoutingId.From("relay-source-a");
        var sourceB = RoutingId.From("relay-source-b");
        var relay = new ZLinkServiceWireCodec.ReplyRelayRecord(
            new MeshOperationId(41, 42),
            43,
            new ZLinkServiceWireCodec.RelocationWireId(44, 45),
            46,
            new ZLinkServiceWireCodec.RelocationCoordinatorFence(
                "coordinator",
                47,
                RoutingId.From("relay-target"),
                48,
                "store-49"
            ),
            48,
            49,
            0,
            Pb.FrameworkErrorCode.Unspecified
        );
        var keyA = ZLinkManagedMeshNode.PendingReplyRelayKey.Create(sourceA, relay);
        var keyB = ZLinkManagedMeshNode.PendingReplyRelayKey.Create(sourceB, relay);

        Assert.NotEqual(keyA, keyB);
        Assert.Equal(
            keyA,
            ZLinkManagedMeshNode.PendingReplyRelayKey.Create(
                sourceA,
                new ZLinkServiceWireCodec.ReplyRelayAckRecord(
                    relay.RelocationId,
                    relay.Coordinator,
                    relay.OperationId,
                    relay.ReplyRouteId,
                    new ZLinkServiceWireCodec.RequestSourceFence("owner-a", 50, sourceA, 51),
                    1
                )
            )
        );
        Assert.NotEqual(
            keyA,
            ZLinkManagedMeshNode.PendingReplyRelayKey.Create(
                sourceA,
                new ZLinkServiceWireCodec.ReplyRelayAckRecord(
                    relay.RelocationId,
                    relay.Coordinator,
                    relay.OperationId,
                    relay.ReplyRouteId + 1,
                    new ZLinkServiceWireCodec.RequestSourceFence("owner-a", 50, sourceA, 51),
                    1
                )
            )
        );
        var exactSource = new ZLinkServiceWireCodec.RequestSourceFence("owner-a", 50, sourceA, 51);
        Assert.True(
            ZLinkManagedMeshNode.IsExactReplyRelayAckSource(sourceA, 51, exactSource, exactSource)
        );
        Assert.False(
            ZLinkManagedMeshNode.IsExactReplyRelayAckSource(
                sourceA,
                51,
                exactSource,
                exactSource with
                {
                    OwnerId = "owner-b",
                }
            )
        );
        Assert.False(
            ZLinkManagedMeshNode.IsExactReplyRelayAckSource(
                sourceA,
                51,
                exactSource,
                exactSource with
                {
                    LeaseGeneration = 52,
                }
            )
        );
        Assert.False(
            ZLinkManagedMeshNode.IsExactReplyRelayAckSource(
                sourceA,
                51,
                exactSource,
                exactSource with
                {
                    NodeRid = sourceB,
                }
            )
        );
        Assert.False(
            ZLinkManagedMeshNode.IsExactReplyRelayAckSource(
                sourceA,
                51,
                exactSource,
                exactSource with
                {
                    NodeGeneration = 52,
                }
            )
        );
        Assert.True(ZLinkManagedMeshNode.IsReplyRelayPayloadAllowed(0, 1));
        Assert.True(ZLinkManagedMeshNode.IsReplyRelayPayloadAllowed(105, 0));
        Assert.False(ZLinkManagedMeshNode.IsReplyRelayPayloadAllowed(105, 1));
        Assert.False(ZLinkManagedMeshNode.IsReplyRelayPayloadAllowed(0, 2));
    }

    [Fact]
    public async Task SameTargetColdIngressEntersActivationInArrivalOrder()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = NewNode(context, "fifo-source");
        await using var target = NewNode(context, "fifo-target");
        var suffix = Guid.NewGuid().ToString("N");
        source.SetBind($"inproc://fifo-source-{suffix}");
        var endpoint = $"inproc://fifo-target-{suffix}";
        target.SetBind(endpoint);
        source.ConnectPeer(endpoint, target.RoutingId);
        var activationTarget = new OrderedInstanceSpotActivationTarget();
        target.SetInstanceSpotActivationTarget(activationTarget);
        source.Start();
        target.Start();
        await WaitUntilAsync(() =>
            source.Status().AdmittedPeerCount == 1 && target.Status().AdmittedPeerCount == 1
        );
        try
        {
            var activation = new InstanceSpotActivationTarget(
                "objects",
                target.RoutingId,
                target.Status().LifecycleGeneration,
                "cold-instance",
                "Sample.InstanceSpot",
                "descriptor-1"
            );
            for (byte operation = 1; operation <= 3; operation++)
            {
                using var message = Message.From([operation]);
                Assert.Equal(
                    SubmitResult.Ok,
                    source.ActivateInstanceSpot(
                        activation,
                        "caller",
                        [message],
                        request: false,
                        out _,
                        checked(
                            (ulong)DateTimeOffset.UtcNow.AddSeconds(5).ToUnixTimeMilliseconds()
                        ),
                        TimeSpan.FromSeconds(3)
                    )
                );
            }
            await WaitUntilAsync(() => activationTarget.Arrivals.Count == 3);
            Assert.Equal(new byte[] { 1, 2, 3 }, activationTarget.Arrivals.ToArray());
        }
        finally
        {
            activationTarget.Complete();
        }
    }

    [Fact]
    public async Task RemoteInstanceSpotColdActivationDispatchesFirstMessageThroughCommand39()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = NewNode(context, "instance-source");
        await using var target = NewNode(context, "instance-target");
        var suffix = Guid.NewGuid().ToString("N");
        var sourceEndpoint = $"inproc://instance-source-{suffix}";
        var targetEndpoint = $"inproc://instance-target-{suffix}";
        source.SetBind(sourceEndpoint);
        target.SetBind(targetEndpoint);
        source.ConnectPeer(targetEndpoint, target.RoutingId);
        var activationTarget = new RecordingInstanceSpotActivationTarget();
        target.SetInstanceSpotActivationTarget(activationTarget);
        source.Start();
        target.Start();
        await WaitUntilAsync(() =>
            source.Status().AdmittedPeerCount == 1 && target.Status().AdmittedPeerCount == 1
        );

        var metadata = new Pb.MetadataFrame
        {
            Items =
            {
                new Pb.MetadataEntry { Key = "test", Value = "9-8" },
            },
        };
        using var firstMessage = Message.From([1, 2, 3]);
        var activation = new InstanceSpotActivationTarget(
            "objects",
            target.RoutingId,
            target.Status().LifecycleGeneration,
            "cold-instance",
            "Sample.InstanceSpot",
            "descriptor-1"
        );
        var deadline = checked((ulong)DateTimeOffset.UtcNow.AddSeconds(5).ToUnixTimeMilliseconds());

        Assert.Equal(
            SubmitResult.Ok,
            source.ActivateInstanceSpot(
                activation,
                "caller-spot",
                [firstMessage],
                request: true,
                out var operationId,
                deadline,
                TimeSpan.FromSeconds(3),
                metadata: metadata
            )
        );

        await WaitUntilAsync(() => source.Status().PendingInfrastructureMessages > 0);
        var completion = DrainCompletion(source, operationId);
        try
        {
            Assert.Equal(MeshOperationKind.InstanceSpotRequest, completion.Record.OperationKind);
            Assert.Equal((int)RequestResult.Ok, completion.Record.TerminalResult);
            Assert.Equal([7, 6], completion.Parts.Single().ToArray());
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(completion.Parts);
        }

        Assert.Equal(1, activationTarget.Count);
        Assert.Equal(activation, activationTarget.LastOperation.Target);
        Assert.Equal(operationId, activationTarget.LastOperation.OperationId);
        Assert.Equal(operationId.Low, activationTarget.LastOperation.ReplyRouteId);
        Assert.Equal(source.RoutingId, activationTarget.LastOperation.SourceNodeRid);
        Assert.Equal(metadata, activationTarget.LastMetadata);
        Assert.Equal([1, 2, 3], activationTarget.LastPayload.Single().ToArray());
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public async Task InstanceSpotIngressAcceptsCanonicalApplicationPayload(
        bool durablePayload,
        bool sendOnRequest
    )
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        var sourceContext = DispatchProxy.Create<IContext, CapturingRouterContext>();
        var capture = (CapturingRouterContext)(object)sourceContext;
        capture.Inner = context;
        await using var source = NewNode(sourceContext, "canonical-instance-source");
        await using var target = NewNode(context, "canonical-instance-target");
        var endpoint = $"inproc://canonical-instance-{Guid.NewGuid():N}";
        target.SetBind(endpoint);
        source.ConnectPeer(endpoint, target.RoutingId);
        var recorder = new RecordingInstanceSpotActivationTarget();
        target.SetInstanceSpotActivationTarget(recorder);
        source.Start();
        target.Start();
        await WaitUntilAsync(() =>
            source.Status().AdmittedPeerCount == 1 && target.Status().AdmittedPeerCount == 1
        );
        var socket = Assert.IsAssignableFrom<IRouterSocket>(capture.Router);
        var operation = new InstanceSpotActivationOperation(
            new InstanceSpotActivationTarget(
                "objects",
                target.RoutingId,
                target.Status().LifecycleGeneration,
                "canonical-instance",
                "Sample.InstanceSpot",
                "descriptor-1"
            ),
            source.RoutingId,
            source.Status().LifecycleGeneration,
            "caller-spot",
            new MeshOperationId(1575, 3),
            false,
            0,
            checked((ulong)DateTimeOffset.UtcNow.AddSeconds(5).ToUnixTimeMilliseconds())
        );
        var application = ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload(
            new ReadOnlyMemory<byte>[] { new byte[] { 1, 2, 3 } }
        );
        if (sendOnRequest)
        {
            await using var monitor = target.OpenMonitor();
            var protocolErrors = monitor.Status().ProtocolErrors;
            using var head = Message.From(
                ZLinkServiceWireCodec.EncodeInstanceSpotActivation(
                    operation,
                    default,
                    application.Length
                )
            );
            using var record = ZLinkRecordCodec.Encode(
                ZLinkRecordKind.Service,
                head.AsReadOnlySpan(),
                application
            );
            var submitted = socket
                .Request(target.RoutingId)
                .Message(record)
                .Timeout(TimeSpan.FromMilliseconds(500))
                .Async();
            await submitted.Admitted;
            await WaitUntilAsync(() => monitor.Status().ProtocolErrors > protocolErrors);
            Assert.Equal(0, recorder.Count);
            var terminal = await Assert.ThrowsAsync<ZlinkRequestException>(() => submitted.Reply);
            Assert.Equal(ZlinkRequestException.ErrorCode.TimedOut, terminal.Result);
            return;
        }
        if (durablePayload)
        {
            operation = operation with
            {
                IsRequest = true,
                ReplyRouteId = operation.OperationId.Low,
            };
            application = ZLinkServiceDurableEnvelope.Encode(
                ServiceWireValidator.DURABLE.InstanceActivationRecoveryV2,
                new Pb.InstanceActivationRecoveryV2 { TargetSpotId = operation.Target.TargetSpotId }
            );
            using var head = Message.From(
                ZLinkServiceWireCodec.EncodeInstanceSpotActivation(
                    operation,
                    default,
                    application.Length
                )
            );
            using var record = ZLinkRecordCodec.Encode(
                ZLinkRecordKind.Service,
                head.AsReadOnlySpan(),
                application
            );
            var reply = await socket
                .Request(target.RoutingId)
                .Message(record)
                .Timeout(TimeSpan.FromSeconds(5))
                .Async()
                .Reply;
            try
            {
                Assert.Single(reply);
                Assert.True(
                    ZLinkServiceWireCodec.TryDecodeInstanceSpotReply(reply, out var terminal)
                );
                Assert.Equal((int)RequestResult.ProtocolError, terminal.TerminalResult);
                Assert.Equal(
                    (uint)Pb.FrameworkErrorCode.RequestProtocolError,
                    terminal.FailureCode
                );
                Assert.Equal(0, recorder.Count);
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(reply);
            }
            return;
        }
        using var activationHeader = Message.From(
            ZLinkServiceWireCodec.EncodeInstanceSpotActivation(
                operation,
                default,
                application.Length
            )
        );
        using var activationRecord = ZLinkRecordCodec.Encode(
            ZLinkRecordKind.Service,
            activationHeader.AsReadOnlySpan(),
            application
        );
        var submission = socket.Send(target.RoutingId).Message(activationRecord).Async();
        Assert.Equal(SubmitResult.Ok, submission.Result);
        await submission.EnsureAcceptedAsync();
        await WaitUntilAsync(() => recorder.Count == 1);
        Assert.Equal(operation, recorder.LastOperation);
        Assert.Equal(new byte[] { 1, 2, 3 }, recorder.LastPayload.Single().ToArray());
        // The place that the message took on arrival, not one that it takes when it runs.
        Assert.NotNull(recorder.LastPlace);
        Assert.Same(recorder.EnteredPlace, recorder.LastPlace);
    }

    [Fact]
    public async Task InstanceSpotActivationLoserReturnsUnavailableOnceOnNativeReply()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = NewNode(context, "instance-forward-source");
        await using var loser = NewNode(context, "instance-forward-loser");
        await using var winner = NewNode(context, "instance-forward-winner");
        var suffix = Guid.NewGuid().ToString("N");
        var sourceEndpoint = $"inproc://instance-forward-source-{suffix}";
        var loserEndpoint = $"inproc://instance-forward-loser-{suffix}";
        var winnerEndpoint = $"inproc://instance-forward-winner-{suffix}";
        source.SetBind(sourceEndpoint);
        loser.SetBind(loserEndpoint);
        winner.SetBind(winnerEndpoint);
        source.ConnectPeer(loserEndpoint, loser.RoutingId);
        source.ConnectPeer(winnerEndpoint, winner.RoutingId);
        loser.ConnectPeer(winnerEndpoint, winner.RoutingId);
        var winnerTarget = new RecordingInstanceSpotActivationTarget();
        winner.SetInstanceSpotActivationTarget(winnerTarget);
        loser.SetInstanceSpotActivationTarget(new RefusingInstanceSpotActivationTarget());
        source.Start();
        loser.Start();
        winner.Start();
        await WaitUntilAsync(() =>
            source.Status().AdmittedPeerCount == 2
            && loser.Status().AdmittedPeerCount == 2
            && winner.Status().AdmittedPeerCount == 2
        );

        var metadata = new Pb.MetadataFrame
        {
            Items =
            {
                new Pb.MetadataEntry { Key = "test", Value = "7-8" },
            },
        };
        using var firstMessage = Message.From([4, 5, 6]);
        var activation = new InstanceSpotActivationTarget(
            "objects",
            loser.RoutingId,
            loser.Status().LifecycleGeneration,
            "forwarded-instance",
            "Sample.InstanceSpot",
            "descriptor-loser"
        );
        var deadline = checked((ulong)DateTimeOffset.UtcNow.AddSeconds(5).ToUnixTimeMilliseconds());
        Assert.Equal(
            SubmitResult.Ok,
            source.ActivateInstanceSpot(
                activation,
                "caller-spot",
                [firstMessage],
                request: true,
                out var operationId,
                deadline,
                TimeSpan.FromSeconds(3),
                metadata: metadata
            )
        );

        await WaitUntilAsync(() => source.Status().PendingInfrastructureMessages > 0);
        var completion = DrainCompletion(source, operationId);
        try
        {
            var error = ZLinkRequestFailureMapper.CreateCompletionException(
                (RequestResult)completion.Record.TerminalResult,
                completion.Record.FailureErrno,
                "Reserve loser"
            );
            Assert.Equal(
                ZLinkFrameworkErrorKind.Unavailable,
                Assert.IsType<ZLinkFrameworkException>(error).Kind
            );
            Assert.Empty(completion.Parts);
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(completion.Parts);
        }

        Assert.Equal(0, winnerTarget.Count);
        Assert.DoesNotContain(
            DrainRecords(source),
            record => record.Kind == MeshRecordKind.Completion && record.OperationId == operationId
        );
    }

    [Fact]
    public async Task RelocatedInstanceSpotReplyCompletesTheOriginalRemoteCallerExactlyOnce()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var caller = new ZLinkManagedMeshNode(context, "mesh");
        caller.SetRoutingId(RoutingId.From("relocated-instance-caller"));
        await using var oldOwner = NewNode(context, "relocated-instance-old-owner");
        await using var target = NewNode(context, "relocated-instance-target");
        caller.SetLocalOwnerLeaseGeneration(179);
        var suffix = Guid.NewGuid().ToString("N");
        var callerEndpoint = $"inproc://relocated-instance-caller-{suffix}";
        var oldOwnerEndpoint = $"inproc://relocated-instance-old-owner-{suffix}";
        var targetEndpoint = $"inproc://relocated-instance-target-{suffix}";
        caller.SetBind(callerEndpoint);
        oldOwner.SetBind(oldOwnerEndpoint);
        target.SetBind(targetEndpoint);
        caller.ConnectPeer(oldOwnerEndpoint, oldOwner.RoutingId);
        oldOwner.ConnectPeer(callerEndpoint, caller.RoutingId);
        caller.ConnectPeer(targetEndpoint, target.RoutingId);
        target.ConnectPeer(callerEndpoint, caller.RoutingId);
        var activationTarget = new BlockingInstanceSpotActivationTarget();
        oldOwner.SetInstanceSpotActivationTarget(activationTarget);
        var requestSource = new ZLinkServiceWireCodec.RequestSourceFence(
            "relocated-instance-caller-owner",
            179,
            caller.RoutingId,
            caller.Status().LifecycleGeneration
        );
        caller.SetLocalRequestSourceFence(requestSource);
        caller.SetRelocationReplyRelayTarget(
            new ZLinkRelocationReplyTarget(
                new ZLinkBackendSpotNodeWrapper(caller).TryCompleteRelocationReply
            )
        );
        caller.Start();
        oldOwner.Start();
        target.Start();
        await WaitUntilAsync(() =>
            caller.Status().AdmittedPeerCount == 2
            && oldOwner.Status().AdmittedPeerCount == 1
            && target.Status().AdmittedPeerCount == 1
        );

        var activation = new InstanceSpotActivationTarget(
            "objects",
            oldOwner.RoutingId,
            oldOwner.Status().LifecycleGeneration,
            "relocated-instance",
            "Tests.RelocatedInstanceSpot",
            "descriptor-instance"
        );
        var deadline = checked(
            (ulong)DateTimeOffset.UtcNow.AddSeconds(10).ToUnixTimeMilliseconds()
        );
        using var request = Message.From(new byte[] { 181 });
        Assert.Equal(
            SubmitResult.Ok,
            caller.ActivateInstanceSpot(
                activation,
                "caller-entry",
                [request],
                request: true,
                out var operation,
                deadline,
                TimeSpan.FromSeconds(3)
            )
        );
        // A second activation is admitted too; nothing is refused for want of a completion slot.
        Assert.Equal(
            SubmitResult.Ok,
            caller.ActivateInstanceSpot(
                activation with
                {
                    TargetSpotId = "rejected-instance",
                },
                "caller-entry",
                [request],
                request: true,
                out var second,
                deadline,
                TimeSpan.FromSeconds(3)
            )
        );
        Assert.NotEqual(default, second);
        Assert.NotEqual(operation, second);
        await WaitUntilAsync(() => activationTarget.Count == 2);

        var relay = new ZLinkServiceWireCodec.ReplyRelayRecord(
            operation,
            operation.Low,
            new ZLinkServiceWireCodec.RelocationWireId(191, 193),
            target.Status().LifecycleGeneration,
            new ZLinkServiceWireCodec.RelocationCoordinatorFence(
                "relocated-instance-target-owner",
                197,
                target.RoutingId,
                target.Status().LifecycleGeneration,
                "relocated-instance-root"
            ),
            199,
            211,
            (uint)RequestResult.Ok,
            Pb.FrameworkErrorCode.Unspecified
        );
        var response = new[] { Message.From(new byte[] { 223 }) };
        try
        {
            var firstAck = await target.RelayRelocationReplyAsync(
                caller.RoutingId,
                relay,
                requestSource,
                response,
                TimeSpan.FromSeconds(3),
                CancellationToken.None
            );
            Assert.Equal(
                (byte)ZLinkRelocationReplyCompletionState.TerminalReceived,
                firstAck.Status
            );
            Assert.Equal(requestSource, firstAck.RequestSource);

            await WaitUntilAsync(() => caller.Status().PendingInfrastructureMessages > 0);
            var completion = Assert.Single(
                DrainRecords(caller)
                    .Where(record =>
                        record.Kind == MeshRecordKind.Completion && record.OperationId == operation
                    )
            );
            Assert.Equal(MeshOperationKind.InstanceSpotRequest, completion.OperationKind);

            var duplicateAck = await target.RelayRelocationReplyAsync(
                caller.RoutingId,
                relay,
                requestSource,
                response,
                TimeSpan.FromSeconds(3),
                CancellationToken.None
            );
            Assert.Equal(
                (byte)ZLinkRelocationReplyCompletionState.AlreadyTerminal,
                duplicateAck.Status
            );
            activationTarget.Complete();
            await Task.Delay(50);
            Assert.DoesNotContain(
                DrainRecords(caller),
                record =>
                    record.Kind == MeshRecordKind.Completion && record.OperationId == operation
            );
            Assert.Equal(
                SubmitResult.Ok,
                caller.ActivateInstanceSpot(
                    activation with
                    {
                        TargetSpotId = "next-instance",
                    },
                    "caller-entry",
                    [request],
                    request: true,
                    out var nextOperation,
                    deadline,
                    TimeSpan.FromSeconds(3)
                )
            );
            Assert.NotEqual(default, nextOperation);
        }
        finally
        {
            activationTarget.Complete();
            ZLinkMessageParts.DisposeAll(response);
        }
    }

    [Fact]
    public async Task RemoteUserSpotTerminalReplaysAfterDeadlineAndExpiresWithoutReexecution()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = NewNode(context, "retention-source");
        var deadlineTime = new AdjustableTimeProvider(DateTimeOffset.UtcNow);
        await using var target = NewNode(
            context,
            "retention-target",
            TimeSpan.FromMilliseconds(500),
            deadlineTime
        );
        var suffix = Guid.NewGuid().ToString("N");
        var sourceEndpoint = $"inproc://retention-source-{suffix}";
        var targetEndpoint = $"inproc://retention-target-{suffix}";
        source.SetBind(sourceEndpoint);
        target.SetBind(targetEndpoint);
        source.ConnectPeer(targetEndpoint, target.RoutingId);
        target.ConnectPeer(sourceEndpoint, source.RoutingId);
        var operationTarget = new RecordingUserSpotOperationTarget();
        target.SetUserSpotOperationTarget(operationTarget);
        source.Start();
        target.Start();
        await WaitUntilAsync(() =>
            source.Status().AdmittedPeerCount == 1 && target.Status().AdmittedPeerCount == 1
        );

        var targetGeneration = target.Status().LifecycleGeneration;
        var deadline = checked(
            (ulong)deadlineTime.GetUtcNow().AddMilliseconds(500).ToUnixTimeMilliseconds()
        );
        const string spotId = "retention-spot";
        var closeFence = new UserSpotCloseFence(
            spotId,
            101,
            target.RoutingId,
            targetGeneration,
            103,
            "retention-close-store"
        );
        Assert.Equal(
            SubmitResult.Ok,
            source.CloseUserSpot(
                target.RoutingId,
                closeFence,
                deadline,
                out var operationId,
                TimeSpan.FromSeconds(2)
            )
        );
        await WaitUntilAsync(() => source.Status().PendingInfrastructureMessages > 0);
        _ = DrainRecords(source);
        Assert.Equal(1, operationTarget.CloseCount);
        Assert.Equal(1, target.RetainedUserSpotOperationCount);

        deadlineTime.Advance(
            wallClock: TimeSpan.FromMilliseconds(525),
            monotonic: TimeSpan.FromMilliseconds(525)
        );
        Assert.Equal(
            SubmitResult.Ok,
            source.CloseUserSpot(
                target.RoutingId,
                closeFence,
                deadline,
                operationId,
                TimeSpan.FromSeconds(2)
            )
        );
        var (replayed, replayedParts) = DrainCompletion(source, operationId);
        ZLinkMessageParts.DisposeAll(replayedParts);
        Assert.Equal((int)RequestResult.Ok, replayed.TerminalResult);
        Assert.Equal(new UserSpotCloseCompletion(true), replayed.UserSpotCloseCompletion);
        var barrierDeadline = checked(
            (ulong)deadlineTime.GetUtcNow().AddMilliseconds(250).ToUnixTimeMilliseconds()
        );
        Assert.Equal(
            SubmitResult.Ok,
            source.CloseUserSpot(
                target.RoutingId,
                closeFence,
                barrierDeadline,
                out var retainedBarrier,
                TimeSpan.FromSeconds(2)
            )
        );
        var retainedBarrierCompletion = DrainCompletion(source, retainedBarrier).Record;
        Assert.Equal(MeshRecordKind.Completion, retainedBarrierCompletion.Kind);
        Assert.Equal(
            SubmitResult.Ok,
            source.CloseUserSpot(
                target.RoutingId,
                closeFence,
                barrierDeadline,
                retainedBarrier,
                TimeSpan.FromSeconds(2)
            )
        );
        var (replayedClose, replayedCloseParts) = DrainCompletion(source, retainedBarrier);
        ZLinkMessageParts.DisposeAll(replayedCloseParts);
        Assert.Equal((int)RequestResult.Ok, replayedClose.TerminalResult);
        Assert.Equal(new UserSpotCloseCompletion(true), replayedClose.UserSpotCloseCompletion);
        Assert.Equal(0, operationTarget.CreateCount);
        Assert.Equal(2, operationTarget.CloseCount);
        Assert.Equal(2, target.RetainedUserSpotOperationCount);

        deadlineTime.Advance(
            wallClock: TimeSpan.FromMilliseconds(475),
            monotonic: TimeSpan.FromMilliseconds(475)
        );
        await WaitUntilAsync(() => target.RetainedUserSpotOperationCount == 1);
        Assert.Equal(
            SubmitResult.Ok,
            source.CloseUserSpot(
                target.RoutingId,
                closeFence,
                deadline,
                operationId,
                TimeSpan.FromSeconds(2)
            )
        );
        var (expiredReplay, expiredReplayParts) = DrainCompletion(source, operationId);
        ZLinkMessageParts.DisposeAll(expiredReplayParts);
        Assert.Equal((int)RequestResult.InternalError, expiredReplay.TerminalResult);
        barrierDeadline = checked(
            (ulong)deadlineTime.GetUtcNow().AddMilliseconds(250).ToUnixTimeMilliseconds()
        );
        Assert.Equal(
            SubmitResult.Ok,
            source.CloseUserSpot(
                target.RoutingId,
                closeFence,
                barrierDeadline,
                out var expiredBarrier,
                TimeSpan.FromSeconds(2)
            )
        );
        var expiredBarrierCompletion = DrainCompletion(source, expiredBarrier).Record;
        Assert.Equal(MeshRecordKind.Completion, expiredBarrierCompletion.Kind);
        Assert.Equal(0, operationTarget.CreateCount);
        Assert.Equal(3, operationTarget.CloseCount);
        Assert.Equal(2, target.RetainedUserSpotOperationCount);
    }

    [Fact]
    public async Task RemoteUserSpotExpiryRejectsReplayAfterWallClockRollback()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        var deadlineTime = new AdjustableTimeProvider(DateTimeOffset.UtcNow);
        await using var source = NewNode(context, "rollback-source");
        await using var target = NewNode(
            context,
            "rollback-target",
            TimeSpan.FromMilliseconds(50),
            deadlineTime
        );
        var suffix = Guid.NewGuid().ToString("N");
        var sourceEndpoint = $"inproc://rollback-source-{suffix}";
        var targetEndpoint = $"inproc://rollback-target-{suffix}";
        source.SetBind(sourceEndpoint);
        target.SetBind(targetEndpoint);
        source.ConnectPeer(targetEndpoint, target.RoutingId);
        target.ConnectPeer(sourceEndpoint, source.RoutingId);
        var operationTarget = new RecordingUserSpotOperationTarget();
        target.SetUserSpotOperationTarget(operationTarget);
        source.Start();
        target.Start();
        await WaitUntilAsync(() =>
            source.Status().AdmittedPeerCount == 1 && target.Status().AdmittedPeerCount == 1
        );

        var targetGeneration = target.Status().LifecycleGeneration;
        var deadline = checked(
            (ulong)deadlineTime.GetUtcNow().AddMilliseconds(50).ToUnixTimeMilliseconds()
        );
        const string spotId = "rollback-spot";
        var closeFence = new UserSpotCloseFence(
            spotId,
            101,
            target.RoutingId,
            targetGeneration,
            103,
            "rollback-close-store"
        );
        Assert.Equal(
            SubmitResult.Ok,
            source.CloseUserSpot(
                target.RoutingId,
                closeFence,
                deadline,
                out var operationId,
                TimeSpan.FromSeconds(2)
            )
        );
        await WaitUntilAsync(() => source.Status().PendingInfrastructureMessages > 0);
        _ = DrainRecords(source);
        Assert.Equal(1, operationTarget.CloseCount);
        Assert.Equal(1, target.RetainedUserSpotOperationCount);

        deadlineTime.Advance(
            wallClock: TimeSpan.FromHours(-1),
            monotonic: TimeSpan.FromMilliseconds(100)
        );
        await WaitUntilAsync(() => target.RetainedUserSpotOperationCount == 0);
        Assert.Equal(
            SubmitResult.Ok,
            source.CloseUserSpot(
                target.RoutingId,
                closeFence,
                deadline,
                operationId,
                TimeSpan.FromSeconds(2)
            )
        );
        await Task.Delay(TimeSpan.FromMilliseconds(100));
        var (replay, replyParts) = DrainCompletion(source, operationId);
        ZLinkMessageParts.DisposeAll(replyParts);
        Assert.Equal((int)RequestResult.InternalError, replay.TerminalResult);
        Assert.Equal((int)Pb.FrameworkErrorCode.WorkerTimedOut, replay.FailureErrno);

        Assert.Equal(1, operationTarget.CloseCount);
        Assert.Equal(0, target.RetainedUserSpotOperationCount);
    }

    public class CapturingRouterContext : DispatchProxy
    {
        public IContext Inner { get; set; } = null!;
        public IRouterSocket? Router { get; private set; }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            if (targetMethod!.Name == nameof(IContext.CreateRouterSocket))
                return Router = Inner.CreateRouterSocket();
            try
            {
                return targetMethod.Invoke(Inner, args);
            }
            catch (TargetInvocationException error) when (error.InnerException is not null)
            {
                System
                    .Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(error.InnerException)
                    .Throw();
                throw;
            }
        }
    }

    private static ZLinkManagedMeshNode NewNode(
        IContext context,
        string rid,
        TimeSpan? remoteUserSpotTerminalRetention = null,
        TimeProvider? deadlineTimeProvider = null
    )
    {
        var node = new ZLinkManagedMeshNode(
            context,
            "mesh",
            remoteUserSpotTerminalRetention: remoteUserSpotTerminalRetention,
            deadlineTimeProvider: deadlineTimeProvider
        );
        node.SetRoutingId(RoutingId.From(rid));
        return node;
    }

    private sealed class AdjustableTimeProvider(DateTimeOffset utcNow) : TimeProvider
    {
        private readonly object _gate = new();
        private DateTimeOffset _utcNow = utcNow;
        private long _timestamp;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override DateTimeOffset GetUtcNow()
        {
            lock (_gate)
                return _utcNow;
        }

        public override long GetTimestamp()
        {
            lock (_gate)
                return _timestamp;
        }

        internal void Advance(TimeSpan wallClock, TimeSpan monotonic)
        {
            lock (_gate)
            {
                _utcNow += wallClock;
                _timestamp += monotonic.Ticks;
            }
        }
    }

    private sealed class RecordingReplyRelayTarget(
        ZLinkServiceWireCodec.RequestSourceFence requestSource,
        bool dropFirstAcknowledgement,
        bool corruptSecondSource = false,
        bool corruptThirdReplyRoute = false
    ) : IRelocationReplyRelayTarget
    {
        internal int InvocationCount { get; private set; }
        internal List<byte[]> Payloads { get; } = [];

        public ValueTask<ZLinkServiceWireCodec.ReplyRelayAckRecord?> RelayAsync(
            ZLinkServiceWireCodec.ReplyRelayRecord relay,
            RoutingId sourceNodeRid,
            ulong sourceNodeGeneration,
            IReadOnlyList<Message> payload,
            CancellationToken cancellationToken
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            InvocationCount++;
            Payloads.Add(Assert.Single(payload).ToArray());
            ZLinkMessageParts.DisposeAll(payload);
            if (dropFirstAcknowledgement && InvocationCount == 1)
                return ValueTask.FromResult<ZLinkServiceWireCodec.ReplyRelayAckRecord?>(null);
            var acknowledgedSource =
                corruptSecondSource && InvocationCount == 2
                    ? requestSource with
                    {
                        OwnerId = "wrong-owner",
                    }
                    : requestSource;
            return ValueTask.FromResult<ZLinkServiceWireCodec.ReplyRelayAckRecord?>(
                new ZLinkServiceWireCodec.ReplyRelayAckRecord(
                    relay.RelocationId,
                    relay.Coordinator,
                    relay.OperationId,
                    corruptThirdReplyRoute && InvocationCount == 3
                        ? relay.ReplyRouteId + 1
                        : relay.ReplyRouteId,
                    acknowledgedSource,
                    2
                )
            );
        }
    }

    private static async Task<MeshReceiveRecord> RejectRawReplyThenReceiveNativeTerminalAsync(
        ZLinkManagedMeshNode source,
        IRouterSocket target,
        IMeshNodeMonitor monitor,
        MeshOperationId operationId,
        byte[] nativeTerminal,
        byte[]? nativeApplicationPayload = null,
        byte[]? rawTerminal = null
    )
    {
        using var request = await ReceiveRouterRequestAsync(target);
        var sourceRid = Assert.IsType<RoutingId>(request.RoutingId);
        var replyToken = Assert.IsType<ReplyToken>(request.ReplyToken);
        var protocolErrors = monitor.Status().ProtocolErrors;
        using (
            var rawReply = ZLinkRecordCodec.Encode(
                ZLinkRecordKind.Service,
                rawTerminal
                    ?? ZLinkServiceWireCodec.EncodeInstanceSpotReply(
                        operationId.Low,
                        RequestResult.ProtocolError,
                        (uint)Pb.FrameworkErrorCode.RequestProtocolError,
                        null
                    )
            )
        )
            await target.Send(sourceRid).Message(rawReply).Async(CancellationToken.None).Admitted;

        await WaitUntilAsync(() => monitor.Status().ProtocolErrors > protocolErrors);
        Assert.DoesNotContain(
            DrainRecords(source),
            record => record.Kind == MeshRecordKind.Completion && record.OperationId == operationId
        );

        using var reply = ZLinkRecordCodec.Encode(
            ZLinkRecordKind.Service,
            nativeTerminal,
            nativeApplicationPayload
        );
        target.Reply(sourceRid, replyToken).Message(reply).Submit();
        var completion = DrainCompletion(source, operationId);
        ZLinkMessageParts.DisposeAll(completion.Parts);
        return completion.Record;
    }

    private static async Task<RoutingId> ConnectRawReplyTargetAsync(
        ZLinkManagedMeshNode source,
        IRouterSocket target
    )
    {
        var suffix = Guid.NewGuid().ToString("N");
        var sourceEndpoint = $"inproc://raw-reply-source-{suffix}";
        var targetEndpoint = $"inproc://raw-reply-target-{suffix}";
        var targetRid = RoutingId.From($"raw-reply-target-{suffix}");
        target.SetRoutingId(targetRid);
        target.Bind(targetEndpoint);
        source.SetBind(sourceEndpoint);
        source.ConnectPeer(targetEndpoint, targetRid);
        source.Start();

        using (var sourceHello = await ReceiveRouterEnvelopeAsync(target))
        {
            Assert.True(
                ZLinkServiceWireCodec.TryDecodeRouteAdmission(
                    RawMeshPeerAdmission.ServiceHead(sourceHello.Parts),
                    out var command,
                    out _,
                    out _
                )
            );
            Assert.Equal(WireCommand.Hello, command);
        }
        using var targetHello = ZLinkRecordCodec.Encode(
            ZLinkRecordKind.Service,
            ZLinkServiceWireCodec.EncodeRouteAdmission(
                WireCommand.Admit,
                "mesh",
                targetEndpoint,
                lifecycleGeneration: 1,
                descriptorRevision: 1,
                new Dictionary<string, uint>(StringComparer.Ordinal),
                objectRole: (byte)ZLinkMeshNodeObjectRole.Server
            )
        );
        await target
            .Send(source.RoutingId)
            .Message(targetHello)
            .Async(CancellationToken.None)
            .Admitted;
        await WaitUntilAsync(() => source.Status().AdmittedPeerCount == 1);
        return targetRid;
    }

    private static async Task<Received> ReceiveRouterEnvelopeAsync(IRouterSocket target)
    {
        var deadline = Stopwatch.GetTimestamp() + 5 * Stopwatch.Frequency;
        while (Stopwatch.GetTimestamp() < deadline)
        {
            var received = Received.Create();
            if (target.Recv(received, RecvFlags.DontWait))
                return received;
            received.Dispose();
            await Task.Delay(10);
        }
        throw new TimeoutException("The raw reply target did not receive a frame.");
    }

    private static async Task<Received> ReceiveRouterRequestAsync(IRouterSocket target)
    {
        var deadline = Stopwatch.GetTimestamp() + 5 * Stopwatch.Frequency;
        while (Stopwatch.GetTimestamp() < deadline)
        {
            var received = Received.Create();
            if (!target.Recv(received, RecvFlags.DontWait))
            {
                received.Dispose();
                await Task.Delay(10);
                continue;
            }
            if (
                received.MessageType == ReceivedMessageType.Request
                && received.ReplyToken is not null
            )
                return received;
            received.Dispose();
        }
        throw new TimeoutException("The raw reply target did not receive a request.");
    }

    private static List<MeshReceiveRecord> DrainRecords(ZLinkManagedMeshNode node)
    {
        var records = new List<MeshReceiveRecord>();
        using var ready = new MeshReadyBatch();
        node.DrainReady(MeshReadyDomains.All, ready, RecvFlags.DontWait);
        for (var index = 0; index < ready.Count; index++)
        {
            using var claim = ready.TakeClaim(index);
            using var received = new MeshReceiveBatch();
            while (claim.Receive(received, RecvFlags.DontWait))
            {
                for (var record = 0; record < received.Count; record++)
                    records.Add(received[record]);
                received.Reset();
            }
        }
        return records;
    }

    private static (MeshReceiveRecord Record, IReadOnlyList<Message> Parts) DrainCompletion(
        ZLinkManagedMeshNode node,
        MeshOperationId operationId
    )
    {
        var deadline = Stopwatch.GetTimestamp() + 5 * Stopwatch.Frequency;
        while (true)
        {
            using var ready = new MeshReadyBatch();
            node.DrainReady(MeshReadyDomains.All, ready, RecvFlags.DontWait);
            for (var index = 0; index < ready.Count; index++)
            {
                using var claim = ready.TakeClaim(index);
                using var received = new MeshReceiveBatch();
                while (claim.Receive(received, RecvFlags.DontWait))
                {
                    for (var record = 0; record < received.Count; record++)
                    {
                        var value = received[record];
                        if (
                            value.Kind != MeshRecordKind.Completion
                            || value.OperationId != operationId
                        )
                            continue;
                        return (value, received.RetainMessage(record));
                    }
                    received.Reset();
                }
            }

            if (Stopwatch.GetTimestamp() >= deadline)
                throw new InvalidOperationException($"Completion '{operationId}' was not queued.");
            Thread.Sleep(10);
        }
    }

    private static List<(MeshReceiveRecord Record, byte[] Payload)> DrainActorSendRecords(
        ZLinkManagedMeshNode node
    )
    {
        var records = new List<(MeshReceiveRecord, byte[])>();
        using var ready = new MeshReadyBatch();
        node.DrainReady(MeshReadyDomains.All, ready, RecvFlags.DontWait);
        for (var index = 0; index < ready.Count; index++)
        {
            using var claim = ready.TakeClaim(index);
            using var received = new MeshReceiveBatch();
            while (claim.Receive(received, RecvFlags.DontWait))
            {
                for (var record = 0; record < received.Count; record++)
                {
                    var value = received[record];
                    if (value.Kind != MeshRecordKind.ActorSend)
                        continue;
                    var retained = received.RetainMessage(record);
                    try
                    {
                        var bytes = retained.SelectMany(static part => part.ToArray()).ToArray();
                        records.Add((value, bytes));
                    }
                    finally
                    {
                        ZLinkMessageParts.DisposeAll(retained);
                    }
                }
                received.Reset();
            }
        }
        return records;
    }

    private static void DrainAndDispose(ZLinkManagedMeshNode node) => _ = DrainRecords(node);

    private static Task WaitUntilAsync(Func<bool> condition) =>
        WaitUntilAsync(condition, TimeSpan.FromSeconds(30));

    private static async Task WaitUntilAsync(Func<bool> condition, TimeSpan timeout)
    {
        // The aggregate Framework suite starts and tears down many native mesh
        // contexts before this helper runs. Keep the assertion bounded, but do
        // not turn transient aggregate scheduling delay into a false failure.
        var deadline =
            Stopwatch.GetTimestamp() + (long)(timeout.TotalSeconds * Stopwatch.Frequency);
        while (!condition())
        {
            if (Stopwatch.GetTimestamp() >= deadline)
                throw new TimeoutException("The stateful runtime condition was not reached.");
            await Task.Delay(10);
        }
    }

    private sealed class RecordingUserSpotOperationTarget : IUserSpotOperationTarget
    {
        private int _createCount;
        private int _closeCount;

        internal int CreateCount => Volatile.Read(ref _createCount);
        internal int CloseCount => Volatile.Read(ref _closeCount);
        internal UserSpotCreateOperation LastCreate { get; private set; }
        internal UserSpotCloseOperation LastClose { get; private set; }
        internal Exception? CloseError { get; set; }

        public ValueTask<UserSpotOperationTerminal> CreateAsync(
            UserSpotCreateOperation operation,
            CancellationToken cancellationToken
        )
        {
            LastCreate = operation;
            Interlocked.Increment(ref _createCount);
            cancellationToken.ThrowIfCancellationRequested();
            return ValueTask.FromResult(
                new UserSpotOperationTerminal(
                    RequestResult.Ok,
                    Pb.FrameworkErrorCode.Unspecified,
                    new UserSpotCreateCompletion(
                        UserSpotCreateResult.Created,
                        operation.SpotId,
                        101
                    ),
                    [new byte[] { 0x51 }]
                )
            );
        }

        public ValueTask<UserSpotOperationTerminal> CloseAsync(
            UserSpotCloseOperation operation,
            CancellationToken cancellationToken
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            LastClose = operation;
            Interlocked.Increment(ref _closeCount);
            if (CloseError is { } error)
                throw error;
            return ValueTask.FromResult(
                new UserSpotOperationTerminal(
                    RequestResult.Ok,
                    Pb.FrameworkErrorCode.Unspecified,
                    new UserSpotCloseCompletion(true)
                )
            );
        }
    }

    private sealed class RecordingActorCreateOperationTarget(string meshName)
        : IActorCreateOperationTarget
    {
        private int _createCount;

        internal int CreateCount => Volatile.Read(ref _createCount);
        internal ActorCreateOperation LastOperation { get; private set; }
        internal Exception? PreparationError { get; init; }

        public ValueTask<ActorCreateOperationTerminal> CreateAsync(
            ActorCreateOperation operation,
            CancellationToken cancellationToken
        )
        {
            LastOperation = operation;
            Interlocked.Increment(ref _createCount);
            cancellationToken.ThrowIfCancellationRequested();
            if (PreparationError is { } error)
                throw error;
            return ValueTask.FromResult(
                new ActorCreateOperationTerminal(
                    RequestResult.Ok,
                    Pb.FrameworkErrorCode.Unspecified,
                    new ActorCreateCompletion(
                        ActorCreateResult.Created,
                        new ActorRef(operation.ActorId, 71, meshName, operation.TargetNodeRid)
                    )
                )
            );
        }
    }

    [Fact]
    public async Task ColdSendReturnsWithoutWaitingForPeerByteCredit()
    {
        const int payloadBytes = 65_536;
        const ulong hwmBytes = 2 * payloadBytes;
        using var queue = new ZLinkApplicationJobQueue(
            new ZLinkApplicationJobQueueCapacity(
                Zlink.Framework.Contracts.Configuration.ZLinkApplicationJobQueueProfile.Balanced,
                ConfiguredManualMax: 1,
                EffectiveProcessorCount: 1,
                EffectiveMaxQueuedApplicationJobs: 1
            ),
            jobMemoryLimitBytes: ApplicationJobQueueTestAccess.MemoryFor(1)
        );
        await using var context = Systems.Zlink.Zlink.CreateContext();
        context.Options.AutoHwmEnabled = false;
        await using var source = NewNode(context, "cold-credit-source");
        source.RouterHighWaterMark = hwmBytes;
        await using var target = new ZLinkManagedMeshNode(
            context,
            "mesh",
            applicationJobQueue: queue
        );
        target.SetRoutingId(RoutingId.From("cold-credit-target"));
        target.RouterReceiveHighWaterMark = hwmBytes;
        var suffix = Guid.NewGuid().ToString("N");
        source.SetBind($"inproc://cold-credit-source-{suffix}");
        var endpoint = $"inproc://cold-credit-target-{suffix}";
        target.SetBind(endpoint);
        source.ConnectPeer(endpoint, target.RoutingId);
        source.Start();
        target.Start();
        await WaitUntilAsync(() =>
            source.Status().AdmittedPeerCount == 1 && target.Status().AdmittedPeerCount == 1
        );
        using var held = await queue.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        var activation = new InstanceSpotActivationTarget(
            "objects",
            target.RoutingId,
            target.Status().LifecycleGeneration,
            "cold",
            "sample",
            "descriptor"
        );
        using var payload = Message.From(new byte[payloadBytes]);
        for (var index = 0; index < 16; index++)
        {
            var call = Task.Run(() =>
                source.ActivateInstanceSpot(
                    activation,
                    "caller",
                    [payload],
                    false,
                    out _,
                    checked((ulong)DateTimeOffset.UtcNow.AddSeconds(5).ToUnixTimeMilliseconds()),
                    TimeSpan.FromSeconds(5)
                )
            );
            try
            {
                var result = await call.WaitAsync(TimeSpan.FromMilliseconds(250));
                Assert.Contains(result, new[] { SubmitResult.Ok, SubmitResult.Backpressured });
                Assert.Equal(1UL, queue.GetStatus().PermitsInUse);
            }
            catch (TimeoutException)
            {
                // Release only after the non-blocking contract has already failed,
                // so teardown can finish the blocked Core admission.
                held.Dispose();
                await call.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Fail(
                    "Cold Send waited for peer byte credit while the application permit was held."
                );
            }
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task NormalColdReplyCompletesWhileAllSourceApplicationPermitsAreHeld(
        bool rejectBeforeHandler
    )
    {
        using var queue = new ZLinkApplicationJobQueue(
            new ZLinkApplicationJobQueueCapacity(
                Zlink.Framework.Contracts.Configuration.ZLinkApplicationJobQueueProfile.Balanced,
                ConfiguredManualMax: 1,
                EffectiveProcessorCount: 1,
                EffectiveMaxQueuedApplicationJobs: 1
            ),
            jobMemoryLimitBytes: ApplicationJobQueueTestAccess.MemoryFor(1)
        );
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(
            context,
            "mesh",
            applicationJobQueue: queue
        );
        source.SetRoutingId(RoutingId.From("cold-permit-source"));
        await using var target = NewNode(context, "cold-permit-target");
        var suffix = Guid.NewGuid().ToString("N");
        source.SetBind($"inproc://cold-permit-source-{suffix}");
        var endpoint = $"inproc://cold-permit-target-{suffix}";
        target.SetBind(endpoint);
        source.ConnectPeer(endpoint, target.RoutingId);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        if (!rejectBeforeHandler)
            target.SetInstanceSpotActivationTarget(
                new PermitHeldColdActivationTarget(entered, release)
            );
        source.Start();
        target.Start();
        await WaitUntilAsync(() =>
            source.Status().AdmittedPeerCount == 1 && target.Status().AdmittedPeerCount == 1
        );
        using var held = await queue
            .AcquireAsync(CancellationToken.None, ZLinkApplicationJobOrigin.Remote)
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(1UL, queue.GetStatus().PermitsInUse);
        using var first = Message.From([1, 2]);
        Assert.Equal(
            SubmitResult.Ok,
            source.ActivateInstanceSpot(
                new InstanceSpotActivationTarget(
                    "objects",
                    target.RoutingId,
                    target.Status().LifecycleGeneration,
                    "cold",
                    "sample",
                    "descriptor"
                ),
                "caller",
                [first],
                true,
                out var operationId,
                checked((ulong)DateTimeOffset.UtcNow.AddSeconds(5).ToUnixTimeMilliseconds()),
                TimeSpan.FromSeconds(5)
            )
        );
        if (!rejectBeforeHandler)
        {
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            release.SetResult();
        }
        await WaitUntilAsync(() => source.Status().PendingInfrastructureMessages > 0);
        var completion = DrainCompletion(source, operationId);
        try
        {
            if (rejectBeforeHandler)
            {
                Assert.Equal((int)RequestResult.InternalError, completion.Record.TerminalResult);
                Assert.Equal(
                    (int)Pb.FrameworkErrorCode.RequestFailed,
                    completion.Record.FailureErrno
                );
                Assert.Empty(completion.Parts);
            }
            else
            {
                Assert.Equal((int)RequestResult.Ok, completion.Record.TerminalResult);
                Assert.Equal(new byte[] { 7, 6 }, Assert.Single(completion.Parts).ToArray());
            }
            Assert.Equal(1UL, queue.GetStatus().PermitsInUse);
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(completion.Parts);
        }
    }

    private sealed class PermitHeldColdActivationTarget(
        TaskCompletionSource entered,
        TaskCompletionSource release
    ) : IInstanceSpotActivationTarget
    {
        public async ValueTask<InstanceSpotActivationTerminal?> ActivateAsync(
            InstanceSpotActivationOperation operation,
            Pb.MetadataFrame? metadata,
            IReadOnlyList<ReadOnlyMemory<byte>> payload,
            CancellationToken cancellationToken,
            IInstanceSpotTurn? turn = null
        )
        {
            entered.SetResult();
            await release.Task.WaitAsync(cancellationToken);
            return new InstanceSpotActivationTerminal(
                RequestResult.Ok,
                Pb.FrameworkErrorCode.Unspecified,
                [new byte[] { 7, 6 }]
            );
        }
    }

    private sealed class OrderedInstanceSpotActivationTarget : IInstanceSpotActivationTarget
    {
        internal System.Collections.Concurrent.ConcurrentQueue<byte> Arrivals { get; } = new();
        private readonly TaskCompletionSource<InstanceSpotActivationTerminal> _ready = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        internal void Complete() =>
            _ready.TrySetResult(
                new InstanceSpotActivationTerminal(
                    RequestResult.Ok,
                    Pb.FrameworkErrorCode.Unspecified,
                    Array.Empty<ReadOnlyMemory<byte>>()
                )
            );

        public ValueTask<InstanceSpotActivationTerminal?> ActivateAsync(
            InstanceSpotActivationOperation operation,
            Pb.MetadataFrame? metadata,
            IReadOnlyList<ReadOnlyMemory<byte>> payload,
            CancellationToken cancellationToken,
            IInstanceSpotTurn? turn = null
        )
        {
            Arrivals.Enqueue(payload[0].Span[0]);
            return new ValueTask<InstanceSpotActivationTerminal?>(_ready.Task!);
        }
    }

    private sealed class RecordingInstanceSpotActivationTarget : IInstanceSpotActivationTarget
    {
        private int _count;

        internal int Count => Volatile.Read(ref _count);
        internal InstanceSpotActivationOperation LastOperation { get; private set; }
        internal Pb.MetadataFrame? LastMetadata { get; private set; }
        internal IReadOnlyList<ReadOnlyMemory<byte>> LastPayload { get; private set; } =
            Array.Empty<ReadOnlyMemory<byte>>();
        internal IInstanceSpotTurn? EnteredPlace { get; private set; }
        internal IInstanceSpotTurn? LastPlace { get; private set; }

        public IInstanceSpotTurn? Enter(string spotId) => EnteredPlace = new Place();

        public ValueTask<InstanceSpotActivationTerminal?> ActivateAsync(
            InstanceSpotActivationOperation operation,
            Pb.MetadataFrame? metadata,
            IReadOnlyList<ReadOnlyMemory<byte>> payload,
            CancellationToken cancellationToken,
            IInstanceSpotTurn? turn = null
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            LastOperation = operation;
            LastMetadata = metadata;
            LastPayload = payload;
            LastPlace = turn;
            Interlocked.Increment(ref _count);
            return ValueTask.FromResult<InstanceSpotActivationTerminal?>(
                new InstanceSpotActivationTerminal(
                    RequestResult.Ok,
                    Pb.FrameworkErrorCode.Unspecified,
                    [new byte[] { 7, 6 }]
                )
            );
        }
    }

    private sealed class Place : IInstanceSpotTurn
    {
        public void Dispose() { }
    }

    private sealed class RefusingInstanceSpotActivationTarget : IInstanceSpotActivationTarget
    {
        public ValueTask<InstanceSpotActivationTerminal?> ActivateAsync(
            InstanceSpotActivationOperation operation,
            Pb.MetadataFrame? metadata,
            IReadOnlyList<ReadOnlyMemory<byte>> payload,
            CancellationToken cancellationToken,
            IInstanceSpotTurn? turn = null
        ) =>
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "The activation reservation was lost."
            );
    }

    private sealed class BlockingInstanceSpotActivationTarget : IInstanceSpotActivationTarget
    {
        private readonly TaskCompletionSource<InstanceSpotActivationTerminal> _completion = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private int _count;

        internal int Count => Volatile.Read(ref _count);

        internal void Complete() =>
            _completion.TrySetResult(
                new InstanceSpotActivationTerminal(
                    RequestResult.Ok,
                    Pb.FrameworkErrorCode.Unspecified,
                    [new byte[] { 227 }]
                )
            );

        public async ValueTask<InstanceSpotActivationTerminal?> ActivateAsync(
            InstanceSpotActivationOperation operation,
            Pb.MetadataFrame? metadata,
            IReadOnlyList<ReadOnlyMemory<byte>> payload,
            CancellationToken cancellationToken,
            IInstanceSpotTurn? turn = null
        )
        {
            Interlocked.Increment(ref _count);
            return await _completion.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    private sealed class CapturingBackendActorMessageFollowHandler(
        bool acceptsOwnership,
        bool reply = true
    )
    {
        public int Count { get; private set; }

        public ZLinkBackendActorRouteContext LastRoute { get; private set; }

        public ZLinkServiceWireCodec.RequestSourceFence? LastRequestSource { get; private set; }

        public byte[] LastPayload { get; private set; } = [];

        public byte[] LastApplicationMetadata { get; private set; } = [];

        public IReadOnlyList<Message> LastMessages { get; private set; } = [];

        public bool DisposedByHandler { get; private set; }

        private readonly TaskCompletionSource _handlerCompleted = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        // Completes after DisposedByHandler is set, so a test can order its reads after the handler's finally.
        public Task HandlerCompleted => _handlerCompleted.Task;

        public bool TryFollow(IReadOnlyList<ZLinkBackendActorPart> parts)
        {
            Count++;
            var header = Assert.IsType<ZLinkBackendActorPart>(Assert.Single(parts.Take(1)));
            LastRoute = header.RouteContext;
            LastRequestSource = header.RequestSource;
            LastApplicationMetadata = header.ApplicationMetadata.ToArray();
            LastMessages = parts.Select(static part => part.Message).ToArray();
            LastPayload = parts
                .SelectMany(static part => part.Message.AsReadOnlySpan().ToArray())
                .ToArray();
            if (!acceptsOwnership)
                return false;
            try
            {
                if (reply)
                {
                    using var first = Message.From(new byte[] { 197 });
                    Assert.Equal(SubmitResult.Ok, header.DirectReply!([first]));
                    using var duplicate = Message.From(new byte[] { 199 });
                    Assert.Equal(SubmitResult.Ok, header.DirectReply!([duplicate]));
                }
                return true;
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(LastMessages);
                DisposedByHandler = true;
                _handlerCompleted.TrySetResult();
            }
        }
    }

    private sealed class ProductionUserSpot(IZLinkSpotContext context) : IZLinkSpot
    {
        private static int _createCount;
        private static int _closeCount;
        private static int _cleanupTokenWasCanceledAtInvocation;
        private static string? _lastCreateContentType;
        private static ZLinkSpotClosingContext? _lastClosingContext;
        private static ulong _objectGenerationObservedDuringCreate;
        private static CreateGate? _nextCreateGate;
        private static int _failNextCreate;

        public IZLinkSpotContext Context { get; } = context;
        internal static int CreateCount => Volatile.Read(ref _createCount);
        internal static int CloseCount => Volatile.Read(ref _closeCount);
        internal static bool CleanupTokenWasCanceledAtInvocation =>
            Volatile.Read(ref _cleanupTokenWasCanceledAtInvocation) != 0;
        internal static string? LastCreateContentType => Volatile.Read(ref _lastCreateContentType);
        internal static ZLinkSpotClosingContext? LastClosingContext => _lastClosingContext;
        internal static ulong ObjectGenerationObservedDuringCreate =>
            _objectGenerationObservedDuringCreate;

        internal static void Reset()
        {
            Volatile.Write(ref _createCount, 0);
            Volatile.Write(ref _closeCount, 0);
            Volatile.Write(ref _cleanupTokenWasCanceledAtInvocation, 0);
            Volatile.Write(ref _lastCreateContentType, null);
            _lastClosingContext = null;
            _objectGenerationObservedDuringCreate = 0;
            Volatile.Write(ref _nextCreateGate, null);
            Volatile.Write(ref _failNextCreate, 0);
        }

        internal static void FailNextCreate() => Volatile.Write(ref _failNextCreate, 1);

        internal static CreateGate BlockNextCreate()
        {
            var gate = new CreateGate();
            if (Interlocked.CompareExchange(ref _nextCreateGate, gate, null) is not null)
                throw new InvalidOperationException("A create gate is already installed.");
            return gate;
        }

        public async ValueTask<ZLinkSpotCreateResponse> OnCreateAsync(
            ZLinkMessage request,
            CancellationToken cancellationToken
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            Interlocked.Increment(ref _createCount);
            Volatile.Write(ref _lastCreateContentType, request.ContentType);
            _objectGenerationObservedDuringCreate = Context.ObjectGeneration;
            if (Interlocked.Exchange(ref _failNextCreate, 0) != 0)
                throw new InvalidOperationException("The User Spot create callback failed.");
            if (Interlocked.Exchange(ref _nextCreateGate, null) is { } gate)
            {
                gate.Entered.TrySetResult();
                await gate.Release.Task.WaitAsync(cancellationToken);
            }
            return ZLinkSpotCreateResponse.Accept(new ProductionCreateReply("production-created"));
        }

        public ValueTask OnClosingAsync(
            ZLinkSpotClosingContext context,
            CancellationToken cleanupCancellationToken
        )
        {
            _lastClosingContext = context;
            Volatile.Write(
                ref _cleanupTokenWasCanceledAtInvocation,
                cleanupCancellationToken.IsCancellationRequested ? 1 : 0
            );
            cleanupCancellationToken.ThrowIfCancellationRequested();
            Interlocked.Increment(ref _closeCount);
            return ValueTask.CompletedTask;
        }

        internal sealed class CreateGate
        {
            internal TaskCompletionSource Entered { get; } =
                new(TaskCreationOptions.RunContinuationsAsynchronously);
            internal TaskCompletionSource Release { get; } =
                new(TaskCreationOptions.RunContinuationsAsynchronously);
        }
    }

    private sealed class MonitoringInstanceSpot(IZLinkInstanceSpotContext context)
        : IZLinkInstanceSpot
    {
        public IZLinkInstanceSpotContext Context { get; } = context;
    }

    private sealed record ProductionCreateReply(string Value);
}
