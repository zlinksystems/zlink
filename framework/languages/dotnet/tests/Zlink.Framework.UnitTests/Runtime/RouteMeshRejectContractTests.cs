using Google.Protobuf;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Zlink.Framework.Runtime.Service;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;
using WireCommand = Zlink.Framework.Runtime.Protocol.ServiceWireV1.ServiceRecord.CommandOneofCase;

namespace Zlink.Framework.UnitTests;

public sealed partial class StatefulServiceRuntimeTests
{
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task RouteMeshRejectsIncompatibleHelloOnItsSourceRoute(
        bool incompatibleVersion,
        bool includesPayload
    )
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var owner = NewNode(context, "reject-owner");
        owner.SetBind("tcp://127.0.0.1:0");
        owner.Start();
        using var peer = context.CreateDealerSocket();
        using var completions = new TestCompletionPollerDriver(peer);
        peer.SetRoutingId(RoutingId.From("reject-peer"));
        peer.Connect(Assert.IsType<string>(owner.Status().LocalEndpoint));

        var header = ZLinkServiceWireCodec.EncodeRouteAdmission(
            WireCommand.Hello,
            incompatibleVersion ? "mesh" : "other-mesh",
            "inproc://reject-peer",
            7,
            1,
            new Dictionary<string, uint>(),
            objectRole: (byte)ZLinkMeshNodeObjectRole.Server
        );
        if (incompatibleVersion)
        {
            var incompatible = Pb.ServiceRecord.Parser.ParseFrom(header);
            incompatible.Hello.WireMajor = 1;
            header = incompatible.ToByteArray();
        }
        using var hello = ZLinkRecordCodec.Encode(
            ZLinkRecordKind.Service,
            header,
            includesPayload ? new byte[] { 1 } : []
        );
        using var monitor = owner.OpenMonitor();
        await peer.Send().Message(hello).Async().EnsureAcceptedAsync();

        if (includesPayload)
        {
            await WaitUntilAsync(() => monitor.Status().ProtocolErrors != 0);
            var barrier = ZLinkServiceWireCodec.EncodeRouteAdmission(
                WireCommand.Hello,
                "other-mesh",
                "inproc://reject-peer",
                7,
                2,
                new Dictionary<string, uint>(),
                objectRole: (byte)ZLinkMeshNodeObjectRole.Server
            );
            using var next = ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, barrier);
            await peer.Send().Message(next).Async().EnsureAcceptedAsync();
        }

        using var response = Received.Create();
        await WaitUntilAsync(() => peer.Recv(response, RecvFlags.DontWait));
        Assert.Equal(ReceivedMessageType.Raw, response.MessageType);
        var record = Pb.ServiceRecord.Parser.ParseFrom(
            RawMeshPeerAdmission.ServiceHead(response.Parts)
        );
        Assert.Equal(WireCommand.Reject, record.CommandCase);
        Assert.Equal(
            incompatibleVersion && !includesPayload
                ? Pb.RejectReason.ProtocolVersionUnsupported
                : Pb.RejectReason.TopologyMismatch,
            record.Reject.Reason
        );
        Assert.Equal(0U, owner.Status().AdmittedPeerCount);
    }

    [Fact]
    public void RouteMeshIngressTransferMatchesEveryGeneratedCommand()
    {
        var commands = ServiceWireValidator.Commands;
        Assert.Equal(
            Enum.GetValues<WireCommand>().Where(command => command != WireCommand.None).Order(),
            commands.Select(command => (WireCommand)command.Id).Order()
        );
        foreach (var command in commands)
        foreach (var operation in Enum.GetValues<Pb.InstanceOperationKind>())
        {
            var expected = command.Transfer switch
            {
                ServiceWireValidator.CommandTransfer.Send => ReceivedMessageType.Raw,
                ServiceWireValidator.CommandTransfer.Request => ReceivedMessageType.Request,
                ServiceWireValidator.CommandTransfer.Reply => ReceivedMessageType.Reply,
                ServiceWireValidator.CommandTransfer.OperationKind
                    when operation == Pb.InstanceOperationKind.Request =>
                    ReceivedMessageType.Request,
                ServiceWireValidator.CommandTransfer.OperationKind => ReceivedMessageType.Raw,
                _ => throw new InvalidOperationException(
                    $"Unknown generated transfer {command.Transfer}."
                ),
            };
            foreach (var received in Enum.GetValues<ReceivedMessageType>())
            {
                Assert.Equal(
                    expected == received,
                    ZLinkManagedMeshNode.MatchesIngressTransfer(
                        (WireCommand)command.Id,
                        operation,
                        received,
                        received == ReceivedMessageType.Request
                    )
                );
            }
            Assert.False(
                ZLinkManagedMeshNode.MatchesIngressTransfer(
                    (WireCommand)command.Id,
                    operation,
                    ReceivedMessageType.Request,
                    hasReplyToken: false
                )
            );
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task RouteMeshRejectUsesGeneratedReasonAndSendTransfer(bool staleHello)
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var owner = NewNode(context, "reject-transfer-owner");
        owner.SetBind("tcp://127.0.0.1:0");
        owner.Start();
        using var peer = context.CreateDealerSocket();
        using var completions = new TestCompletionPollerDriver(peer);
        peer.SetRoutingId(RoutingId.From("reject-transfer-peer"));
        peer.Connect(Assert.IsType<string>(owner.Status().LocalEndpoint));

        const string endpoint = "inproc://reject-transfer-peer";
        byte[] Hello(ulong revision) =>
            ZLinkServiceWireCodec.EncodeRouteAdmission(
                WireCommand.Hello,
                "mesh",
                endpoint,
                7,
                revision,
                new Dictionary<string, uint>(),
                objectRole: (byte)ZLinkMeshNodeObjectRole.Server
            );
        using (var hello = ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, Hello(2)))
            await peer.Send().Message(hello).Async().EnsureAcceptedAsync();
        using var admission = await RawMeshPeerAdmission.CompleteAsync(
            peer,
            "mesh",
            endpoint,
            7,
            descriptorRevision: 2
        );
        await WaitUntilAsync(() => owner.Status().AdmittedPeerCount == 1);

        if (staleHello)
        {
            using var stale = ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, Hello(1));
            await peer.Send().Message(stale).Async().EnsureAcceptedAsync();
            using var response = Received.Create();
            Pb.ServiceRecord? rejection = null;
            await WaitUntilAsync(() =>
            {
                if (!peer.Recv(response, RecvFlags.DontWait))
                    return false;
                var record = Pb.ServiceRecord.Parser.ParseFrom(
                    RawMeshPeerAdmission.ServiceHead(response.Parts)
                );
                if (record.CommandCase != WireCommand.Reject)
                    return false;
                Assert.Equal(ReceivedMessageType.Raw, response.MessageType);
                rejection = record;
                return true;
            });
            Assert.Equal(Pb.RejectReason.DescriptorRevisionStale, rejection!.Reject.Reason);
            return;
        }

        using var monitor = owner.OpenMonitor();
        using var reject = ZLinkRecordCodec.Encode(
            ZLinkRecordKind.Service,
            new Pb.ServiceRecord
            {
                Reject = new Pb.Reject { Reason = Pb.RejectReason.DescriptorRevisionStale },
            }.ToByteArray()
        );
        var request = peer.Request().Message(reject).Timeout(TimeSpan.FromSeconds(2)).Async();
        await request.Admitted;
        await WaitUntilAsync(() =>
            monitor.Status().ProtocolErrors != 0 || owner.Status().AdmittedPeerCount == 0
        );
        Assert.Equal(1UL, monitor.Status().ProtocolErrors);
        Assert.Equal(1U, owner.Status().AdmittedPeerCount);
        Assert.False(request.Reply.IsCompletedSuccessfully);
    }

    [Fact]
    public async Task ActorSendIngressCarriesTheAuthenticatedSourceGeneration()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var owner = NewNode(context, "actor-generation-owner");
        owner.SetLocalOwnerLeaseGeneration(17);
        owner.SetBind("tcp://127.0.0.1:0");
        owner.Start();
        var actor = owner.CreateActor("actor-generation");
        DrainAndDispose(owner);
        Assert.True(owner.TryGetActorAuthority(actor, out var authority, out var lease));

        using var peer = context.CreateDealerSocket();
        using var completions = new TestCompletionPollerDriver(peer);
        var sourceRid = RoutingId.From("actor-generation-peer");
        peer.SetRoutingId(sourceRid);
        peer.Connect(Assert.IsType<string>(owner.Status().LocalEndpoint));
        const string endpoint = "inproc://actor-generation-peer";
        using var hello = ZLinkRecordCodec.Encode(
            ZLinkRecordKind.Service,
            ZLinkServiceWireCodec.EncodeRouteAdmission(
                WireCommand.Hello,
                "mesh",
                endpoint,
                1,
                1,
                new Dictionary<string, uint>(),
                objectRole: (byte)ZLinkMeshNodeObjectRole.Server
            )
        );
        await peer.Send().Message(hello).Async().EnsureAcceptedAsync();
        using var admission = await RawMeshPeerAdmission.CompleteAsync(peer, "mesh", endpoint, 1);
        await WaitUntilAsync(() => owner.Status().AdmittedPeerCount == 1);

        using var payload = Message.From(Convert.FromHexString("000000010000000173"));
        using var head = Message.From(
            ZLinkServiceWireCodec.EncodeActorRecord(
                false,
                0,
                new MeshOperationId(1, 2),
                actor,
                owner.Status().LifecycleGeneration,
                authority,
                lease,
                payload.Size
            )
        );
        using var record = ZLinkRecordCodec.Encode(
            ZLinkRecordKind.Service,
            head.AsReadOnlySpan(),
            payload.AsReadOnlySpan()
        );
        await peer.Send().Message(record).Async().EnsureAcceptedAsync();
        using var ready = new MeshReadyBatch();
        await WaitUntilAsync(() =>
        {
            owner.DrainReady(MeshReadyDomains.Application, ready, RecvFlags.DontWait);
            return ready.Count == 1;
        });
        using var claim = ready.TakeClaim(0);
        using var received = new MeshReceiveBatch();
        Assert.True(claim.Receive(received, RecvFlags.DontWait));
        var packet = received[0];
        Assert.Equal(MeshRecordKind.ActorSend, packet.Kind);
        Assert.NotNull(packet.ActorPacket);
        Assert.Equal(sourceRid, packet.SourceNodeRid);
        Assert.Equal(1UL, packet.SourceBindingGeneration);
    }

    [Theory]
    [InlineData("01", false)]
    [InlineData("FF000000042A020801", false)]
    [InlineData("01000000042A020801", true)]
    public async Task RouteMeshRejectsMalformedRawFramesWithoutNullReferenceException(
        string hex,
        bool multipart
    )
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var owner = NewNode(context, "malformed-raw-owner");
        owner.SetBind("tcp://127.0.0.1:0");
        owner.Start();
        using var peer = context.CreateDealerSocket();
        using var completions = new TestCompletionPollerDriver(peer);
        peer.SetRoutingId(RoutingId.From("malformed-raw-peer"));
        peer.Connect(Assert.IsType<string>(owner.Status().LocalEndpoint));

        // Admit the peer first so TryClaimIngressSource accepts WireCommand.None and
        // ProcessReceived reaches the malformed-record handling path at L7790.
        const string endpoint = "inproc://malformed-raw-peer";
        using (
            var hello = ZLinkRecordCodec.Encode(
                ZLinkRecordKind.Service,
                ZLinkServiceWireCodec.EncodeRouteAdmission(
                    WireCommand.Hello,
                    "mesh",
                    endpoint,
                    7,
                    2,
                    new Dictionary<string, uint>(),
                    objectRole: (byte)ZLinkMeshNodeObjectRole.Server
                )
            )
        )
            await peer.Send().Message(hello).Async().EnsureAcceptedAsync();
        using var admission = await RawMeshPeerAdmission.CompleteAsync(
            peer,
            "mesh",
            endpoint,
            7,
            descriptorRevision: 2
        );
        await WaitUntilAsync(() => owner.Status().AdmittedPeerCount == 1);
        using var monitor = owner.OpenMonitor();

        using var first = Message.From(Convert.FromHexString(hex));
        using var extra = Message.Allocate(0);
        if (multipart)
            await peer.Send().Messages([first, extra]).Async().EnsureAcceptedAsync();
        else
            await peer.Send().Message(first).Async().EnsureAcceptedAsync();

        await WaitUntilAsync(() => monitor.Status().ProtocolErrors != 0);

        // Send a second valid stale Hello as a barrier so ProcessReceived for the
        // malformed frame has definitely exited before we inspect the node state.
        using var barrier = ZLinkRecordCodec.Encode(
            ZLinkRecordKind.Service,
            ZLinkServiceWireCodec.EncodeRouteAdmission(
                WireCommand.Hello,
                "mesh",
                endpoint,
                7,
                1,
                new Dictionary<string, uint>(),
                objectRole: (byte)ZLinkMeshNodeObjectRole.Server
            )
        );
        await peer.Send().Message(barrier).Async().EnsureAcceptedAsync();

        using var response = Received.Create();
        await WaitUntilAsync(() => peer.Recv(response, RecvFlags.DontWait));
        Assert.NotEqual(MeshNodeState.Error, owner.Status().State);
    }
}
