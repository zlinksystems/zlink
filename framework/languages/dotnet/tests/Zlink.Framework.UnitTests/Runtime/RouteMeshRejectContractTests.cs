using Google.Protobuf;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;
using WireCommand = Zlink.Framework.Runtime.Protocol.ServiceWireV1.ServiceRecord.CommandOneofCase;
using Systems.Zlink.Framework.Runtime.Protocol;
using Zlink.Framework.Runtime.Service;

namespace Zlink.Framework.UnitTests;

public sealed partial class StatefulServiceRuntimeTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RouteMeshRejectsIncompatibleHelloOnItsSourceRoute(bool incompatibleVersion)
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
        using var hello = Message.From(header);
        await peer.Send().Message(hello).Async().EnsureAcceptedAsync();

        using var response = Received.Create();
        await WaitUntilAsync(() => peer.Recv(response, RecvFlags.DontWait));
        Assert.Equal(ReceivedMessageType.Raw, response.MessageType);
        var record = Pb.ServiceRecord.Parser.ParseFrom(Assert.Single(response.Parts).AsReadOnlySpan());
        Assert.Equal(WireCommand.Reject, record.CommandCase);
        Assert.Equal(
            incompatibleVersion
                ? Pb.RejectReason.ProtocolVersionUnsupported
                : Pb.RejectReason.TopologyMismatch,
            record.Reject.Reason
        );
        Assert.Equal(0U, owner.Status().AdmittedPeerCount);
    }
}
