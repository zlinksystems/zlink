using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Service;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests;

public sealed partial class CanonicalActorJoinIngressReplyTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ActorLeftWithoutSourceRuntimeReportsProtocolError(bool registerTarget)
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(context, "mesh");
        await using var recipient = new ZLinkManagedMeshNode(context, "mesh");
        var suffix = Guid.NewGuid().ToString("N");
        source.SetRoutingId(RoutingId.From("actor-left-source"));
        recipient.SetRoutingId(RoutingId.From("actor-left-recipient"));
        source.SetBind($"inproc://actor-left-source-{suffix}");
        var endpoint = $"inproc://actor-left-recipient-{suffix}";
        recipient.SetBind(endpoint);
        await using var monitor = recipient.OpenMonitor();
        source.Start();
        recipient.Start();
        if (registerTarget)
        {
            recipient.SetCanonicalRelocationTarget(
                new ZLinkCanonicalRelocationTargetOwner(
                    recipient.RoutingId,
                    recipient.Status().LifecycleGeneration,
                    new ZLinkDrainAdmissionGate(),
                    new(),
                    "mesh"
                )
            );
        }

        source.ConnectPeer(endpoint, recipient.RoutingId);
        await WaitUntilAsync(() =>
            source.Status().AdmittedPeerCount == 1 && recipient.Status().AdmittedPeerCount == 1
        );
        var protocolErrors = monitor.Status().ProtocolErrors;
        await source.SendCanonicalActorLeftAsync(
            recipient.RoutingId,
            new Pb.ActorLeft
            {
                ActorId = "actor",
                ActorObjectGeneration = 1,
                PreviousMembershipSpotId = "previous-spot",
                PreviousMembershipSpotObjectGeneration = 1,
                CurrentAuthorityOwnerGeneration = 2,
            },
            CancellationToken.None
        );
        await WaitUntilAsync(() => monitor.Status().ProtocolErrors > protocolErrors);
        Assert.Equal(protocolErrors + 1, monitor.Status().ProtocolErrors);
        Assert.Equal(0UL, recipient.Status().PendingApplicationMessages);
    }
}
