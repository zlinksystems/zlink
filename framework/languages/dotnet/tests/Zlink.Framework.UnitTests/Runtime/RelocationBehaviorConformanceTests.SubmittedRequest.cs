using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Backend.DotNet.Wrappers;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class RelocationBehaviorConformanceTests
{
    [Fact]
    public async Task Submitted_remote_actor_request_is_unavailable_after_disconnect_and_missing_actor_is_not_found()
    {
        var timeout = TimeSpan.FromSeconds(15);
        var actorId = $"disconnected-actor-{Guid.NewGuid():N}";
        var trace = new RelocationBehaviorTrace { ActorId = actorId };
        var locationStore = new RecordingLocationStore(
            new ZLinkInMemoryProviderLocationStore(),
            trace
        );
        var relocationStore = new SynchronizedRelocationStore();
        await using var owner = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            locationStore,
            relocationStore,
            registerTargetSpot: false
        );
        await WaitUntilAsync(() => owner.Runtime.IsOwnerAdmissionOpen);
        Assert.IsType<ZLinkActorCreateResult.Created>(
            await owner
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Timeout(timeout)
                .Async()
        );
        await using var requester = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            locationStore,
            relocationStore,
            registerTargetSpot: true
        );
        var node = requester.Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName).Node;
        await WaitUntilAsync(() => node.Status().ActivePeerCount == 1);
        var client = requester.Services.GetRequiredService<IZLinkActorClient>();
        try
        {
            var missing = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                client
                    .RequestToActor($"missing-{actorId}", new BehaviorWork("missing"))
                    .Timeout(timeout)
                    .Async<BehaviorAck>()
                    .AsTask()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.NotFound, missing.Kind);

            var request = client
                .RequestToActor(actorId, new BeginBehaviorJoin("unused-spot"))
                .Timeout(timeout)
                .Async<BehaviorAck>()
                .AsTask();
            // The remote handler holds the submitted request while its connection ends.
            await trace.WaitAsync("relocationRequested");
            var peer = Assert.Single(
                node.MeshPeers(),
                candidate => candidate.State == MeshPeerState.Admitted
            );
            Assert
                .IsType<ZLinkBackendSpotNodeWrapper>(node)
                .NativeNode.DisconnectPeer(peer.RoutingId);

            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                request.WaitAsync(timeout)
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
        }
        finally
        {
            trace.ReleaseJoinHandler.TrySetResult();
        }
    }
}
