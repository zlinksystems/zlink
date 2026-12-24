using Microsoft.Extensions.DependencyInjection;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Identifiers;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class HostRelocationSealStageTests
{
    [Theory]
    [InlineData(false, false, false)]
    [InlineData(false, true, false)]
    [InlineData(true, false, false)]
    [InlineData(true, true, false)]
    [InlineData(false, true, true)]
    public async Task Relocated_host_allows_late_relocation_target(
        bool boundSession,
        bool nextRidIsSmaller,
        bool unavailablePeer
    )
    {
        var targetName = nextRidIsSmaller ? "aaa" : "zzz";
        var trace = new RelocationBehaviorTrace
        {
            CaptureNodes = ["source"],
            RestoreNodes = [targetName],
        };
        trace.ReleaseJoinHandler.TrySetResult();
        trace.ReleaseTargetLifecycle.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();
        trace.ReleaseSealStageWork.TrySetResult();
        var store = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        await using var middle = await RelocationBehaviorHost.StartAsync(
            "source", trace, store, roots, true, relocateSpots: true
        );
        _ = await middle.Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate("zone-2", RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Async();
        var actorId = $"late-target-{Guid.NewGuid():N}";
        _ = await middle.Services.GetRequiredService<IZLinkActorManager>()
            .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Request(new BehaviorCreate(7))
            .Async();
        var handler = new SealStageHandler();
        await using var first = await RelocationBehaviorHost.StartAsync(
            "first", trace, store, roots, false, streamHandler: handler
        );
        using (var ready = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
            await Task.WhenAll(
                WaitForReadyPeersAsync(first.Services, 1, ready.Token),
                WaitForReadyPeersAsync(middle.Services, 1, ready.Token)
            );
        await using var connector = CreateBoundMemberConnector(first.Services);
        SealStageSessionInfo? before = null;
        if (boundSession)
        {
            await connector.Connect.Async();
            await connector.Send(new SealStageBind(actorId)).Async();
            await handler.Bound.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await connector.Request(new BeginBehaviorJoin("zone-2")).Async<BehaviorAck>();
            await trace.WaitAsync("publicJoinCompleted");
            before = await connector.Request(new SealStageSessionInfoRequest()).Async<SealStageSessionInfo>();
        }
        var firstLifecycle = first.Services.GetRequiredService<IZLinkFrameworkRuntime>();
        Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, (await RelocateForHostReadyAsync(firstLifecycle)).Outcome);
        Assert.True(first.Runtime.DrainAdmission.IsSealed);
        if (unavailablePeer)
            first.Runtime.DrainAdmission.ClaimShutdown();

        await using var next = await RelocationBehaviorHost.StartAsync(
            targetName, trace, store, roots, true, relocateSpots: true
        );
        Assert.Equal(nextRidIsSmaller, ZLinkRoutingIdOrder.Instance.Compare(next.LocalNodeRid, first.LocalNodeRid) < 0);
        await WaitUntilAsync(() => HasHostReadyRoute(middle, next));
        if (unavailablePeer)
            Assert.False(HasHostReadyRoute(next, first));

        var result = await RelocateForHostReadyAsync(middle.Services.GetRequiredService<IZLinkFrameworkRuntime>());
        Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, result.Outcome);
        if (!unavailablePeer)
            await WaitUntilAsync(() => HasHostReadyRoute(next, first) && HasHostReadyRoute(first, next));
        if (boundSession)
        {
            var pushed = WaitForPushAsync(connector, "late-target");
            await connector.Send(new SealStageWork("late-target")).Async();
            await pushed.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(before, await connector.Request(new SealStageSessionInfoRequest()).Async<SealStageSessionInfo>());
            Assert.False(handler.Disconnected.Task.IsCompleted);
            await connector.Close.Async();
        }
        var stopped = await firstLifecycle.ShutdownAsync(TimeSpan.FromSeconds(10)).AsTask().WaitAsync(TimeSpan.FromSeconds(15));
        Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, stopped.Outcome);
        Assert.True(first.Runtime.DrainAdmission.IsSealedForShutdown);
    }

    private static bool HasHostReadyRoute(RelocationBehaviorHost host, RelocationBehaviorHost peer) =>
        host.Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName).Node
            .ObservePeerRoute(peer.LocalNodeRid).ReadyGeneration != 0;

    private static Task<ZLinkFrameworkRelocationResult> RelocateForHostReadyAsync(IZLinkFrameworkRuntime runtime) =>
        runtime.RelocateAsync(new ZLinkFrameworkRelocationOptions
        {
            Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
            Deadline = TimeSpan.FromSeconds(10),
        }).AsTask().WaitAsync(TimeSpan.FromSeconds(15));
}
