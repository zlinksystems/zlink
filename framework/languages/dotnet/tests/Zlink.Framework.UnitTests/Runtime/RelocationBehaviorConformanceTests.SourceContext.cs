using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class RelocationBehaviorConformanceTests
{
    [Fact]
    public async Task DelayedSourceLeaveCannotUseRetiredContextAfterActorReturns()
    {
        using var flow = Environment.GetEnvironmentVariable(
            RelocationBehaviorHost.FlowPathEnvironmentVariable
        )
            is { } flowPath
            ? new TestHostMessageFlowListener(flowPath)
            : null;
        var timeout = TimeSpan.FromSeconds(15);
        var actorId = $"returning-actor-{Guid.NewGuid():N}";
        var outboundSpotId = $"outbound-spot-{Guid.NewGuid():N}";
        var returnSpotId = $"return-spot-{Guid.NewGuid():N}";
        const string returnSpotType = "behavior-return";
        var trace = new RelocationBehaviorTrace
        {
            CaptureNodes = ["source", "target"],
            RestoreNodes = ["target", "source"],
        };
        trace.ReleaseJoinHandler.SetResult();
        trace.ReleaseTargetLifecycle.SetResult();

        var locations = new RecordingLocationStore(new ZLinkInMemoryProviderLocationStore(), trace);
        var relocations = new SynchronizedRelocationStore();
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            locations,
            relocations,
            registerTargetSpot: true,
            spotType: returnSpotType
        );
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            locations,
            relocations,
            registerTargetSpot: true
        );
        var actorManager = source.Services.GetRequiredService<IZLinkActorManager>();
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await actorManager
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Timeout(timeout)
                .Async()
        );
        var state = source.Runtime.GetOrCreateActorState(actorId);
        var previous = Assert.IsAssignableFrom<IZLinkActorContext>(state.Context);
        var preparedJoin = previous.JoinEntrySpot(ZLinkMessage.Empty);

        var spots = source.Services.GetRequiredService<IZLinkSpotManager>();
        var outboundSpot = await spots
            .GetOrCreate(outboundSpotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Request(ZLinkMessage.Empty)
            .Timeout(timeout)
            .Async();
        Assert.Equal(target.LocalNodeRid, outboundSpot.Spot.NodeRid);
        var returnSpot = await spots
            .GetOrCreate(returnSpotId, returnSpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Request(ZLinkMessage.Empty)
            .Timeout(timeout)
            .Async();
        Assert.Equal(source.LocalNodeRid, returnSpot.Spot.NodeRid);

        var leaveStarted = new TaskCompletionSource<IZLinkActorContext>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var leaveOperations = new TaskCompletionSource<Exception?[]>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        trace.ObserveSourceLeave = async (actor, cancellationToken) =>
        {
            leaveStarted.SetResult(actor.Context);
            await trace.ReleaseSourceLeave.Task.WaitAsync(cancellationToken);
            leaveOperations.SetResult([
                Record.Exception(() => _ = actor.Context.BoundSession),
                Record.Exception(() => actor.Context.JoinSpot(outboundSpotId, ZLinkMessage.Empty)),
                Record.Exception(() => actor.Context.JoinEntrySpot(ZLinkMessage.Empty)),
                Record.Exception(preparedJoin.Defer),
            ]);
        };
        trace.OnTargetWork = (actor, _) =>
            actor.Context.JoinSpot(returnSpotId, ZLinkMessage.Empty).Timeout(timeout).Defer();

        var client = source.Services.GetRequiredService<IZLinkActorClient>();
        try
        {
            _ = await client
                .RequestToActor(actorId, new BeginBehaviorJoin(outboundSpotId))
                .Timeout(timeout)
                .Async<BehaviorAck>();
            Assert.Same(previous, await leaveStarted.Task.WaitAsync(timeout));
            await WaitUntilAsync(() => trace.JoinCompletions.Count == 1);
            await WaitForSteadyActorAuthorityAsync(locations, actorId);

            _ = await client
                .RequestToActor(actorId, new BehaviorWork("direct"))
                .Timeout(timeout)
                .Async<BehaviorAck>();
            await WaitUntilAsync(() => trace.JoinCompletions.Count == 2);
            await WaitForSteadyActorAuthorityAsync(locations, actorId);
            Assert.All(
                trace.JoinCompletions,
                completion =>
                    Assert.IsType<ZLinkActorJoinCompletion.Accepted>(completion.Completion)
            );
            var current = Assert.IsAssignableFrom<IZLinkActorContext>(state.Context);
            Assert.NotSame(previous, current);
            Assert.Equal(actorId, previous.ActorId);
            Assert.Equal(created.Actor.ObjectGeneration, current.ObjectGeneration);
            Assert.Equal(previous.ObjectGeneration, current.ObjectGeneration);
            Assert.Equal(returnSpotId, current.SpotId);
            Assert.False(leaveOperations.Task.IsCompleted);
            Assert.NotNull(current.BoundSession);
            Assert.NotNull(current.JoinEntrySpot(ZLinkMessage.Empty));
        }
        finally
        {
            trace.ReleaseSourceLeave.TrySetResult();
        }

        Assert.All(
            await leaveOperations.Task.WaitAsync(timeout),
            error =>
                Assert.Equal(
                    ZLinkFrameworkErrorKind.Unavailable,
                    Assert.IsType<ZLinkFrameworkException>(error).Kind
                )
        );
    }
}
