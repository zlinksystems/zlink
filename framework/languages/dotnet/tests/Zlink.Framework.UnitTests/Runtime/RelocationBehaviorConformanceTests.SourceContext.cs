using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Host;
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
        var previousContext = new TaskCompletionSource<IZLinkActorContext>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var actorContexts = new ConcurrentQueue<IZLinkActorContext>();
        trace.OnActorContextCreated = context =>
        {
            actorContexts.Enqueue(context);
            previousContext.TrySetResult(context);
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
        var actorManager = source.Services.GetRequiredService<IZLinkActorManager>();
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await actorManager
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Timeout(timeout)
                .Async()
        );
        Assert.Equal(source.LocalNodeRid, created.Actor.NodeRid);
        var previous = await previousContext.Task.WaitAsync(timeout);
        var preparedJoin = previous.JoinEntrySpot(ZLinkMessage.Empty);

        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            locations,
            relocations,
            registerTargetSpot: true
        );
        await WaitForRelocationPeerPairAsync(source, target);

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
            await WaitUntilAsync(() =>
                actorContexts.Any(context => context.SpotId == returnSpotId)
            );
            var current = actorContexts.Last(context => context.SpotId == returnSpotId);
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

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ActorCreatedAgainElsewhereCanMoveToTheHostThatStillTracksTheOldOne(
        bool remoteJoin
    )
    {
        const string mesh = RelocationBehaviorHost.MeshName;
        const string returnSpotType = "behavior-return";
        var actorId = $"recreated-actor-{Guid.NewGuid():N}";
        var returnSpotId = $"return-spot-{Guid.NewGuid():N}";
        var trace = new RelocationBehaviorTrace
        {
            CaptureNodes = ["source", "target"],
            RestoreNodes = ["target", "source"],
            ExpectedDeliveryNode = "source",
        };
        trace.ReleaseJoinHandler.SetResult();
        trace.ReleaseSourceLeave.SetResult();
        trace.ReleaseTargetLifecycle.SetResult();
        var store = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(store);
        var relocations = new SynchronizedRelocationStore();
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            relocations,
            registerTargetSpot: true,
            spotType: returnSpotType
        );
        await WaitUntilAsync(() => source.Runtime.IsOwnerAdmissionOpen, RecordTimeout);
        var first = await CreateActorAsync(source);
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            relocations,
            registerTargetSpot: true
        );
        await WaitUntilAsync(
            () =>
                target.Runtime.IsOwnerAdmissionOpen
                && source.Runtime.GetMeshNodeRuntime(mesh).Node.Status().ActivePeerCount == 1
                && target.Runtime.GetMeshNodeRuntime(mesh).Node.Status().ActivePeerCount == 1,
            RecordTimeout
        );
        if (remoteJoin)
            await source
                .Services.GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate(returnSpotId, returnSpotType)
                .InMesh(mesh)
                .Request(ZLinkMessage.Empty)
                .Timeout(RecordTimeout)
                .Async();

        await RelocateAsync(source, target);
        Assert.True(target.Runtime.TryGetActorState(actorId, out var moved));
        Assert.True(
            await target
                .Services.GetRequiredService<IZLinkActorManager>()
                .DestroyAsync(moved.NativeActorRef!.Value.ToNative(mesh))
        );
        // The second Actor with this ID is created on the target only.
        source
            .Services.GetRequiredService<IZLinkRouteMeshRuntimeOptions>()
            .Mesh(mesh)
            .PlacementWeight = 0;
        await WaitUntilAsync(
            async () => (await ReadDescriptorAsync(source)).PlacementWeight == 0,
            RecordTimeout
        );
        var second = await CreateActorAsync(target);
        Assert.True(first.ObjectGeneration < second.ObjectGeneration);

        if (remoteJoin)
        {
            await target
                .Services.GetRequiredService<IZLinkActorClient>()
                .RequestToActor(actorId, new BeginBehaviorJoin(returnSpotId))
                .Timeout(RecordTimeout)
                .Async<BehaviorAck>();
            await WaitUntilAsync(() => !trace.JoinCompletions.IsEmpty, RecordTimeout);
            Assert.IsType<ZLinkActorJoinCompletion.Accepted>(
                Assert.Single(trace.JoinCompletions).Completion
            );
        }
        else
            await RelocateAsync(target, source);

        await source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new BehaviorWork("direct"))
            .Timeout(RecordTimeout)
            .Async<BehaviorAck>();
        await WaitForRecordedActorAuthorityAsync(source.Runtime, repository, actorId);

        async Task<ActorRef> CreateActorAsync(RelocationBehaviorHost host)
        {
            var created = Assert.IsType<ZLinkActorCreateResult.Created>(
                await host
                    .Services.GetRequiredService<IZLinkActorManager>()
                    .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                    .InMesh(mesh)
                    .Request(new BehaviorCreate(7))
                    .Timeout(RecordTimeout)
                    .Async()
            );
            Assert.Equal(host.LocalNodeRid, created.Actor.NodeRid);
            return created.Actor;
        }

        async Task<ZLinkMeshNodeDescriptor> ReadDescriptorAsync(RelocationBehaviorHost host) =>
            Assert.Single(
                (await repository.ListMeshNodesAsync(mesh, new ZLinkPageRequest(100))).Items,
                descriptor => descriptor.Rid == host.LocalNodeRid
            );

        async Task RelocateAsync(RelocationBehaviorHost from, RelocationBehaviorHost to)
        {
            Assert.True(from.Runtime.TryGetActorState(actorId, out var actor));
            Assert.Equal(
                ZLinkStandaloneActorRelocationResult.Committed,
                await from.Runtime.StandaloneActorRelocationRuntime.RelocateSourceAsync(
                    actor,
                    await ReadDescriptorAsync(to),
                    DateTimeOffset.UtcNow + RecordTimeout,
                    CancellationToken.None
                )
            );
            await WaitForSteadyActorAuthorityAsync(store, actorId);
        }
    }
}
