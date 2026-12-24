using System.Collections.Concurrent;
using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Systems.Zlink;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Streams;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Streams;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class JoinPostCommitCallbackFailureTests
{
    [Fact]
    public async Task Target_OnJoinedActor_failure_keeps_accepted_and_finishes_publication()
    {
        var failure = new InvalidOperationException("target OnJoinedActor failed");
        var callbackFailures = new ConcurrentQueue<Exception>();
        var trace = new RelocationBehaviorTrace();
        trace.OnTargetJoined = _ => ValueTask.FromException(failure);
        trace.ReleaseJoinHandler.SetResult();
        trace.ReleaseTargetLifecycle.SetResult();
        trace.ReleaseSourceLeave.SetResult();
        var transport = new CanonicalRelocationTransportProbe(trace);
        var locationStore = new RecordingLocationStore(
            new ZLinkInMemoryProviderLocationStore(),
            trace
        );
        var relocationStore = new SynchronizedRelocationStore();
        var actorId = $"joined-failure-{Guid.NewGuid():N}";
        var targetSpotId = $"joined-failure-spot-{Guid.NewGuid():N}";
        trace.ActorId = actorId;

        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            locationStore,
            relocationStore,
            registerTargetSpot: false
        );
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Async()
        );
        await BindSessionAsync(source, created.Actor);
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            locationStore,
            relocationStore,
            registerTargetSpot: true,
            canonicalTransportProbe: transport
        );
        target.Runtime.ErrorSink.UnhandledCallbackException += callbackFailures.Enqueue;
        await WaitForPeersAsync(source, target);
        await CreateTargetSpotAsync(source, target, targetSpotId);

        await JoinAsync(source, actorId, targetSpotId);
        await trace.WaitAsync("publicJoinCompleted");
        Assert.Contains(failure, callbackFailures);
        Assert.IsType<ZLinkActorJoinCompletion.Accepted>(
            Assert.Single(trace.JoinCompletions).Completion
        );
        await target.Runtime.WaitForAcceptedActorHandoffsAsync(CancellationToken.None);
        await AssertPublishedAsync(locationStore, actorId, target.LocalNodeRid, transport);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(int.MaxValue)]
    public async Task Target_OnJoinedActor_failures_keep_the_actor_in_the_target_spot(int failures)
    {
        var trace = new RelocationBehaviorTrace();
        var calls = 0;
        trace.OnTargetJoined = _ =>
            Interlocked.Increment(ref calls) <= failures
                ? ValueTask.FromException(
                    new InvalidOperationException("target OnJoinedActor failed")
                )
                : ValueTask.CompletedTask;
        trace.ReleaseJoinHandler.SetResult();
        trace.ReleaseTargetLifecycle.SetResult();
        trace.ReleaseSourceLeave.SetResult();
        var locationStore = new RecordingLocationStore(
            new ZLinkInMemoryProviderLocationStore(),
            trace
        );
        var relocationStore = new SynchronizedRelocationStore();
        var actorId = $"joined-failures-{Guid.NewGuid():N}";
        var targetSpotId = $"joined-failures-spot-{Guid.NewGuid():N}";
        trace.ActorId = actorId;
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            locationStore,
            relocationStore,
            registerTargetSpot: false
        );
        _ = Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Async()
        );
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            locationStore,
            relocationStore,
            registerTargetSpot: true
        );
        await WaitForPeersAsync(source, target);
        await CreateTargetSpotAsync(source, target, targetSpotId);

        var started = Stopwatch.GetTimestamp();
        await JoinAsync(source, actorId, targetSpotId);
        await trace.WaitAsync("publicJoinCompleted");
        var completedMs = Stopwatch.GetElapsedTime(started).TotalMilliseconds;
        var completion = Assert.Single(trace.JoinCompletions).Completion;
        var reply = await target
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new BehaviorWork("after-join"))
            .Timeout(TimeSpan.FromSeconds(5))
            .Async<BehaviorAck>();
        await Task.Delay(500);
        var authority = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await new ZLinkProviderLocationRepository(locationStore).ReadAuthorityAsync(
                ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
            )
        );
        Assert.True(
            ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(
                authority.Snapshot.Payload.Span,
                out var payload
            )
        );
        var line =
            $"@@join remote failures={(failures == 1 ? "once" : "always")} completion={completion.GetType().Name} afterMs={completedMs:F0} onJoined={Volatile.Read(ref calls)} next={reply.Marker} store={(payload.CurrentSpotId == targetSpotId ? "target" : payload.CurrentSpotId)} delivered=[{string.Join(", ", trace.DeliveredMarkers)}] leave={trace.Events.Count(static item => item.Contains("Leave", StringComparison.Ordinal))}";
        if (Environment.GetEnvironmentVariable("DREP_OUT") is { Length: > 0 } path)
            File.AppendAllText(path, line + "\n");
        Assert.IsType<ZLinkActorJoinCompletion.Accepted>(completion);
        Assert.Equal(1, Volatile.Read(ref calls));
        Assert.Equal(targetSpotId, payload.CurrentSpotId);
    }

    [Fact]
    public async Task Completion_callback_failure_keeps_accepted_and_finishes_publication()
    {
        var trace = new RelocationBehaviorTrace();
        trace.OnPublicJoinCompleted = _ =>
            ValueTask.FromException(new InvalidOperationException("completion callback failed"));
        trace.ReleaseJoinHandler.SetResult();
        trace.ReleaseTargetLifecycle.SetResult();
        trace.ReleaseSourceLeave.SetResult();
        var transport = new CanonicalRelocationTransportProbe(trace);
        var locationStore = new RecordingLocationStore(
            new ZLinkInMemoryProviderLocationStore(),
            trace
        );
        var relocationStore = new SynchronizedRelocationStore();
        var actorId = $"completion-failure-{Guid.NewGuid():N}";
        var targetSpotId = $"completion-failure-spot-{Guid.NewGuid():N}";
        trace.ActorId = actorId;

        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            locationStore,
            relocationStore,
            registerTargetSpot: false
        );
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Async()
        );
        await BindSessionAsync(source, created.Actor);
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            locationStore,
            relocationStore,
            registerTargetSpot: true,
            canonicalTransportProbe: transport
        );
        await WaitForPeersAsync(source, target);
        await CreateTargetSpotAsync(source, target, targetSpotId);

        await JoinAsync(source, actorId, targetSpotId);
        await trace.WaitAsync("publicJoinCompleted");
        Assert.IsType<ZLinkActorJoinCompletion.Accepted>(
            Assert.Single(trace.JoinCompletions).Completion
        );
        await target.Runtime.WaitForAcceptedActorHandoffsAsync(CancellationToken.None);
        await AssertPublishedAsync(locationStore, actorId, target.LocalNodeRid, transport);
    }

    private static async Task BindSessionAsync(RelocationBehaviorHost source, ActorRef actor)
    {
        var stream = new RelocationBehaviorStream(
            RoutingId.From($"join-callback-session-{Guid.NewGuid():N}")
        );
        var session = new ZLinkSessionContext(
            source.Runtime,
            stream,
            new RelocationBehaviorSessionHandlers(),
            static () => ValueTask.CompletedTask,
            static _ => ValueTask.CompletedTask
        );
        _ = await session.Actors.BindAsync(actor);
    }

    private static async Task WaitForPeersAsync(
        RelocationBehaviorHost source,
        RelocationBehaviorHost target
    ) =>
        await WaitUntilAsync(() =>
            source
                .Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
                .Node.Status()
                .ActivePeerCount == 1
            && target
                .Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
                .Node.Status()
                .ActivePeerCount == 1
        );

    private static async Task WaitUntilAsync(Func<bool> predicate)
    {
        var deadline = Stopwatch.GetTimestamp() + Stopwatch.Frequency * 10;
        while (!predicate())
        {
            if (Stopwatch.GetTimestamp() >= deadline)
                throw new TimeoutException("The relocation test peers did not connect.");
            await Task.Delay(10);
        }
    }

    private static async Task CreateTargetSpotAsync(
        RelocationBehaviorHost source,
        RelocationBehaviorHost target,
        string targetSpotId
    )
    {
        var spot = await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(targetSpotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Request(ZLinkMessage.Empty)
            .Async();
        Assert.Equal(target.LocalNodeRid, spot.Spot.NodeRid);
    }

    private static async Task JoinAsync(
        RelocationBehaviorHost source,
        string actorId,
        string targetSpotId
    )
    {
        _ = await source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new BeginBehaviorJoin(targetSpotId))
            .Timeout(TimeSpan.FromSeconds(15))
            .Async<BehaviorAck>();
    }

    private static async Task AssertPublishedAsync(
        RecordingLocationStore locationStore,
        string actorId,
        RoutingId targetNodeRid,
        CanonicalRelocationTransportProbe transport
    )
    {
        await transport.SessionRouteCompleted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var route = Assert.IsType<ZLinkServiceWireCodec.SessionRelocationRouteRecord>(
            transport.SessionRoute
        );
        Assert.Equal(targetNodeRid, route.Route.TargetNodeRid);

        var authority = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await new ZLinkProviderLocationRepository(locationStore).ReadAuthorityAsync(
                ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
            )
        );
        Assert.Equal(targetNodeRid, authority.Snapshot.Allocation.Descriptor.Rid);
        Assert.False(
            ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(authority.Snapshot, out _)
        );
    }
}
