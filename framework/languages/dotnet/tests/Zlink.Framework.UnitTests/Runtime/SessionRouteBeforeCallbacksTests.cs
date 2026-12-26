using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Systems.Zlink;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Streams;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Streams;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class SessionRouteBeforeCallbacksTests
{
    [Fact]
    public async Task Direct_remote_join_sends_command44_before_callbacks_and_dispatch_opening()
    {
        var trace = new RelocationBehaviorTrace { ExpectedDeliveryNode = "target" };
        var routeGate = Signal();
        var releaseRoute = Signal();
        var eventsAtRouteSend = new List<string>();
        bool? dispatchOpenAtRouteSend = null;
        bool? committedRoutePresentAtSend = null;
        var reportedFailures = new ConcurrentQueue<Exception>();

        var transport = new CanonicalRelocationTransportProbe(trace);
        var locationStore = new RecordingLocationStore(
            new ZLinkInMemoryProviderLocationStore(),
            trace
        );
        var relocationStore = new SynchronizedRelocationStore();
        var actorId = $"route-order-actor-{Guid.NewGuid():N}";
        var targetSpotId = $"route-order-spot-{Guid.NewGuid():N}";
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
                .Request(new BehaviorCreate(11))
                .Async()
        );
        var (session, stream) = await BindSessionAsync(source, created.Actor);
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            locationStore,
            relocationStore,
            registerTargetSpot: true,
            canonicalTransportProbe: transport
        );
        target.Runtime.ErrorSink.UnhandledCallbackException += reportedFailures.Enqueue;

        transport.OnRouteSessionRelocation = (barrier, ownerRid, route, ct) =>
        {
            var handoffId = DecodeRelocationId(route.RelocationId).ToString("N");
            trace.Record("command44");
            eventsAtRouteSend.AddRange(trace.Events);
            if (target.Runtime.TryGetActorState(actorId, out var targetState))
            {
                dispatchOpenAtRouteSend = targetState.Handoff.IsTargetDispatchOpen(handoffId);
                committedRoutePresentAtSend = targetState.TryGetCommittedRelocationSessionRoute(
                    handoffId,
                    out _
                );
            }
            routeGate.TrySetResult();
            return new ValueTask(ForwardAfterGateAsync());

            async Task ForwardAfterGateAsync()
            {
                await releaseRoute.Task.WaitAsync(ct);
                await barrier
                    .RouteSessionRelocationAsync(ownerRid, route, ct)
                    .ConfigureAwait(false);
            }
        };

        await WaitForPeersAsync(source, target);
        await CreateTargetSpotAsync(source, target, targetSpotId);

        var join = source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new BeginBehaviorJoin(targetSpotId))
            .Timeout(TimeSpan.FromSeconds(15))
            .Async<BehaviorAck>()
            .AsTask();
        Task<BehaviorAck>? queuedFollowUp = null;
        try
        {
            await trace.WaitAsync("relocationRequested");
            trace.ReleaseJoinHandler.TrySetResult();
            _ = await join.WaitAsync(TimeSpan.FromSeconds(15));

            await routeGate.Task.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.DoesNotContain("targetLifecycleStarted", eventsAtRouteSend);
            Assert.DoesNotContain("targetLifecycleCompleted", eventsAtRouteSend);
            Assert.DoesNotContain("sourceMembershipLeaveSubmitted", eventsAtRouteSend);
            Assert.DoesNotContain("publicJoinCompleted", eventsAtRouteSend);
            Assert.Equal(false, dispatchOpenAtRouteSend);
            Assert.Equal(true, committedRoutePresentAtSend);

            // Queue follow-up work before lifecycle callbacks finish and dispatch opens.
            queuedFollowUp = target
                .Services.GetRequiredService<IZLinkActorClient>()
                .RequestToActor(actorId, new BehaviorWork("direct"))
                .Timeout(TimeSpan.FromSeconds(15))
                .Async<BehaviorAck>()
                .AsTask();
            Assert.False(queuedFollowUp.IsCompleted);

            releaseRoute.TrySetResult();
            await trace.WaitAsync("targetLifecycleStarted");
            Assert.False(queuedFollowUp.IsCompleted);
            trace.ReleaseTargetLifecycle.TrySetResult();
            trace.ReleaseSourceLeave.TrySetResult();

            await trace.WaitAsync("publicJoinCompleted");
            var workReply = await queuedFollowUp.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal("direct", workReply.Marker);
            Assert.IsType<ZLinkActorJoinCompletion.Accepted>(
                Assert.Single(trace.JoinCompletions).Completion
            );

            var events = trace.Events.ToArray();
            AssertBefore(events, "command44", "targetLifecycleStarted");
            AssertBefore(events, "command44", "targetLifecycleCompleted");
            AssertBefore(events, "command44", "sourceMembershipLeaveSubmitted");
            AssertBefore(events, "command44", "publicJoinCompleted");
            AssertBefore(events, "command44", "directWorkAdmitted");

            await target.Runtime.WaitForAcceptedActorHandoffsAsync(CancellationToken.None);
            await WaitUntilAsync(() =>
                source.Runtime.TryGetSessionActorBinding(actorId, session, out var binding)
                && binding.AppliedCanonicalRelocationRoute is not null
            );
            Assert.Empty(reportedFailures);
            Assert.NotNull(stream);
        }
        finally
        {
            releaseRoute.TrySetResult();
            trace.ReleaseJoinHandler.TrySetResult();
            trace.ReleaseTargetLifecycle.TrySetResult();
            trace.ReleaseSourceLeave.TrySetResult();
            await join;
            if (queuedFollowUp is not null)
            {
                try
                {
                    _ = await queuedFollowUp;
                }
                catch
                {
                    // Cleanup only; the test body asserts the real outcome.
                }
            }
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Direct_remote_join_keeps_accepted_and_opens_dispatch_when_command44_fails(
        bool faultAsynchronously
    )
    {
        var injected = new InvalidOperationException(
            faultAsynchronously ? "async command 44 failure" : "sync command 44 failure"
        );
        var reportedFailures = new ConcurrentQueue<Exception>();
        var trace = new RelocationBehaviorTrace { ExpectedDeliveryNode = "target" };
        trace.ReleaseJoinHandler.SetResult();
        trace.ReleaseTargetLifecycle.SetResult();
        trace.ReleaseSourceLeave.SetResult();

        var transport = new CanonicalRelocationTransportProbe(trace);
        var locationStore = new RecordingLocationStore(
            new ZLinkInMemoryProviderLocationStore(),
            trace
        );
        var relocationStore = new SynchronizedRelocationStore();
        var actorId = $"route-fail-actor-{Guid.NewGuid():N}";
        var targetSpotId = $"route-fail-spot-{Guid.NewGuid():N}";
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
                .Request(new BehaviorCreate(17))
                .Async()
        );
        _ = await BindSessionAsync(source, created.Actor);
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            locationStore,
            relocationStore,
            registerTargetSpot: true,
            canonicalTransportProbe: transport
        );
        target.Runtime.ErrorSink.UnhandledCallbackException += reportedFailures.Enqueue;

        transport.OnRouteSessionRelocation = (_, _, _, _) =>
        {
            trace.Record("command44-attempt");
            if (!faultAsynchronously)
                throw injected;
            return FaultAsync();

            async ValueTask FaultAsync()
            {
                await Task.Yield();
                throw injected;
            }
        };

        await WaitForPeersAsync(source, target);
        await CreateTargetSpotAsync(source, target, targetSpotId);

        _ = await source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new BeginBehaviorJoin(targetSpotId))
            .Timeout(TimeSpan.FromSeconds(15))
            .Async<BehaviorAck>();

        await trace.WaitAsync("publicJoinCompleted");
        Assert.IsType<ZLinkActorJoinCompletion.Accepted>(
            Assert.Single(trace.JoinCompletions).Completion
        );
        Assert.Contains("command44-attempt", trace.Events);

        var reply = await target
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new BehaviorWork("direct"))
            .Timeout(TimeSpan.FromSeconds(10))
            .Async<BehaviorAck>();
        Assert.Equal("direct", reply.Marker);

        await target.Runtime.WaitForAcceptedActorHandoffsAsync(CancellationToken.None);
        Assert.Contains(injected, reportedFailures);

        var authority = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await new ZLinkProviderLocationRepository(locationStore).ReadAuthorityAsync(
                ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
            )
        );
        Assert.Equal(target.LocalNodeRid, authority.Snapshot.Allocation.Descriptor.Rid);
        Assert.False(
            ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(authority.Snapshot, out _)
        );
    }

    private static async Task<(
        ZLinkSessionContext Session,
        RelocationBehaviorStream Stream
    )> BindSessionAsync(RelocationBehaviorHost source, ActorRef actor)
    {
        var stream = new RelocationBehaviorStream(
            RoutingId.From($"route-order-session-{Guid.NewGuid():N}")
        );
        var session = new ZLinkSessionContext(
            source.Runtime,
            stream,
            new RelocationBehaviorSessionHandlers(),
            static () => ValueTask.CompletedTask,
            static _ => ValueTask.CompletedTask
        );
        _ = await session.Actors.BindAsync(actor);
        return (session, stream);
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
                throw new TimeoutException("The relocation test condition was not reached.");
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

    private static Guid DecodeRelocationId(ZLinkServiceWireCodec.RelocationWireId id)
    {
        Span<byte> bytes = stackalloc byte[16];
        BinaryPrimitives.WriteUInt64BigEndian(bytes[..8], id.High);
        BinaryPrimitives.WriteUInt64BigEndian(bytes[8..], id.Low);
        return new Guid(bytes, bigEndian: true);
    }

    private static void AssertBefore(IReadOnlyList<string> events, string first, string second)
    {
        var firstIndex = IndexOf(events, first);
        var secondIndex = IndexOf(events, second);
        Assert.True(firstIndex >= 0, $"Missing event '{first}' in [{string.Join(", ", events)}].");
        Assert.True(
            secondIndex >= 0,
            $"Missing event '{second}' in [{string.Join(", ", events)}]."
        );
        Assert.True(
            firstIndex < secondIndex,
            $"Expected '{first}' (index {firstIndex}) before '{second}' (index {secondIndex}) in [{string.Join(", ", events)}]."
        );
    }

    private static int IndexOf(IReadOnlyList<string> events, string target)
    {
        for (var i = 0; i < events.Count; i++)
        {
            if (string.Equals(events[i], target, StringComparison.Ordinal))
                return i;
        }
        return -1;
    }

    private static TaskCompletionSource Signal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);
}
