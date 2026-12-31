using System.Threading.Channels;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Systems.Zlink.Stream.Connector;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Runtime;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Streams;

namespace Zlink.Framework.UnitTests.Runtime;

// E2E config 10 ST-E1C (P0): a sealed Session that receives no route update
// within SessionRelocationSealTimeout is closed, and an explicit reconnect
// binds the same Actor again. A late route update changes nothing.
public sealed partial class HostRelocationSealStageTests
{
    // The deadline starts when the seal is installed. Frames accepted before it
    // must drain within the deadline, or the seal is not answered.
    private static readonly TimeSpan SealTimeout = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan SealTimeoutWait = TimeSpan.FromSeconds(10);

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Lost_second_seal_reply_preserves_order_or_closes_once(bool abortFirst)
    {
        var trace = CreateSealTimeoutTrace();
        await RunBoundMemberRelocationAsync(
            trace,
            async context =>
            {
                var client = context.Connector;
                var first = await ChangeStateAsync(context, client, context.Source, 5);
                var closes = 0;
                using var subscription = client.OnDisconnected(
                    (_, _) =>
                    {
                        Interlocked.Increment(ref closes);
                        return ValueTask.CompletedTask;
                    }
                );
                var closed = ObserveDisconnected(client);
                var relocation = CreateSealTimeoutRelocation(context);
                var source = FindZone(context.Source);
                var route = await source.SealActorBoundSessionRouteForRetireAsync(
                    context.ActorId,
                    relocation,
                    context.Target.LocalNodeRid,
                    NodeGeneration(context.Target),
                    CancellationToken.None
                );
                Assert.True(route.IsBound);
                await DropOrderCheckReplyAsync(context, route, relocation);
                var pushes = new System.Collections.Concurrent.ConcurrentQueue<string>();
                var firstPush = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                var lastPush = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                using var received = client.On<BehaviorAck>(
                    (notice, _) =>
                    {
                        pushes.Enqueue(notice.Payload.Marker);
                        if (notice.Payload.Marker == "first")
                            firstPush.TrySetResult();
                        if (notice.Payload.Marker == "second")
                            lastPush.TrySetResult();
                        return ValueTask.CompletedTask;
                    }
                );
                // Actor pushes still flow while sealed. The opposite direction
                // waits for the matching abort or expires with the Session.
                await context.SendFromSessionNodeAsync("first");
                await firstPush.Task.WaitAsync(SealTimeoutWait);
                await client.Send(new SealStageWork("held")).Async();
                var info = await client
                    .Request(new SealStageSessionInfoRequest())
                    .Timeout(SealTimeoutWait)
                    .Async<SealStageSessionInfo>();
                Assert.Equal(first.Session, info);
                Assert.Equal("first", Assert.Single(pushes));
                if (abortFirst)
                {
                    await source.AbortActorBoundSessionRouteSealForRetireAsync(
                        context.ActorId,
                        route,
                        relocation,
                        CancellationToken.None
                    );
                    await client.Send(new SealStageWork("second")).Async();
                    await lastPush.Task.WaitAsync(SealTimeoutWait);
                    var after = await ChangeStateAsync(context, client, context.Source, 1);
                    Assert.Equal(first.Session, after.Session);
                    Assert.Equal(first.State.State + 1, after.State.State);
                    Assert.Equal(new[] { "first", "held", "second" }, pushes);
                    Assert.False(closed.IsCompleted);
                    Assert.Equal(0, Volatile.Read(ref closes));
                }
                else
                {
                    await AssertSealTimeoutClosedAsync(context, closed, first);
                    await AssertReconnectKeepsActorAsync(
                        context,
                        trace,
                        first,
                        context.Source,
                        "source",
                        relocation
                    );
                    Assert.Equal(1, Volatile.Read(ref closes));
                    Assert.Equal("first", Assert.Single(pushes));
                    Assert.DoesNotContain("sealStagePushed:held@source", trace.Events);
                }
            },
            sealTimeout: abortFirst ? null : SealTimeout
        );
    }

    private static async Task DropOrderCheckReplyAsync(
        BoundMemberRelocationContext context,
        ZLinkRemoteActorBoundSessionRoute route,
        ZLinkSessionRelocationContext relocation
    )
    {
        var node = context
            .Source.Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
            .Node.RequestOperations;
        var owner = route.NodeRid!.Value;
        var seal = ZLinkSessionRelocationWire.CreateSeal(
            context.ActorId,
            context.Source.LocalNodeRid,
            route,
            relocation,
            context.Target.LocalNodeRid,
            NodeGeneration(context.Target)
        );
        node.BeginSessionOrderCheck(owner, seal);
        var key = ZLinkManagedMeshNode.PendingSessionRelocationKey.Create(owner, seal);
        using var limit = new CancellationTokenSource(SealTimeoutWait);
        using var lost = CancellationTokenSource.CreateLinkedTokenSource(limit.Token);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var gate = node.ScheduleBindingSubmissionAsync(
            new ZLinkManagedMeshNode.BoundSessionOrderKey(
                context.ActorId,
                seal.Session.SessionOwnerNodeRid,
                seal.Session.SessionRid,
                route.BindingGeneration
            ),
            token => new ValueTask(release.Task.WaitAsync(token)),
            limit.Token
        );
        var check = node.SealSessionRelocationAsync(owner, seal, SealTimeoutWait, lost.Token)
            .AsTask();
        // Hold 42 until the returning 43 can be intercepted at the source. The
        // real Session owner processes both seals and writes both responses.
        try
        {
            Assert.True(node._pendingSessionRelocationSeals.TryGetValue(key, out var waiter));
            var intercepted = new ZLinkManagedMeshNode.PendingSessionRelocationSeal(
                waiter!.Fingerprint,
                seal
            );
            Assert.True(node._pendingSessionRelocationSeals.TryUpdate(key, intercepted, waiter));
            release.SetResult();
            await gate.WaitAsync(limit.Token);
            await intercepted.Completion.Task.WaitAsync(limit.Token);
            Assert.False(check.IsCompleted);
            lost.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => check);
            Assert.False(limit.IsCancellationRequested);
        }
        finally
        {
            release.TrySetResult();
            node._pendingSessionRelocationSeals.TryRemove(key, out _);
        }
    }

    [Fact]
    public async Task ST_E1C_seal_without_route_update_closes_session_and_reconnect_binds_same_actor()
    {
        var trace = CreateSealTimeoutTrace();
        await RunBoundMemberRelocationAsync(
            trace,
            async context =>
            {
                var first = await ChangeStateAsync(context, context.Connector, context.Source, 5);
                Assert.Equal(new SealTimeoutState(12, "source"), first.State);
                var originalBinding = await ReadSessionBindingAsync(context, first.Route);
                Assert.NotNull(originalBinding);
                var closed = ObserveDisconnected(context.Connector);

                // The source seals as if it relocated the Actor, but never does.
                var relocation = CreateSealTimeoutRelocation(context);
                var sealedRoute = await FindZone(context.Source)
                    .SealActorBoundSessionRouteForRetireAsync(
                        context.ActorId,
                        relocation,
                        context.Target.LocalNodeRid,
                        NodeGeneration(context.Target),
                        CancellationToken.None
                    );
                Assert.True(sealedRoute.IsBound, "The Session owner did not accept the seal.");
                await AssertSealTimeoutClosedAsync(context, closed, first);
                await trace.WaitAsync("targetDisconnected");
                Assert.False(
                    FindZone(context.Source)
                        .CaptureActorBoundSessionRouteForRetire(context.ActorId)
                        .IsBound
                );
                Assert.Equal(1, trace.Events.Count(value => value == "targetDisconnected"));

                await AssertReconnectKeepsActorAsync(
                    context,
                    trace,
                    first,
                    context.Source,
                    "source",
                    relocation,
                    async () =>
                    {
                        await context
                            .SessionServices.GetRequiredService<ZLinkFrameworkRuntime>()
                            .NotifyActorDisconnectedAsync(originalBinding, CancellationToken.None);
                        Assert.Equal(1, trace.Events.Count(value => value == "targetDisconnected"));
                    }
                );
            },
            sealTimeout: SealTimeout
        );
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ST_E1C_delayed_route_update_closes_session_and_reconnect_binds_relocated_actor(
        bool replaceBinding
    )
    {
        var trace = CreateSealTimeoutTrace();
        var targetBacklog = new SpotWideMemberSealCaptureTests.HandoffBacklogLoggerProvider();
        CommitResponseGateStore? commitStore = null;
        await RunBoundMemberRelocationAsync(
            trace,
            async context =>
            {
                var first = await ChangeStateAsync(context, context.Connector, context.Source, 5);
                Assert.Equal(new SealTimeoutState(12, "source"), first.State);
                var target = context.Target.Runtime;
                if (replaceBinding)
                {
                    trace.InitializeTarget = (_, _) =>
                    {
                        var state = target.GetOrCreateActorState(context.ActorId);
                        Assert.True(state.TryGetBoundSession(out var previous));
                        state.BindSession(
                            previous.SessionNodeRid,
                            RoutingId.From("replacement-session"),
                            "replacement",
                            previous.BindingGeneration + 1,
                            previous.ObjectGeneration,
                            previous.AuthorityOwnerGeneration,
                            previous.MeshName,
                            previous.TargetNodeGeneration,
                            previous.OwnerLeaseGeneration,
                            previous.SessionOwnerNodeGeneration,
                            sessionOwnerId: previous.SessionOwnerId,
                            sessionOwnerLeaseGeneration: previous.SessionOwnerLeaseGeneration
                        );
                        trace.Record("replacementBound");
                        return ValueTask.CompletedTask;
                    };
                }
                var closed = ObserveDisconnected(context.Connector);

                // The target sends the route update only after its commit
                // response, so holding the response delays the update.
                var relocation = context.StartRelocation();
                try
                {
                    await commitStore!.Committed.Task.WaitAsync(SealTimeoutWait);
                    // The transport must close while the target still holds its commit reply.
                    // The disconnect turn can finish only after the target resumes.
                    await closed.WaitAsync(SealTimeoutWait);
                    // The target must retain the notification before publishing the binding.
                    await targetBacklog
                        .WaitForBacklogAsync(context.ActorId)
                        .WaitAsync(SealTimeoutWait);
                    Assert.DoesNotContain("targetDisconnected", trace.Events);
                }
                finally
                {
                    commitStore?.Release.TrySetResult();
                }
                Assert.Equal(
                    ZLinkFrameworkRelocationOutcome.Relocated,
                    (await relocation.WaitAsync(SealTimeoutWait)).Outcome
                );
                await context.SessionLog.WaitAsync(LateRouteUpdate(context));
                await AssertSealTimeoutClosedAsync(context, closed, first);
                if (replaceBinding)
                {
                    Assert.Contains("replacementBound", trace.Events);
                    var state = target.GetOrCreateActorState(context.ActorId);
                    Assert.True(state.TryGetBoundSession(out var current));
                    Assert.Equal("replacement", current.BindingToken);
                    Assert.Equal(first.Route.BindingGeneration + 1, current.BindingGeneration);
                    Assert.DoesNotContain("targetDisconnected", trace.Events);
                    return;
                }
                await trace.WaitAsync("targetDisconnected");
                Assert.Equal(1, trace.Events.Count(value => value == "targetDisconnected"));
                Assert.False(
                    FindZone(context.Target)
                        .CaptureActorBoundSessionRouteForRetire(context.ActorId)
                        .IsBound
                );

                await AssertReconnectKeepsActorAsync(
                    context,
                    trace,
                    first,
                    context.Target,
                    "target",
                    CreateSealTimeoutRelocation(context)
                );
            },
            (inner, actorId, sourceRid) =>
                commitStore = new CommitResponseGateStore(
                    inner,
                    actorId,
                    snapshot => snapshot.Allocation.Descriptor.Rid != sourceRid
                ),
            SealTimeout,
            targetBacklog: targetBacklog
        );
    }

    private sealed record SealTimeoutBinding(
        SealStageSessionInfo Session,
        SealTimeoutState State,
        ZLinkRemoteActorBoundSessionRoute Route
    );

    private static RelocationBehaviorTrace CreateSealTimeoutTrace()
    {
        var trace = new RelocationBehaviorTrace
        {
            ConfigureTarget = spot =>
                spot.Handlers.AddActorPacket<SealTimeoutChangeHandler, BehaviorActor>(
                    nameof(SealTimeoutChange)
                ),
        };
        trace.ReleaseSealStageWork.TrySetResult();
        return trace;
    }

    private static async Task AssertSealTimeoutClosedAsync(
        BoundMemberRelocationContext context,
        Task closed,
        SealTimeoutBinding first
    )
    {
        await closed.WaitAsync(SealTimeoutWait);
        using var cleanupDeadline = new CancellationTokenSource(SealTimeoutWait);
        while (await ReadSessionBindingAsync(context, first.Route) is not null)
            await Task.Delay(TimeSpan.FromMilliseconds(5), cleanupDeadline.Token);
        Assert.Null(await ReadSessionBindingAsync(context, first.Route));
    }

    private static async Task AssertReconnectKeepsActorAsync(
        BoundMemberRelocationContext context,
        RelocationBehaviorTrace trace,
        SealTimeoutBinding first,
        RelocationBehaviorHost actorHost,
        string actorNode,
        ZLinkSessionRelocationContext relocation,
        Func<ValueTask>? onReconnected = null
    )
    {
        await using var client = CreateBoundMemberConnector(context.SessionServices);
        await client.Connect.Async();
        await client.Send(new SealStageBind(context.ActorId)).Async();
        var second = await ChangeStateAsync(context, client, actorHost, 0);
        Assert.Equal(
            (first.Session.ActorId, first.Session.Generation),
            (second.Session.ActorId, second.Session.Generation)
        );
        Assert.Equal(first.State with { Node = actorNode }, second.State);
        Assert.Equal(1, trace.ActorCreateCount);
        Assert.True(
            second.Route.BindingGeneration > first.Route.BindingGeneration,
            $"Binding generation {second.Route.BindingGeneration} after {first.Route.BindingGeneration}."
        );

        var closed = ObserveDisconnected(client);
        var before = await ReadSessionBindingAsync(context, second.Route);
        Assert.Null(FindCurrentOrRetiredBinding(context, first.Route));
        await SendLateRouteUpdateAsync(context, first.Route, relocation);
        await context.SessionLog.WaitAsync(
            LateRouteUpdate(context) + $"relocation={relocation.RelocationId}"
        );
        var after = await ReadSessionBindingAsync(context, second.Route);
        Assert.NotNull(before);
        Assert.NotNull(after);
        Assert.Equal(
            (before.BindingGeneration, before.Route),
            (after.BindingGeneration, after.Route)
        );
        Assert.Null(FindCurrentOrRetiredBinding(context, first.Route));
        Assert.False(closed.IsCompleted);

        // Pushes of one binding arrive in order, so the second one ends the wait
        // for another copy of the first. A reply takes a different path.
        var firstPush = WaitForPushAsync(client, "first-push");
        var secondPush = WaitForPushAsync(client, "second-push");
        await client.Send(new SealStageWork("first-push")).Async();
        await client.Send(new SealStageWork("second-push")).Async();
        await secondPush;
        await firstPush;
        Assert.Equal(2, client.ReceivedCount(nameof(BehaviorAck)));

        if (onReconnected is not null)
            await onReconnected();
        var last = await ChangeStateAsync(context, client, actorHost, 1);
        Assert.Equal(second.State with { State = second.State.State + 1 }, last.State);
    }

    private static Task WaitForPushAsync(IZlinkStreamConnector client, string marker) =>
        client
            .WaitFor<BehaviorAck>()
            .Where(push => push.Payload.Marker == marker)
            .Timeout(SealTimeoutWait)
            .Async()
            .AsTask();

    private static async Task<SealTimeoutBinding> ChangeStateAsync(
        BoundMemberRelocationContext context,
        IZlinkStreamConnector client,
        RelocationBehaviorHost actorHost,
        int amount
    )
    {
        var session = await client
            .Request(new SealStageSessionInfoRequest())
            .Timeout(SealTimeoutWait)
            .Async<SealStageSessionInfo>();
        var state = await client
            .Request(new SealTimeoutChange(amount))
            .Timeout(SealTimeoutWait)
            .Async<SealTimeoutState>();
        var route = FindZone(actorHost).CaptureActorBoundSessionRouteForRetire(context.ActorId);
        Assert.NotNull(await ReadSessionBindingAsync(context, route));
        return new SealTimeoutBinding(session, state, route);
    }

    // The target owns the update, so the Session owner accepts its sender.
    private static ValueTask SendLateRouteUpdateAsync(
        BoundMemberRelocationContext context,
        ZLinkRemoteActorBoundSessionRoute route,
        ZLinkSessionRelocationContext relocation
    ) =>
        context.Target.Runtime.RouteSessionRelocationAsync(
            RelocationBehaviorHost.MeshName,
            route.NodeRid!.Value,
            ZLinkSessionRelocationWire.CreateCommit(
                context.ActorId,
                new ZLinkPendingActorSessionRoute(
                    "late-route-update",
                    route,
                    new ZLinkBackendActorRef(
                        context.Target.LocalNodeRid,
                        context.ActorId,
                        route.ObjectGeneration
                    ),
                    route.AuthorityOwnerGeneration + 1,
                    TargetNodeGeneration: NodeGeneration(context.Target),
                    TargetOwnerLeaseGeneration: checked(
                        (ulong)context.Target.Runtime.LocationLifecycle!.OwnerToken.LeaseGeneration
                    ),
                    WireContext: relocation
                )
            ),
            CancellationToken.None
        );

    private static ZLinkSessionRelocationContext CreateSealTimeoutRelocation(
        BoundMemberRelocationContext context
    )
    {
        var owner = context.Source.Runtime.LocationLifecycle!.OwnerToken;
        return ZLinkSessionRelocationContext.Create(
            Guid.NewGuid(),
            owner.OwnerId,
            checked((ulong)owner.LeaseGeneration),
            context.Source.LocalNodeRid,
            NodeGeneration(context.Source),
            "seal-timeout"
        );
    }

    private static ulong NodeGeneration(RelocationBehaviorHost host) =>
        host.Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName).Node.LifecycleGeneration;

    private static ZLinkSpotActivation FindZone(RelocationBehaviorHost host) =>
        Assert.Single(
            host.Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName).Catalog.Spots,
            static spot => spot.SpotId == "zone-2"
        );

    private static ValueTask<ZLinkSessionBindingEntry?> ReadSessionBindingAsync(
        BoundMemberRelocationContext context,
        ZLinkRemoteActorBoundSessionRoute route
    ) =>
        context
            .SessionServices.GetRequiredService<ZLinkFrameworkRuntime>()
            .GetSessionActorBindingAsync(context.ActorId, route.BindingToken!);

    private static ZLinkSessionBindingEntry? FindCurrentOrRetiredBinding(
        BoundMemberRelocationContext context,
        ZLinkRemoteActorBoundSessionRoute route
    ) =>
        context
            .SessionServices.GetRequiredService<ZLinkFrameworkRuntime>()
            .GetExactRetiredSessionBinding(
                ZLinkActorId.FromBoundary(context.ActorId, nameof(context)),
                route.NodeRid!.Value,
                route.SessionRid!.Value,
                route.SessionOwnerNodeGeneration,
                route.SessionOwnerId!,
                route.SessionOwnerLeaseGeneration,
                route.BindingGeneration
            );

    private static string LateRouteUpdate(BoundMemberRelocationContext context) =>
        $"late_session_route_update actor={context.ActorId} ";

    private static Task ObserveDisconnected(IZlinkStreamConnector client)
    {
        var closed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _ = client.OnDisconnected(
            (_, _) =>
            {
                closed.TrySetResult();
                return ValueTask.CompletedTask;
            }
        );
        return closed.Task;
    }

    // The Session owner reports a late route update only as a warning log.
    private sealed class SessionOwnerLog : ILoggerProvider, ILogger
    {
        private readonly Channel<string> _lines = Channel.CreateUnbounded<string>();

        internal async Task WaitAsync(string prefix)
        {
            using var deadline = new CancellationTokenSource(SealTimeoutWait);
            using var expired = deadline.Token.Register(() =>
                _lines.Writer.TryComplete(new TimeoutException($"No log line '{prefix}'."))
            );
            while (!(await _lines.Reader.ReadAsync()).StartsWith(prefix, StringComparison.Ordinal))
            { }
        }

        public ILogger CreateLogger(string categoryName) => this;

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Warning;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter
        ) => _lines.Writer.TryWrite(formatter(state, exception));

        public void Dispose() { }
    }
}

internal sealed record SealTimeoutChange(int Amount);

internal sealed record SealTimeoutState(int State, string Node);

internal sealed class SealTimeoutChangeHandler(BehaviorNode node)
    : IZLinkSpotActorRequestHandler<
        BehaviorTargetSpot,
        BehaviorActor,
        SealTimeoutChange,
        SealTimeoutState
    >
{
    public ValueTask<SealTimeoutState> HandleAsync(
        BehaviorTargetSpot spot,
        BehaviorActor actor,
        IZLinkMessageContext context,
        SealTimeoutChange request,
        CancellationToken cancellationToken
    )
    {
        actor.State += request.Amount;
        return ValueTask.FromResult(new SealTimeoutState(actor.State, node.Name));
    }
}
