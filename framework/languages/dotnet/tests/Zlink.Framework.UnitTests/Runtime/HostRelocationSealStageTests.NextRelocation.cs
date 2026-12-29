using Microsoft.Extensions.DependencyInjection;
using Systems.Zlink.Framework.Runtime.Protocol;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Protocol;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class HostRelocationSealStageTests
{
    // #866: two relocations in a row carry one binding. The client keeps its connection and does
    // not bind again.
    [Fact]
    public async Task Bound_session_follows_the_actor_through_two_relocations_in_a_row()
    {
        var trace = new RelocationBehaviorTrace
        {
            CaptureNodes = ["source", "target"],
            RestoreNodes = ["target", "next"],
            ConfigureTarget = spot =>
                spot.Handlers.AddActorPacket<SealTimeoutChangeHandler, BehaviorActor>(
                    nameof(SealTimeoutChange)
                ),
        };
        trace.ReleaseSealStageWork.TrySetResult();
        await RunBoundMemberRelocationAsync(
            trace,
            async context =>
            {
                var first = await ChangeStateAsync(context, context.Connector, context.Source, 5);
                Assert.Equal(
                    ZLinkFrameworkRelocationOutcome.Relocated,
                    (await context.StartRelocation().WaitAsync(TimeSpan.FromSeconds(15))).Outcome
                );
                // A seal that arrives before the route update of the previous relocation is
                // refused (#880), so the next one starts once the update was applied.
                await WaitUntilAsync(() =>
                    context
                        .SessionServices.GetRequiredService<ZLinkFrameworkRuntime>()
                        .TryGetSessionActorBinding(
                            context.ActorId,
                            first.Route.BindingToken!,
                            out var binding
                        )
                    && binding.Route.Ref.NodeRid == context.Target.LocalNodeRid
                );

                var stores = context.Source.Runtime.Registration.Locations;
                // The relocated source leaves before the next target starts, as in maintenance.
                await context.Source.StopAsync().WaitAsync(TimeSpan.FromSeconds(15));
                await using var next = await RelocationBehaviorHost.StartAsync(
                    "next",
                    trace,
                    stores.StoreInstance!,
                    stores.RelocationStoreInstance!,
                    true,
                    relocateSpots: true
                );
                await WaitUntilAsync(() =>
                    IsRouteReady(context.Target.Runtime, next)
                    && IsRouteReady(
                        context.SessionServices.GetRequiredService<ZLinkFrameworkRuntime>(),
                        next
                    )
                );
                var relocated = await context
                    .Target.Services.GetRequiredService<IZLinkFrameworkRuntime>()
                    .RelocateAsync(
                        new ZLinkFrameworkRelocationOptions
                        {
                            Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                            Deadline = TimeSpan.FromSeconds(10),
                        }
                    )
                    .AsTask()
                    .WaitAsync(TimeSpan.FromSeconds(15));
                Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, relocated.Outcome);

                var pushed = WaitForPushAsync(context.Connector, "after-next");
                await context.Connector.Send(new SealStageWork("after-next")).Async();
                await pushed;
                var last = await ChangeStateAsync(context, context.Connector, next, 0);
                Assert.Equal(first.State with { Node = "next" }, last.State);
                Assert.Equal(first.Session, last.Session);
                Assert.Equal(first.Route.BindingToken, last.Route.BindingToken);
            }
        );
    }

    [Fact]
    public async Task Bound_session_follows_the_actor_through_relocation_and_join()
    {
        var targetBacklog = new SpotWideMemberSealCaptureTests.HandoffBacklogLoggerProvider();
        var trace = new RelocationBehaviorTrace
        {
            CaptureNodes = ["source", "target"],
            RestoreNodes = ["target", "next"],
            ConfigureTarget = spot =>
            {
                spot.Handlers.AddActorPacket<SealTimeoutChangeHandler, BehaviorActor>(
                    nameof(SealTimeoutChange)
                );
                spot.Handlers.AddActorPacket<NextBehaviorJoinHandler, BehaviorActor>(
                    nameof(NextBehaviorJoin)
                );
            },
        };
        trace.ReleaseSealStageWork.TrySetResult();
        var sourceCaptureRelease = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        trace.SourceActorCaptureGate = sourceCaptureRelease.Task;
        var routeRelease = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var transport = new CanonicalRelocationTransportProbe(trace)
        {
            OnRouteSessionRelocation = (backend, node, route, token) =>
                ApplyRouteAsync(backend, node, route, token),
        };

        async ValueTask ApplyRouteAsync(
            IZLinkBackendSessionRelocationBarrier backend,
            RoutingId node,
            ZLinkServiceWireCodec.SessionRelocationRouteRecord route,
            CancellationToken token
        )
        {
            await routeRelease.Task.WaitAsync(token);
            await backend.RouteSessionRelocationAsync(node, route, token);
            trace.Record("routeApplied");
        }

        transport.ReleasePrepareCall.TrySetResult();
        transport.ReleaseCutoverSend.TrySetResult();
        try
        {
            await RunBoundMemberRelocationAsync(
                trace,
                async context =>
                {
                    var first = await ChangeStateAsync(
                        context,
                        context.Connector,
                        context.Source,
                        5
                    );
                    var stores = context.Source.Runtime.Registration.Locations;
                    await using var next = await RelocationBehaviorHost.StartAsync(
                        "next",
                        trace,
                        stores.StoreInstance!,
                        stores.RelocationStoreInstance!,
                        true,
                        relocateSpots: true,
                        spotType: "successor-join-type"
                    );
                    await WaitUntilAsync(() =>
                        IsRouteReady(context.Target.Runtime, next)
                        && IsRouteReady(
                            context.SessionServices.GetRequiredService<ZLinkFrameworkRuntime>(),
                            next
                        )
                    );
                    var spot = await next
                        .Services.GetRequiredService<IZLinkSpotManager>()
                        .GetOrCreate("successor-join-spot", "successor-join-type")
                        .InMesh(RelocationBehaviorHost.MeshName)
                        .Request(ZLinkMessage.Empty)
                        .Async();
                    Assert.Equal(next.LocalNodeRid, spot.Spot.NodeRid);

                    var backlogBeforeJoin = context.Backlog.BacklogCount(context.ActorId);
                    var successorFrameQueued = context.Backlog.WaitForBacklogCountAsync(
                        context.ActorId,
                        backlogBeforeJoin + 1
                    );
                    var relocation = context.StartRelocation();
                    await trace.WaitAsync("sourceStateCapturing");
                    var client = context.SessionServices.GetRequiredService<IZLinkActorClient>();
                    trace.Record("successorJoinRequestIssued");
                    var successorJoin = client
                        .RequestToActor(
                            context.ActorId,
                            new NextBehaviorJoin(spot.Spot.SpotId, TimeSpan.FromSeconds(15))
                        )
                        .Timeout(TimeSpan.FromSeconds(15))
                        .Async<BehaviorAck>()
                        .AsTask();
                    await successorFrameQueued.WaitAsync(TimeSpan.FromSeconds(10));
                    trace.Record("successorRequestAccepted");
                    sourceCaptureRelease.TrySetResult();

                    await transport.SessionRouteStarted.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    var heldBinding = await ReadSessionBindingAsync(context, first.Route);
                    Assert.NotNull(heldBinding);
                    Assert.Equal(first.Route.BindingToken, heldBinding.BindingToken);
                    Assert.IsType<ZLinkServiceWireCodec.SessionRelocationSealRecord>(
                        heldBinding.CanonicalRelocationSeal
                    );
                    Assert.Equal(1, trace.Events.Count(value => value == "sourceStateCapturing"));
                    Assert.DoesNotContain("successorJoinHandlerStarted", trace.Events);

                    routeRelease.TrySetResult();
                    Assert.Equal(
                        ZLinkFrameworkRelocationOutcome.Relocated,
                        (await relocation.WaitAsync(TimeSpan.FromSeconds(15))).Outcome
                    );
                    var publishedBinding = await ReadSessionBindingAsync(context, first.Route);
                    Assert.NotNull(publishedBinding);
                    Assert.Equal(first.Route.BindingToken, publishedBinding.BindingToken);
                    _ = await successorJoin.WaitAsync(TimeSpan.FromSeconds(15));
                    await context.Source.StopAsync().WaitAsync(TimeSpan.FromSeconds(15));
                    var targetRetire =
                        context.Target.Services.GetRequiredService<ZLinkSpotRetireTargetRuntime>();
                    await WaitUntilAsync(() => targetRetire.ActiveStageCount == 0);
                    await trace.WaitAsync("successorJoinHandlerStarted");
                    await WaitUntilAsync(() => trace.JoinCompletions.Count == 2);
                    var events = trace.Events.ToList();
                    var requestAccepted = events.IndexOf("successorRequestAccepted");
                    var routeApplied = events.IndexOf("routeApplied");
                    var successorHandlerStarted = events.IndexOf("successorJoinHandlerStarted");
                    var orderTrace =
                        string.Join(" -> ", events)
                        + Environment.NewLine
                        + string.Join(Environment.NewLine, targetBacklog.Lines);
                    Assert.True(requestAccepted >= 0 && requestAccepted < routeApplied, orderTrace);
                    Assert.True(routeApplied < successorHandlerStarted, orderTrace);
                    Assert.True(
                        successorHandlerStarted < events.LastIndexOf("publicJoinCompleted"),
                        orderTrace
                    );
                    var completion = trace.JoinCompletions.Last();
                    Assert.Equal("next", completion.Node);
                    Assert.IsType<ZLinkActorJoinCompletion.Accepted>(completion.Completion);
                    var pushed = WaitForPushAsync(context.Connector, "after-next");
                    await context.Connector.Send(new SealStageWork("after-next")).Async();
                    await pushed;
                    var lastSession = await context
                        .Connector.Request(new SealStageSessionInfoRequest())
                        .Timeout(TimeSpan.FromSeconds(10))
                        .Async<SealStageSessionInfo>();
                    var lastState = await context
                        .Connector.Request(new SealTimeoutChange(0))
                        .Timeout(TimeSpan.FromSeconds(10))
                        .Async<SealTimeoutState>();
                    Assert.Equal(first.State with { Node = "next" }, lastState);
                    Assert.Equal(first.Session, lastSession);
                    var successorBinding = await ReadSessionBindingAsync(context, first.Route);
                    Assert.NotNull(successorBinding);
                    Assert.Equal(first.Route.BindingToken, successorBinding.BindingToken);
                    Assert.Null(successorBinding.CanonicalRelocationSeal);
                },
                canonicalTransportProbe: transport,
                targetBacklog: targetBacklog
            );
        }
        finally
        {
            sourceCaptureRelease.TrySetResult();
            routeRelease.TrySetResult();
        }
    }

    private static bool IsRouteReady(ZLinkFrameworkRuntime runtime, RelocationBehaviorHost peer) =>
        runtime
            .GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
            .Node.ObservePeerRoute(peer.LocalNodeRid)
            .ReadyGeneration != 0;
}
