using System.Diagnostics;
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
        var routeProbeSequence = 0;
        var transport = new CanonicalRelocationTransportProbe(trace)
        {
            OnRouteSessionRelocation = (backend, targetNodeRid, route, cancellationToken) =>
            {
                var sequence = Interlocked.Increment(ref routeProbeSequence);
                trace.Record(
                    $"44.probe-enter:{sequence}:pid={Environment.ProcessId}:stage={route.RelocationId.High:x16}{route.RelocationId.Low:x16}:target={targetNodeRid}:actor={route.Actor.ActorId}:objectGen={route.Actor.ObjectGeneration}:session={route.Session.SessionOwnerId}/{route.Session.SessionRid}:bindingGen={route.Session.BindingGeneration}:action={route.Route.Action}:routeEpoch={route.Route.TargetAuthorityOwnerGeneration}:ts={Stopwatch.GetTimestamp()}"
                );
                return new ValueTask(
                    HoldRouteAsync(backend, targetNodeRid, route, sequence, cancellationToken)
                );
            },
        };

        async Task HoldRouteAsync(
            IZLinkBackendSessionRelocationBarrier backend,
            RoutingId targetNodeRid,
            ZLinkServiceWireCodec.SessionRelocationRouteRecord route,
            int sequence,
            CancellationToken cancellationToken
        )
        {
            await routeRelease.Task.WaitAsync(cancellationToken);
            trace.Record(
                $"44.release:{sequence}:pid={Environment.ProcessId}:stage={route.RelocationId.High:x16}{route.RelocationId.Low:x16}:target={targetNodeRid}:actor={route.Actor.ActorId}:session={route.Session.SessionOwnerId}/{route.Session.SessionRid}:routeEpoch={route.Route.TargetAuthorityOwnerGeneration}:ts={Stopwatch.GetTimestamp()}"
            );
            await backend
                .RouteSessionRelocationAsync(targetNodeRid, route, cancellationToken)
                .ConfigureAwait(false);
            trace.Record(
                $"44.terminal:{sequence}:pid={Environment.ProcessId}:stage={route.RelocationId.High:x16}{route.RelocationId.Low:x16}:target={targetNodeRid}:actor={route.Actor.ActorId}:session={route.Session.SessionOwnerId}/{route.Session.SessionRid}:routeEpoch={route.Route.TargetAuthorityOwnerGeneration}:ts={Stopwatch.GetTimestamp()}"
            );
        }
        transport.ReleasePrepareCall.TrySetResult();
        transport.ReleaseCutoverSend.TrySetResult();
        try
        {
            await RunBoundMemberRelocationAsync(
                trace,
                async context =>
                {
                    trace.Record(
                        $"listener-start:pid={Environment.ProcessId}:ts={Stopwatch.GetTimestamp()}"
                    );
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
                    trace.Record(
                        $"next-route-ready:pid={Environment.ProcessId}:target={next.LocalNodeRid}:ts={Stopwatch.GetTimestamp()}"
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
                    var command44Terminal = events.FindIndex(value =>
                        value.StartsWith("44.terminal:", StringComparison.Ordinal)
                    );
                    var successorHandlerStarted = events.IndexOf(
                        "successorJoinHandlerStarted",
                        requestAccepted + 1
                    );
                    var publicJoinCompletion = events
                        .Select((name, index) => (name, index))
                        .Where(item => item.name == "publicJoinCompleted")
                        .Skip(1)
                        .Select(item => item.index)
                        .First();
                    var orderTrace = string.Join(" -> ", events);
                    Assert.True(requestAccepted < command44Terminal, orderTrace);
                    Assert.True(command44Terminal < successorHandlerStarted, orderTrace);
                    Assert.True(command44Terminal < publicJoinCompletion, orderTrace);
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
                canonicalTransportProbe: transport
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
