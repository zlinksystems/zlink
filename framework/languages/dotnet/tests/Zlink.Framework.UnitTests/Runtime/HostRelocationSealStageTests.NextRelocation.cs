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
        var routeRelease = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var transport = new CanonicalRelocationTransportProbe(trace)
        {
            OnRouteSessionRelocation = (backend, targetNodeRid, route, cancellationToken) =>
                new ValueTask(HoldRouteAsync(backend, targetNodeRid, route, cancellationToken)),
        };

        async Task HoldRouteAsync(
            IZLinkBackendSessionRelocationBarrier backend,
            RoutingId targetNodeRid,
            ZLinkServiceWireCodec.SessionRelocationRouteRecord route,
            CancellationToken cancellationToken
        )
        {
            await routeRelease.Task.WaitAsync(cancellationToken);
            await backend
                .RouteSessionRelocationAsync(targetNodeRid, route, cancellationToken)
                .ConfigureAwait(false);
        }
        transport.ReleasePrepareCall.TrySetResult();
        transport.ReleaseCutoverSend.TrySetResult();

        await RunBoundMemberRelocationAsync(
            trace,
            async context =>
            {
                var first = await ChangeStateAsync(context, context.Connector, context.Source, 5);
                var relocation = context.StartRelocation();
                await transport.SessionRouteStarted.Task.WaitAsync(TimeSpan.FromSeconds(10));
                var heldBinding = await ReadSessionBindingAsync(context, first.Route);
                Assert.NotNull(heldBinding);
                Assert.Equal(first.Route.BindingToken, heldBinding.BindingToken);
                Assert.IsType<ZLinkServiceWireCodec.SessionRelocationSealRecord>(
                    heldBinding.CanonicalRelocationSeal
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
                var client = context.SessionServices.GetRequiredService<IZLinkActorClient>();
                var successorJoin = client
                    .RequestToActor(
                        context.ActorId,
                        new NextBehaviorJoin(spot.Spot.SpotId, TimeSpan.FromSeconds(15))
                    )
                    .Timeout(TimeSpan.FromSeconds(15))
                    .Async<BehaviorAck>()
                    .AsTask();
                Assert.Equal(1, trace.Events.Count(value => value == "sourceStateCapturing"));
                Assert.DoesNotContain("successorJoinHandlerStarted", trace.Events);
                Assert.False(successorJoin.IsCompleted);
                Assert.Equal(first.Route.BindingToken, heldBinding.BindingToken);

                routeRelease.TrySetResult();
                Assert.Equal(
                    ZLinkFrameworkRelocationOutcome.Relocated,
                    (await relocation.WaitAsync(TimeSpan.FromSeconds(15))).Outcome
                );
                var publishedBinding = await ReadSessionBindingAsync(context, first.Route);
                Assert.NotNull(publishedBinding);
                Assert.Equal(first.Route.BindingToken, publishedBinding.BindingToken);
                await context.Source.StopAsync().WaitAsync(TimeSpan.FromSeconds(15));
                var targetRetire =
                    context.Target.Services.GetRequiredService<ZLinkSpotRetireTargetRuntime>();
                await WaitUntilAsync(() => targetRetire.ActiveStageCount == 0);
                _ = await successorJoin.WaitAsync(TimeSpan.FromSeconds(15));
                await trace.WaitAsync("successorJoinHandlerStarted");
                await WaitUntilAsync(() => trace.JoinCompletions.Count == 2);
                var completion = trace.JoinCompletions.Last();
                Assert.Equal("next", completion.Node);
                Assert.IsType<ZLinkActorJoinCompletion.Accepted>(completion.Completion);
                var successorBinding = await ReadSessionBindingAsync(context, first.Route);
                Assert.NotNull(successorBinding);
                Assert.Equal(first.Route.BindingToken, successorBinding.BindingToken);
                Assert.Null(successorBinding.CanonicalRelocationSeal);
            },
            canonicalTransportProbe: transport
        );
    }

    private static bool IsRouteReady(ZLinkFrameworkRuntime runtime, RelocationBehaviorHost peer) =>
        runtime
            .GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
            .Node.ObservePeerRoute(peer.LocalNodeRid)
            .ReadyGeneration != 0;
}
