using Microsoft.Extensions.DependencyInjection;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.Runtime.Host;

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
                // A host that finished its relocation admits no new peer, and a node with such a
                // peer in its Mesh is not a ready target. The source leaves as in maintenance.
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

    private static bool IsRouteReady(ZLinkFrameworkRuntime runtime, RelocationBehaviorHost peer) =>
        runtime
            .GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
            .Node.ObservePeerRoute(peer.LocalNodeRid)
            .ReadyGeneration != 0;
}
