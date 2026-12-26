using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class RelocationBehaviorConformanceTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Actor_join_normalizes_publication_at_the_captured_request_boundary(
        bool captureRequest
    )
    {
        using var listener = Environment.GetEnvironmentVariable(
            RelocationBehaviorHost.FlowPathEnvironmentVariable
        )
            is { } flowPath
            ? new TestHostMessageFlowListener(flowPath)
            : null;
        var actorId = $"join-publication-{Guid.NewGuid():N}";
        var trace = new RelocationBehaviorTrace { ActorId = actorId };
        trace.ReleaseTargetLifecycle.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();
        var store = new RecordingLocationStore(new ZLinkInMemoryProviderLocationStore(), trace)
        {
            HoldFirstTargetCleaning = captureRequest,
        };
        var roots = new SynchronizedRelocationStore();
        var authority = new ZLinkProviderLocationRepository(store);
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
        var timeout = TimeSpan.FromSeconds(10);
        var handlerEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseHandler = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        trace.BeforeTargetWorkReply = async cancellationToken =>
        {
            handlerEntered.TrySetResult();
            await releaseHandler.Task.WaitAsync(cancellationToken);
        };

        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            roots,
            registerTargetSpot: false
        );
        await CreatePreflightActorAsync(source, actorId);
        Assert.True(source.Runtime.TryGetActorState(actorId, out var sourceState));
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            roots,
            registerTargetSpot: true
        );
        trace.TargetNodeRid = target.LocalNodeRid;
        var spot = await target
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(
                $"join-publication-spot-{Guid.NewGuid():N}",
                RelocationBehaviorHost.SpotType
            )
            .InMesh(RelocationBehaviorHost.MeshName)
            .Timeout(timeout)
            .Async();
        var joinCallbackState = new TaskCompletionSource<ZLinkAuthorityRelocation?>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        trace.OnPublicJoinCompleted = async _ =>
            joinCallbackState.TrySetResult(await ReadRelocationAsync());

        var client = source.Services.GetRequiredService<IZLinkActorClient>();
        var join = client
            .RequestToActor(actorId, new BeginBehaviorJoin(spot.Spot.SpotId))
            .Timeout(timeout)
            .Async<BehaviorAck>()
            .AsTask();
        Task<BehaviorAck>? request = null;
        var stopwatch = Stopwatch.StartNew();
        long? relocationRequestedAtMs = null;
        long? savedRequestSubmitReturnedAtMs = null;
        long? lastHandoffObservationAtMs = null;
        var lastFrameCount = 0;
        var lastSourceHoldCount = 0;
        try
        {
            await trace.WaitAsync("relocationRequested");
            relocationRequestedAtMs = stopwatch.ElapsedMilliseconds;
            if (captureRequest)
            {
                request = client
                    .RequestToActor(actorId, new BehaviorWork("saved"))
                    .Timeout(timeout)
                    .Async<BehaviorAck>()
                    .AsTask();
                savedRequestSubmitReturnedAtMs = stopwatch.ElapsedMilliseconds;
                await WaitUntilAsync(
                    async () =>
                    {
                        var counts = await sourceState.Handoff._lane.RunAsync(() =>
                            (
                                Frames: sourceState.Handoff._frames.Count,
                                SourceHold: sourceState.Handoff._sourceHoldFrames.Count
                            )
                        );
                        lastHandoffObservationAtMs = stopwatch.ElapsedMilliseconds;
                        lastFrameCount = counts.Frames;
                        lastSourceHoldCount = counts.SourceHold;
                        return counts.Frames != 0;
                    },
                    timeoutDiagnostics: () =>
                        $"timeline=[relocationRequested observed at {relocationRequestedAtMs} ms, saved request submit returned at {savedRequestSubmitReturnedAtMs} ms, last handoff observation at {lastHandoffObservationAtMs} ms]; lastHandoff=(frames={lastFrameCount}, sourceHold={lastSourceHoldCount})"
                );
            }
            trace.ReleaseJoinHandler.TrySetResult();
            await join.WaitAsync(timeout);

            var atCallback = await joinCallbackState.Task.WaitAsync(timeout);
            if (request is not null)
            {
                var publication = Assert.IsType<ZLinkAuthorityRelocation>(atCallback);
                // Ownership adoption runs from the CAS-committed snapshot without
                // extra Store reads (#1359); phase advancement runs alongside
                // normalization when a request was accepted (§4.2 step 7).
                Assert.Equal(Pb.RelocationPhase.Committed, publication.Phase);
                await handlerEntered.Task.WaitAsync(timeout);
                await store.TargetCleaningStarted.Task.WaitAsync(timeout);
                Assert.Equal(
                    publication with
                    {
                        Phase = Pb.RelocationPhase.Activated,
                    },
                    await ReadRelocationAsync()
                );
                Assert.False(request.IsCompleted);
                store.ReleaseTargetCleaning.TrySetResult();
                await WaitForSteadyActorAuthorityAsync(store, actorId).WaitAsync(timeout);
                Assert.Null(await ReadRelocationAsync());
                var row = Assert.Single(
                    await RelocationCompletionStoreTests.ReadStoredReplyRowsAsync(
                        store,
                        publication.RelocationId,
                        default
                    )
                );
                Assert.Equal(ZLinkRelocationCompletionDelivery.Accepted, row.Entry.Delivery);
                Assert.False(request.IsCompleted);
                releaseHandler.TrySetResult();
                Assert.Equal("saved", (await request.WaitAsync(timeout)).Marker);
            }
            else
            {
                // Spec 03-spot-actor/05-spot-actor-membership §4.2 step 7: with no
                // accepted requests, steady normalization completes before Accepted.
                Assert.Null(atCallback);
                Assert.False(handlerEntered.Task.IsCompleted);
            }

            await WaitForSteadyActorAuthorityAsync(store, actorId).WaitAsync(timeout);
        }
        finally
        {
            trace.ReleaseJoinHandler.TrySetResult();
            releaseHandler.TrySetResult();
            store.ReleaseTargetCleaning.TrySetResult();
        }

        async ValueTask<ZLinkAuthorityRelocation?> ReadRelocationAsync() =>
            Assert
                .IsType<ZLinkAuthorityReadResult.Found>(await authority.ReadAuthorityAsync(key))
                .Snapshot.Relocation;
    }
}
