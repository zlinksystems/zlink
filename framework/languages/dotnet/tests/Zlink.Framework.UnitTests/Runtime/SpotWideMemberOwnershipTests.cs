using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class RelocationBehaviorConformanceTests
{
    [Theory]
    [InlineData(true, false, false, false, false)]
    [InlineData(false, false, false, false, false)]
    [InlineData(true, true, false, false, false)]
    [InlineData(true, false, true, false, false)]
    [InlineData(true, false, false, true, false)]
    [InlineData(true, true, false, true, false)]
    [InlineData(true, false, false, true, true)]
    [InlineData(true, false, false, false, false, true)]
    public async Task SpotWide_dispatch_opens_after_one_marker_attempt_and_join_waits_for_cleanup(
        bool failMarker,
        bool drain,
        bool loseLease,
        bool stallFirst,
        bool prepareRelocation,
        bool dataLost = false
    )
    {
        var trace = new RelocationBehaviorTrace
        {
            ExpectedJoinAccepted = null,
            CaptureNodes = ["source", "target"],
            RestoreNodes = ["target", "final"],
            ConfigureTarget = context =>
            {
                context.Handlers.AddActorPacket<NextBehaviorJoinHandler, BehaviorActor>(
                    nameof(NextBehaviorJoin)
                );
                context.Handlers.AddActorPacket<LeaveRelocatedSpotHandler, BehaviorActor>(
                    nameof(LeaveRelocatedSpot)
                );
            },
        };
        trace.ReleaseJoinHandler.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();
        trace.ReleaseTargetLifecycle.TrySetResult();

        var store = new RecordingLocationStore(new ZLinkInMemoryProviderLocationStore(), trace);
        var roots = new SynchronizedRelocationStore();
        var actorId = $"relocating-member-{Guid.NewGuid():N}";
        var spotId = $"relocating-spot-{Guid.NewGuid():N}";
        var timeout = TimeSpan.FromSeconds(10);
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            roots,
            true,
            relocateSpots: true,
            configureServices: services => services.AddTransient<LeaveRelocatedSpotHandler>()
        );
        await CreateAndJoinSpotWideMemberAsync(source, spotId, actorId, timeout);
        await trace.WaitAsync("publicJoinCompleted");

        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            roots,
            true,
            relocateSpots: true,
            configureServices: services => services.AddTransient<LeaveRelocatedSpotHandler>()
        );
        const string finalSpotType = "subsequent-behavior-spot";
        await using var finalTarget = await RelocationBehaviorHost.StartAsync(
            "final",
            trace,
            store,
            roots,
            registerTargetSpot: true,
            spotType: finalSpotType,
            configureServices: services => services.AddTransient<LeaveRelocatedSpotHandler>()
        );
        await WaitUntilAsync(() =>
            new[] { source, target, finalTarget }.All(host =>
                host.Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
                    .Node.Status()
                    .ActivePeerCount == 2
            )
        );
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
        var meta = ZLinkProviderLocationRepository.AuthorityMetaKey(key);
        var failed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var aggregateSeen = false;
        var markerRemoved = false;
        var attempts = 0;
        var releaseMarker = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        store.BeforeAuthorityWrite = async request =>
        {
            foreach (var put in request.Mutations.OfType<ZLinkStoreMutation.Put>())
            {
                if (put.Key != meta)
                    continue;
                using var record = JsonDocument.Parse(put.Bytes);
                var hasAggregate = record.RootElement.TryGetProperty(
                    "aggregate",
                    out var aggregate
                );
                if (hasAggregate && aggregate.TryGetProperty("aggregateId", out _))
                {
                    aggregateSeen = true;
                    continue;
                }
                if (!aggregateSeen)
                    continue;
                var hasProgress = hasAggregate && aggregate.TryGetProperty("relocation", out _);
                if (!markerRemoved && !hasProgress)
                    continue;
                if (failMarker == hasProgress)
                {
                    var attempt = Interlocked.Increment(ref attempts);
                    failed.TrySetResult();
                    if (dataLost && attempt == 1)
                        throw new ZLinkRelocationDataLostException("Missing marker authority.");
                    if (failMarker && (attempt == 2 || (stallFirst && attempt == 1)))
                        await releaseMarker.Task;
                    throw new IOException("Location Store cleanup unavailable.");
                }
                markerRemoved = true;
            }
        };

        var options = target
            .Services.GetRequiredService<ZLinkFrameworkRegistration>()
            .Locations.Options;
        var pollingInterval = options.PollingInterval;
        var renewTimeout = options.OwnerLeaseRenewTimeout;
        if (stallFirst && !drain)
            options.OwnerLeaseRenewTimeout = TimeSpan.FromMilliseconds(250);
        using var stopRelocation = new CancellationTokenSource();
        var relocation = source
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    Deadline = TimeSpan.FromSeconds(30),
                },
                stopRelocation.Token
            )
            .AsTask();
        var client = target.Services.GetRequiredService<IZLinkActorClient>();
        var spots = target.Services.GetRequiredService<IZLinkSpotManager>();
        var stages = target.Services.GetRequiredService<ZLinkSpotRetireTargetRuntime>();
        try
        {
            await failed.Task.WaitAsync(timeout);
            if (stallFirst && (drain || prepareRelocation))
            {
                var stage = Assert.Single(stages.ActiveStages);
                var gate = target.Runtime.DrainAdmission;
                Assert.Equal(0, Volatile.Read(ref stage.AdmissionOpened));
                if (drain)
                {
                    Assert.True(gate.BeginDrain(ZLinkDrainOwner.Shutdown));
                    await WaitUntilAsync(() => Volatile.Read(ref stage.AdmissionOpened) == 1);
                    Assert.True(stage.Terminal.Task.IsCanceled);
                    Assert.Empty(stages.ActiveStages);
                    return;
                }
                Assert.True(gate.TryBeginRelocationAdmission(out _));
                Assert.True(gate.TryReopenRelocationAdmission());
                Assert.False(gate.IsDraining);
                var host = target.Services.GetRequiredService<IZLinkFrameworkRuntime>();
                Assert.Equal(ZLinkFrameworkRuntimeState.Serving, host.Status.State);
                Assert.False(stage.Terminal.Task.IsCompleted);
                await WaitUntilAsync(() => Volatile.Read(ref stage.AdmissionOpened) == 1);
            }
            if (failMarker && !stallFirst)
                await WaitUntilAsync(() => Volatile.Read(ref attempts) >= 2);
            var first = await client
                .RequestToActor(actorId, new BehaviorWork("saved"))
                .Timeout(stallFirst ? TimeSpan.FromSeconds(2) : timeout)
                .Async<BehaviorAck>();
            Assert.Equal("saved", first.Marker);
            if (failMarker)
                Assert.False(releaseMarker.Task.IsCompleted);
            var repository = new ZLinkProviderLocationRepository(store);
            var rootKey = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId);
            await WaitUntilAsync(async () =>
            {
                var read = await repository.ReadAuthorityAsync(rootKey);
                return read is ZLinkAuthorityReadResult.Found { Snapshot.Relocation: null };
            });
            var blocked = await target
                .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                .RelocateAsync(
                    new ZLinkFrameworkRelocationOptions
                    {
                        Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                        Deadline = timeout,
                    }
                );
            Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, blocked.Outcome);
            Assert.Equal(ZLinkFrameworkRelocationReason.OperationInProgress, blocked.Reason);
            releaseMarker.TrySetResult();
            var next = await finalTarget
                .Services.GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate($"next-{actorId}", finalSpotType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Timeout(timeout)
                .Async();
            Assert.Equal(finalTarget.LocalNodeRid, next.Spot.NodeRid);
            await client
                .RequestToActor(actorId, new NextBehaviorJoin(next.Spot.SpotId, timeout))
                .Timeout(timeout)
                .Async<BehaviorAck>();
            if (drain || loseLease)
                options.PollingInterval = TimeSpan.FromMinutes(1);
            // An outstanding write owns its slot until the next pass collects it.
            // Finish that write before asking a single pass to retry the failed marker.
            var pendingStage = Assert.Single(stages.ActiveStages);
            Assert.True(await pendingStage.PublishGate.WaitAsync(timeout, CancellationToken.None));
            try
            {
                await Task.WhenAll(pendingStage.InFlight.Values).WaitAsync(timeout);
            }
            finally
            {
                pendingStage.PublishGate.Release();
            }
            var beforeJoin = Volatile.Read(ref attempts);
            stages.ScheduleReconciliation();
            await WaitUntilAsync(() => Volatile.Read(ref attempts) > beforeJoin);
            Assert.Single(trace.JoinCompletions);
            if (drain)
                Assert.True(target.Runtime.DrainAdmission.BeginDrain(ZLinkDrainOwner.Shutdown));
            else if (loseLease)
            {
                // Lease loss discards the Actor (§5.1). Observe the Join barrier before
                // revocation, since the old execution can no longer run application callbacks.
                var stage = Assert.Single(stages.ActiveStages);
                var terminal = Assert.IsAssignableFrom<Task>(
                    stages.FindPendingTargetTerminal(key, stage.GetPublishedAuthority(key))
                );
                var join = ZLinkActorRemoteJoiner
                    .WaitForTargetCleanupAsync(terminal, static () => false, CancellationToken.None)
                    .AsTask();
                Assert.False(join.IsCompleted);
                var locations = target.Services.GetRequiredService<ZLinkLocationRuntime>();
                var owner = locations.OwnerToken;
                await new ZLinkProviderLocationRepository(store).ReleaseOwnerLeaseAsync(owner);
                await locations.RenewOwnerLeaseOnceAsync();
                Assert.False(locations.IsOwnerLeaseValid(owner));
                var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                    join.WaitAsync(TimeSpan.FromSeconds(1))
                );
                Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
                await WaitUntilAsync(() => stages.ActiveStageCount == 0, TimeSpan.FromSeconds(1));
                await trace.SecondJoinCompletion.Task.WaitAsync(timeout);
                Assert.Collection(
                    trace.JoinCompletions,
                    completion =>
                    {
                        Assert.Equal("source", completion.Node);
                        Assert.IsType<ZLinkActorJoinCompletion.Accepted>(completion.Completion);
                    },
                    completion =>
                    {
                        Assert.Equal("target", completion.Node);
                        Assert.Equal(
                            ZLinkFrameworkErrorKind.Unavailable,
                            Assert
                                .IsType<ZLinkActorJoinCompletion.Failed>(completion.Completion)
                                .Kind
                        );
                    }
                );
                return;
            }
            else
            {
                store.BeforeAuthorityWrite = null;
                stages.ScheduleReconciliation();
            }
            await WaitUntilAsync(
                () => trace.JoinCompletions.Count == 2,
                drain ? TimeSpan.FromSeconds(1) : TimeSpan.FromSeconds(3)
            );
            var result = trace.JoinCompletions.Last().Completion;
            if (drain)
            {
                await WaitUntilAsync(() => stages.ActiveStageCount == 0, TimeSpan.FromSeconds(1));
                Assert.Equal(
                    ZLinkFrameworkErrorKind.ShuttingDown,
                    Assert.IsType<ZLinkActorJoinCompletion.Failed>(result).Kind
                );
                return;
            }

            Assert.IsType<ZLinkActorJoinCompletion.Accepted>(result);
            var member = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await repository.ReadAuthorityAsync(key)
            );
            Assert.Null(member.Snapshot.Relocation);
            var completed = await relocation.WaitAsync(timeout);
            Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, completed.Outcome);
            var left = await finalTarget
                .Services.GetRequiredService<IZLinkActorClient>()
                .RequestToActor(actorId, new LeaveRelocatedSpot())
                .Timeout(timeout)
                .Async<BehaviorAck>();
            Assert.Equal("final", left.Marker);
            // The source receives ActorLeft independently of the destination Join completion.
            var node = target.Runtime.GetSpotNodeRuntime(RelocationBehaviorHost.MeshName);
            await WaitUntilAsync(() =>
                node.Catalog.Spots.Any(spot => spot.SpotId == spotId && spot.JoinedActorCount == 0)
            );
            var previous = Assert.IsType<SpotRef>(await spots.FindAsync(spotId));
            Assert.True(await spots.CloseAsync(previous));
            Assert.Null(await spots.FindAsync(spotId));
        }
        finally
        {
            releaseMarker.TrySetResult();
            store.BeforeAuthorityWrite = null;
            options.PollingInterval = pollingInterval;
            options.OwnerLeaseRenewTimeout = renewTimeout;
            await stopRelocation.CancelAsync();
            await Task.WhenAny(relocation, Task.Delay(timeout));
            Assert.True(relocation.IsCompleted);
            await ((Task)relocation).ConfigureAwait(
                ConfigureAwaitOptions.SuppressThrowing
                    | ConfigureAwaitOptions.ContinueOnCapturedContext
            );
        }
    }

    [Fact]
    public async Task SpotWide_relocated_member_can_leave_to_target_entry_spot()
    {
        using var listener = Environment.GetEnvironmentVariable(
            RelocationBehaviorHost.FlowPathEnvironmentVariable
        )
            is { } flowPath
            ? new TestHostMessageFlowListener(flowPath)
            : null;
        var trace = new RelocationBehaviorTrace
        {
            ConfigureTarget = context =>
                context.Handlers.AddActorPacket<LeaveRelocatedSpotHandler, BehaviorActor>(
                    nameof(LeaveRelocatedSpot)
                ),
        };
        trace.ReleaseJoinHandler.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();
        trace.ReleaseTargetLifecycle.TrySetResult();

        var store = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        var actorId = $"relocating-member-{Guid.NewGuid():N}";
        var spotId = $"relocating-spot-{Guid.NewGuid():N}";
        var timeout = TimeSpan.FromSeconds(10);
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            roots,
            true,
            relocateSpots: true,
            configureServices: services => services.AddTransient<LeaveRelocatedSpotHandler>()
        );
        await CreateAndJoinSpotWideMemberAsync(source, spotId, actorId, timeout);
        await trace.WaitAsync("publicJoinCompleted");

        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            roots,
            true,
            relocateSpots: true,
            configureServices: services => services.AddTransient<LeaveRelocatedSpotHandler>()
        );
        var normalization = SpotWideNormalizationGate.Install(
            target.Runtime.Registration.Locations
        );
        normalization.Release.TrySetResult();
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

        var relocated = await source
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    Deadline = TimeSpan.FromSeconds(30),
                }
            );
        Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, relocated.Outcome);
        var targetClient = target.Services.GetRequiredService<IZLinkActorClient>();
        var beforeLeave = await targetClient
            .RequestToActor(actorId, new BehaviorWork("saved"))
            .Timeout(timeout)
            .Async<BehaviorAck>();
        Assert.Equal("saved", beforeLeave.Marker);
        var left = await targetClient
            .RequestToActor(actorId, new LeaveRelocatedSpot())
            .Timeout(timeout)
            .Async<BehaviorAck>();
        Assert.Equal("target", left.Marker);

        var stored = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await new ZLinkProviderLocationRepository(store).ReadAuthorityAsync(
                ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
            )
        );
        Assert.True(
            ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(
                stored.Snapshot.Payload.Span,
                out var authority
            )
        );
        Assert.Equal(target.LocalNodeRid, authority.NodeRid);
        Assert.Equal(ZLinkSpotKind.Entry, authority.CurrentSpotKind);
        var manager = target.Services.GetRequiredService<IZLinkActorManager>();
        var membership = Assert.IsType<SpotRef>(await manager.FindSpotAsync(actorId));
        Assert.Equal(membership.SpotId, authority.CurrentSpotId);
        Assert.Equal(membership.ObjectGeneration, authority.CurrentSpotGeneration);

        var afterLeave = await targetClient
            .RequestToActor(actorId, new BehaviorWork("temporary"))
            .Timeout(timeout)
            .Async<BehaviorAck>();
        Assert.Equal("temporary", afterLeave.Marker);
        var spots = target.Services.GetRequiredService<IZLinkSpotManager>();
        var relocatedSpot = Assert.IsType<SpotRef>(await spots.FindAsync(spotId));
        Assert.Equal(target.LocalNodeRid, relocatedSpot.NodeRid);
        // Close starts after the relocation has settled.
        await normalization.Settled.Task.WaitAsync(timeout);
        Assert.True(await spots.CloseAsync(relocatedSpot));
        Assert.Null(await spots.FindAsync(spotId));
    }

    private static async Task CreateAndJoinSpotWideMemberAsync(
        RelocationBehaviorHost source,
        string spotId,
        string actorId,
        TimeSpan timeout
    )
    {
        _ = await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(spotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Timeout(timeout)
            .Async();
        _ = await source
            .Services.GetRequiredService<IZLinkActorManager>()
            .Create(actorId, RelocationBehaviorHost.ActorType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Request(new BehaviorCreate(7))
            .Timeout(timeout)
            .Async();
        _ = await source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new BeginBehaviorJoin(spotId))
            .Timeout(timeout)
            .Async<BehaviorAck>();
    }

    private sealed record LeaveRelocatedSpot;

    private sealed class LeaveRelocatedSpotHandler(BehaviorNode node)
        : IZLinkSpotActorRequestHandler<
            BehaviorTargetSpot,
            BehaviorActor,
            LeaveRelocatedSpot,
            BehaviorAck
        >
    {
        public async ValueTask<BehaviorAck> HandleAsync(
            BehaviorTargetSpot spot,
            BehaviorActor actor,
            IZLinkMessageContext context,
            LeaveRelocatedSpot request,
            CancellationToken cancellationToken
        )
        {
            await spot.Context.LeaveActorAsync(actor, cancellationToken);
            return new BehaviorAck(node.Name);
        }
    }
}
