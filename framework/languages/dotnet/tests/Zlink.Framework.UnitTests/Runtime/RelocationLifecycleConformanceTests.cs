using System.Collections.Concurrent;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Systems.Zlink;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime;
using Systems.Zlink.Stream.Connector.Runtime.Protocol;
using Xunit;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Handlers;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.DotNet.Wrappers;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class RelocationLifecycleConformanceTests
{
    private static readonly TimeSpan DefaultTimeout = TimeSpan.FromSeconds(15);

    [Fact]
    public async Task Actor_join_post_commit_store_read_converges_and_completes()
    {
        var actorId = $"lc-join-read-{Guid.NewGuid():N}";
        var trace = new RelocationBehaviorTrace
        {
            ActorId = actorId,
            ExpectedJoinAccepted = true,
            ExpectedDeliveryNode = "target",
            CaptureNodes = ["source"],
            RestoreNodes = ["target"],
        };
        trace.ReleaseJoinHandler.TrySetResult();
        trace.ReleaseTargetLifecycle.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();

        var inner = new ZLinkInMemoryProviderLocationStore();
        var faultStore = new FaultInjectingLocationStore(inner);
        var roots = new SynchronizedRelocationStore();

        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            faultStore,
            roots,
            registerTargetSpot: false
        );
        await CreateActorAsync(source, actorId);
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            faultStore,
            roots,
            registerTargetSpot: true
        );
        trace.TargetNodeRid = target.LocalNodeRid;

        var spot = await target
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate($"lc-spot-{Guid.NewGuid():N}", RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Timeout(DefaultTimeout)
            .Async();
        await RelocationBehaviorConformanceTests.WaitForRelocationPeerPairAsync(source, target);

        var actorMetaKey = ZLinkProviderLocationRepository.AuthorityMetaKey(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
        );
        var targetOwnerId = target.Runtime.LocationLifecycle!.OwnerToken.OwnerId;
        var targetCommitted = 0;
        var completedWritten = 0;
        var injected = 0;
        faultStore.OnAfterWrite = req =>
        {
            if (IsActorOwnedBy(req, actorMetaKey, targetOwnerId, hasRelocation: true))
                Interlocked.CompareExchange(ref targetCommitted, 1, 0);
            if (HasRelocationPhase(req, actorMetaKey, "completed"))
                Interlocked.CompareExchange(ref completedWritten, 1, 0);
        };
        faultStore.OnBeforeRead = key =>
        {
            if (
                key == actorMetaKey
                && Volatile.Read(ref targetCommitted) == 1
                && (
                    Volatile.Read(ref completedWritten) == 1
                    || Environment.StackTrace.Contains(
                        "ZLinkStandaloneActorRelocationProgressCoordinator",
                        StringComparison.Ordinal
                    )
                )
                && Interlocked.CompareExchange(ref injected, 1, 0) == 0
            )
                throw new TimeoutException("transient post-commit read");
        };

        var completion = trace.ObserveAsync("publicJoinCompleted");
        var client = source.Services.GetRequiredService<IZLinkActorClient>();
        var ack = await client
            .RequestToActor(actorId, new BeginBehaviorJoin(spot.Spot.SpotId, DefaultTimeout))
            .Timeout(DefaultTimeout)
            .Async<BehaviorAck>();
        Assert.Equal("join", ack.Marker);

        await completion.WaitAsync(DefaultTimeout);

        var accepted = Assert.Single(trace.JoinCompletions);
        Assert.Equal("target", accepted.Node);
        Assert.IsType<ZLinkActorJoinCompletion.Accepted>(accepted.Completion);

        var work = await client
            .RequestToActor(actorId, new BehaviorWork("direct"))
            .Timeout(DefaultTimeout)
            .Async<BehaviorAck>();
        Assert.Equal("direct", work.Marker);

        await WaitForSteadyActorAuthorityAsync(faultStore, actorId).WaitAsync(DefaultTimeout);
        Assert.Equal(1, Volatile.Read(ref injected));
    }

    [Fact]
    public async Task Actor_join_post_commit_normalization_write_converges_and_completes()
    {
        var actorId = $"lc-join-norm-{Guid.NewGuid():N}";
        var trace = new RelocationBehaviorTrace
        {
            ActorId = actorId,
            ExpectedJoinAccepted = true,
            ExpectedDeliveryNode = "target",
            CaptureNodes = ["source"],
            RestoreNodes = ["target"],
        };
        trace.ReleaseJoinHandler.TrySetResult();
        trace.ReleaseTargetLifecycle.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();

        var inner = new ZLinkInMemoryProviderLocationStore();
        var faultStore = new FaultInjectingLocationStore(inner);
        var roots = new SynchronizedRelocationStore();

        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            faultStore,
            roots,
            registerTargetSpot: false
        );
        await CreateActorAsync(source, actorId);
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            faultStore,
            roots,
            registerTargetSpot: true
        );
        trace.TargetNodeRid = target.LocalNodeRid;

        var spot = await target
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate($"lc-spot-{Guid.NewGuid():N}", RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Timeout(DefaultTimeout)
            .Async();
        await RelocationBehaviorConformanceTests.WaitForRelocationPeerPairAsync(source, target);

        var actorMetaKey = ZLinkProviderLocationRepository.AuthorityMetaKey(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
        );
        var targetOwnerId = target.Runtime.LocationLifecycle!.OwnerToken.OwnerId;
        var injected = 0;
        faultStore.OnBeforeWrite = req =>
        {
            if (
                IsActorOwnedBy(req, actorMetaKey, targetOwnerId, hasRelocation: false)
                && Interlocked.CompareExchange(ref injected, 1, 0) == 0
            )
                throw new TimeoutException("transient post-commit normalization write");
        };

        var completion = trace.ObserveAsync("publicJoinCompleted");
        var client = source.Services.GetRequiredService<IZLinkActorClient>();
        var ack = await client
            .RequestToActor(actorId, new BeginBehaviorJoin(spot.Spot.SpotId, DefaultTimeout))
            .Timeout(DefaultTimeout)
            .Async<BehaviorAck>();
        Assert.Equal("join", ack.Marker);

        await completion.WaitAsync(DefaultTimeout);

        var accepted = Assert.Single(trace.JoinCompletions);
        Assert.Equal("target", accepted.Node);
        Assert.IsType<ZLinkActorJoinCompletion.Accepted>(accepted.Completion);

        var work = await client
            .RequestToActor(actorId, new BehaviorWork("direct"))
            .Timeout(DefaultTimeout)
            .Async<BehaviorAck>();
        Assert.Equal("direct", work.Marker);

        await WaitForSteadyActorAuthorityAsync(faultStore, actorId).WaitAsync(DefaultTimeout);
        Assert.Equal(1, Volatile.Read(ref injected));
    }

    [Fact]
    public async Task Host_relocation_post_commit_normalization_write_converges_to_steady()
    {
        var actorId = $"lc-host-norm-actor-{Guid.NewGuid():N}";
        var spotId = $"lc-host-norm-spot-{Guid.NewGuid():N}";
        var trace = new RelocationBehaviorTrace
        {
            ActorId = actorId,
            ExpectedJoinAccepted = null,
            CaptureNodes = ["source"],
            RestoreNodes = ["target"],
        };
        trace.ReleaseJoinHandler.TrySetResult();
        trace.ReleaseTargetLifecycle.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();

        var inner = new ZLinkInMemoryProviderLocationStore();
        var faultStore = new FaultInjectingLocationStore(inner);
        var roots = new SynchronizedRelocationStore();

        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            faultStore,
            roots,
            registerTargetSpot: true,
            relocateSpots: true
        );
        await CreateActorAsync(source, actorId);
        var spot = await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(spotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Timeout(DefaultTimeout)
            .Async();
        var joinDone = trace.ObserveAsync("publicJoinCompleted");
        await source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new BeginBehaviorJoin(spot.Spot.SpotId, DefaultTimeout))
            .Timeout(DefaultTimeout)
            .Async<BehaviorAck>();
        await joinDone.WaitAsync(DefaultTimeout);

        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            faultStore,
            roots,
            registerTargetSpot: true,
            relocateSpots: true
        );
        trace.TargetNodeRid = target.LocalNodeRid;
        await RelocationBehaviorConformanceTests.WaitForRelocationPeerPairAsync(source, target);

        var spotMetaKey = ZLinkProviderLocationRepository.AuthorityMetaKey(
            ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId)
        );
        var targetOwnerId = target.Runtime.LocationLifecycle!.OwnerToken.OwnerId;
        var spotCommitted = 0;
        var injected = 0;
        faultStore.OnAfterWrite = req =>
        {
            if (IsSpotOwnedBy(req, spotMetaKey, targetOwnerId))
                Interlocked.CompareExchange(ref spotCommitted, 1, 0);
        };
        faultStore.OnBeforeWrite = req =>
        {
            if (
                Volatile.Read(ref spotCommitted) == 1
                && IsSpotOwnedBy(req, spotMetaKey, targetOwnerId, hasRelocation: false)
                && Interlocked.CompareExchange(ref injected, 1, 0) == 0
            )
                throw new TimeoutException("transient host-relocation normalization write");
        };

        var relocated = await source
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    Deadline = DefaultTimeout,
                }
            );
        Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, relocated.Outcome);

        await WaitForSteadySpotAndActorAsync(faultStore, spotId, actorId).WaitAsync(DefaultTimeout);
        Assert.Equal(1, Volatile.Read(ref injected));

        // Verify the relocated Actor remains addressable after steady convergence.
        var work = await target
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new BehaviorWork("direct"))
            .Timeout(DefaultTimeout)
            .Async<BehaviorAck>();
        Assert.Equal("direct", work.Marker);
    }

    [Fact]
    public async Task Actor_join_deadline_after_relay_ready_with_confirmed_source_preserve_notifies_source_once()
    {
        var actorId = $"lc-join-preserve-{Guid.NewGuid():N}";
        var trace = new RelocationBehaviorTrace
        {
            ActorId = actorId,
            ExpectedJoinAccepted = false,
            ExpectedDeliveryNode = "source",
        };
        trace.ReleaseTargetLifecycle.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();

        var inner = new ZLinkInMemoryProviderLocationStore();
        var faultStore = new FaultInjectingLocationStore(inner);
        var roots = new SynchronizedRelocationStore();
        var targetCommitEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseTargetCommit = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            faultStore,
            roots,
            registerTargetSpot: false
        );
        await CreateActorAsync(source, actorId);
        Assert.True(source.Runtime.TryGetActorState(actorId, out var sourceState));
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            faultStore,
            roots,
            registerTargetSpot: true
        );
        trace.TargetNodeRid = target.LocalNodeRid;

        var spot = await target
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate($"lc-spot-{Guid.NewGuid():N}", RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Timeout(DefaultTimeout)
            .Async();
        await RelocationBehaviorConformanceTests.WaitForRelocationPeerPairAsync(source, target);

        var actorMetaKey = ZLinkProviderLocationRepository.AuthorityMetaKey(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
        );
        var targetOwnerId = target.Runtime.LocationLifecycle!.OwnerToken.OwnerId;
        var sourceOwnerId = source.Runtime.LocationLifecycle!.OwnerToken.OwnerId;
        var sourcePreserved = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        faultStore.OnBeforeWriteAsync = async (req, ct) =>
        {
            if (IsActorOwnedBy(req, actorMetaKey, targetOwnerId, hasRelocation: true))
            {
                targetCommitEntered.TrySetResult();
                await releaseTargetCommit.Task.WaitAsync(ct);
            }
        };
        faultStore.OnAfterWrite = req =>
        {
            if (
                targetCommitEntered.Task.IsCompleted
                && IsActorOwnedBy(req, actorMetaKey, sourceOwnerId, hasRelocation: false)
            )
                sourcePreserved.TrySetResult();
        };

        var joinTimeout = TimeSpan.FromSeconds(2);
        var client = source.Services.GetRequiredService<IZLinkActorClient>();
        var joinAck = client
            .RequestToActor(actorId, new BeginBehaviorJoin(spot.Spot.SpotId, joinTimeout))
            .Timeout(DefaultTimeout)
            .Async<BehaviorAck>()
            .AsTask();

        try
        {
            await trace.WaitAsync("relocationRequested").WaitAsync(DefaultTimeout);
            var heldWork = client
                .RequestToActor(actorId, new BehaviorWork("saved"))
                .Timeout(DefaultTimeout)
                .Async<BehaviorAck>()
                .AsTask();
            await WaitUntilAsync(async () =>
                await sourceState.Handoff._lane.RunAsync(() =>
                    sourceState.Handoff._frames.Count != 0
                    || sourceState.Handoff._sourceHoldFrames.Count != 0
                )
            );
            trace.ReleaseJoinHandler.TrySetResult();
            Assert.Equal("join", (await joinAck.WaitAsync(DefaultTimeout)).Marker);

            await targetCommitEntered.Task.WaitAsync(DefaultTimeout);
            await sourcePreserved.Task.WaitAsync(TimeSpan.FromSeconds(10));
            releaseTargetCommit.TrySetResult();

            var ack = await heldWork.WaitAsync(DefaultTimeout);
            Assert.Equal("saved", ack.Marker);
            Assert.Contains("saved", trace.DeliveredMarkers);

            var completion = Assert.Single(trace.JoinCompletions);
            Assert.Equal("source", completion.Node);
            var failed = Assert.IsType<ZLinkActorJoinCompletion.Failed>(completion.Completion);
            Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, failed.Kind);
        }
        finally
        {
            trace.ReleaseJoinHandler.TrySetResult();
            releaseTargetCommit.TrySetResult();
        }
    }

    [Fact]
    public async Task Previous_owner_first_messages_after_actor_move_follow_to_new_owner()
    {
        var actorId = $"lc-prev-actor-{Guid.NewGuid():N}";
        var delivered = new ConcurrentQueue<(string Marker, string Node)>();
        var oneWayDone = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var trace = new RelocationBehaviorTrace
        {
            ActorId = actorId,
            ExpectedJoinAccepted = true,
            CaptureNodes = ["source"],
            RestoreNodes = ["target"],
            ConfigureEntry = ctx =>
            {
                ctx.Handlers.AddActorPacket<LifecycleActorEntryPingHandler, BehaviorActor>(
                    nameof(LifecycleSpotPing)
                );
                ctx.Handlers.AddActorPacket<LifecycleActorEntrySendHandler, BehaviorActor>(
                    nameof(LifecycleSpotSendPing)
                );
            },
            ConfigureTarget = ctx =>
            {
                ctx.Handlers.AddActorPacket<LifecycleActorTargetPingHandler, BehaviorActor>(
                    nameof(LifecycleSpotPing)
                );
                ctx.Handlers.AddActorPacket<LifecycleActorTargetSendHandler, BehaviorActor>(
                    nameof(LifecycleSpotSendPing)
                );
            },
        };
        LifecycleSinks.Add(trace, new LifecycleMessageSink(delivered, oneWayDone));
        trace.ReleaseJoinHandler.TrySetResult();
        trace.ReleaseTargetLifecycle.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();

        var store = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            roots,
            registerTargetSpot: false,
            configureServices: s =>
            {
                s.AddSingleton(new LifecycleMessageSink(delivered, oneWayDone));
                s.AddTransient<LifecycleLeaveHandler>();
                s.AddSingleton(new LeaveHook(() => { }, _ => { }));
                s.AddTransient<LifecycleActorEntryPingHandler>();
                s.AddTransient<LifecycleActorEntrySendHandler>();
                s.AddTransient<LifecycleActorTargetPingHandler>();
                s.AddTransient<LifecycleActorTargetSendHandler>();
            },
            configureObjects: (_, objects) =>
                objects.AddSpotFactory<LifecycleSpot>(
                    LifecycleSpot.StableType,
                    f => f.PreserveStateWith<LifecycleSpotAdapter>()
                )
        );
        await CreateActorAsync(source, actorId);
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            roots,
            registerTargetSpot: true,
            configureServices: s =>
            {
                s.AddSingleton(new LifecycleMessageSink(delivered, oneWayDone));
                s.AddTransient<LifecycleLeaveHandler>();
                s.AddSingleton(new LeaveHook(() => { }, _ => { }));
                s.AddTransient<LifecycleActorEntryPingHandler>();
                s.AddTransient<LifecycleActorEntrySendHandler>();
                s.AddTransient<LifecycleActorTargetPingHandler>();
                s.AddTransient<LifecycleActorTargetSendHandler>();
            },
            configureObjects: (_, objects) =>
                objects.AddSpotFactory<LifecycleSpot>(
                    LifecycleSpot.StableType,
                    f => f.PreserveStateWith<LifecycleSpotAdapter>()
                )
        );
        trace.TargetNodeRid = target.LocalNodeRid;
        await RelocationBehaviorConformanceTests.WaitForRelocationPeerPairAsync(source, target);

        // Populate source's route cache and capture the pre-move route before the Actor moves.
        var sourceClient = source.Services.GetRequiredService<IZLinkActorClient>();
        Assert.Equal(
            "warm",
            (
                await sourceClient
                    .RequestToActor(actorId, new LifecycleSpotPing("warm"))
                    .Timeout(DefaultTimeout)
                    .Async<BehaviorAck>()
            ).Marker
        );
        var oldActorRoute = await source
            .Runtime.Services.GetRequiredService<ZLinkStoreLocationResolvers>()
            .ResolveActorRowAsync(new ZLinkActorLocationKey(actorId));
        Assert.NotNull(oldActorRoute);
        Assert.Equal(source.LocalNodeRid, oldActorRoute.ActorRef.NodeRid);

        var spot = await target
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate($"lc-prev-spot-{Guid.NewGuid():N}", RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Timeout(DefaultTimeout)
            .Async();
        var joinDone = trace.ObserveAsync("publicJoinCompleted");
        await sourceClient
            .RequestToActor(actorId, new BeginBehaviorJoin(spot.Spot.SpotId, DefaultTimeout))
            .Timeout(DefaultTimeout)
            .Async<BehaviorAck>();
        await joinDone.WaitAsync(DefaultTimeout);
        await WaitForSteadyActorAuthorityAsync(store, actorId).WaitAsync(DefaultTimeout);

        // Source sends its first one-way send and request using the pre-move route targeting source.
        var exactSourceClient = new ZLinkActorClient(source.Runtime);
        await exactSourceClient
            .SendToActorExact(
                oldActorRoute.MeshName,
                oldActorRoute.ActorRef,
                oldActorRoute.OwnerNodeGeneration,
                oldActorRoute.AuthorityOwnerGeneration,
                checked((ulong)oldActorRoute.LeaseGeneration),
                new LifecycleSpotSendPing("first-send")
            )
            .Async();
        var reqAck = await exactSourceClient
            .RequestToActorExact(
                oldActorRoute.MeshName,
                oldActorRoute.ActorRef,
                oldActorRoute.OwnerNodeGeneration,
                oldActorRoute.AuthorityOwnerGeneration,
                checked((ulong)oldActorRoute.LeaseGeneration),
                new LifecycleSpotPing("first-req")
            )
            .Timeout(DefaultTimeout)
            .Async<BehaviorAck>();
        Assert.Equal("first-req", reqAck.Marker);
        await oneWayDone.Task.WaitAsync(DefaultTimeout);
        Assert.Contains(delivered, item => item.Marker == "first-send" && item.Node == "target");
        Assert.Contains(delivered, item => item.Marker == "first-req" && item.Node == "target");
    }

    [Fact]
    public async Task Previous_owner_first_messages_after_user_spot_relocation_follow_to_new_owner()
    {
        var spotId = $"lc-prev-uspot-{Guid.NewGuid():N}";
        var trace = new RelocationBehaviorTrace();
        trace.ReleaseJoinHandler.TrySetResult();
        trace.ReleaseTargetLifecycle.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();
        var sourceDelivered = new ConcurrentQueue<(string Marker, string Node)>();
        var targetDelivered = new ConcurrentQueue<(string Marker, string Node)>();
        var oneWayDone = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        var store = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            roots,
            registerTargetSpot: false,
            configureServices: s =>
            {
                s.AddSingleton(new LifecycleMessageSink(sourceDelivered, oneWayDone));
                s.AddTransient<LifecycleSpotSendHandler>();
                s.AddTransient<LifecycleSpotRequestHandler>();
                s.AddTransient<LifecycleLeaveHandler>();
                s.AddSingleton(new LeaveHook(() => { }, _ => { }));
            },
            configureObjects: (_, objects) =>
                objects.AddSpotFactory<LifecycleSpot>(
                    LifecycleSpot.StableType,
                    f => f.PreserveStateWith<LifecycleSpotAdapter>()
                )
        );
        // Create on source before starting target so source deterministically owns the Spot.
        var created = await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(spotId, LifecycleSpot.StableType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Timeout(DefaultTimeout)
            .Async();
        Assert.Equal(source.LocalNodeRid, created.Spot.NodeRid);

        var sourceSpotClient = source.Services.GetRequiredService<IZLinkSpotClient>();
        // Populate source's route cache and capture the pre-relocation route before relocation.
        Assert.Equal(
            "warm",
            (
                await sourceSpotClient
                    .RequestToSpot(spotId, new LifecycleSpotPing("warm"))
                    .Timeout(DefaultTimeout)
                    .Async<BehaviorAck>()
            ).Marker
        );
        var preSpotHandle = await source.Runtime.ResolveSpotHandleAsync(
            spotId,
            CancellationToken.None
        );
        Assert.NotNull(preSpotHandle);
        var preSnapshot = preSpotHandle.Snapshot;
        Assert.Equal(source.LocalNodeRid, preSnapshot.NodeRid);

        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            roots,
            registerTargetSpot: false,
            configureServices: s =>
            {
                s.AddSingleton(new LifecycleMessageSink(targetDelivered, oneWayDone));
                s.AddTransient<LifecycleSpotSendHandler>();
                s.AddTransient<LifecycleSpotRequestHandler>();
                s.AddTransient<LifecycleLeaveHandler>();
                s.AddSingleton(new LeaveHook(() => { }, _ => { }));
            },
            configureObjects: (_, objects) =>
                objects.AddSpotFactory<LifecycleSpot>(
                    LifecycleSpot.StableType,
                    f => f.PreserveStateWith<LifecycleSpotAdapter>()
                )
        );
        await RelocationBehaviorConformanceTests.WaitForRelocationPeerPairAsync(source, target);

        var relocated = await source
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    Deadline = DefaultTimeout,
                }
            );
        Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, relocated.Outcome);
        await WaitForSteadySpotAsync(store, spotId).WaitAsync(DefaultTimeout);

        // Source sends its first one-way send and request after relocation using the pre-relocation route.
        var sourceNode = (
            (ZLinkBackendSpotNodeWrapper)
                source.Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName).Node
        ).NativeNode;
        sourceNode.ObserveSpotAuthority(
            preSnapshot.NodeRid,
            preSnapshot.SpotId,
            (ulong)preSnapshot.Generation,
            preSnapshot.NodeGeneration,
            preSnapshot.AuthorityOwnerGeneration,
            preSnapshot.OwnerLeaseGeneration
        );
        var sendParts = EncodeSpotCallParts(
            source.Runtime,
            preSnapshot,
            ZLinkMessageKind.Command,
            new LifecycleSpotSendPing("first-send"),
            instanceSpotType: null
        );
        await sourceNode.SendToSpotDirectAsync(
            string.Empty,
            preSnapshot.NodeRid,
            preSnapshot.SpotId,
            (ulong)preSnapshot.Generation,
            sendParts,
            SendFlags.None,
            null,
            CancellationToken.None,
            readyRoute: null
        );
        var reqParts = EncodeSpotCallParts(
            source.Runtime,
            preSnapshot,
            ZLinkMessageKind.Request,
            new LifecycleSpotPing("first-req"),
            instanceSpotType: null
        );
        var reply = await sourceNode.RequestToSpotDirectAsync(
            string.Empty,
            preSnapshot.NodeRid,
            preSnapshot.SpotId,
            (ulong)preSnapshot.Generation,
            reqParts,
            SendFlags.None,
            null,
            DefaultTimeout,
            CancellationToken.None,
            readyRoute: null
        );
        var ack = DecodeSpotAck(source.Runtime, reply.Parts);
        Assert.Equal("first-req", ack.Marker);
        await oneWayDone.Task.WaitAsync(DefaultTimeout);
        Assert.Contains(targetDelivered, item => item.Marker == "first-send");
        Assert.Contains(targetDelivered, item => item.Marker == "first-req");
    }

    [Fact]
    public async Task Previous_owner_first_messages_after_instance_spot_relocation_follow_to_new_owner()
    {
        var spotId = $"lc-prev-ispot-{Guid.NewGuid():N}";
        var trace = new RelocationBehaviorTrace();
        trace.ReleaseJoinHandler.TrySetResult();
        trace.ReleaseTargetLifecycle.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();
        var sourceDelivered = new ConcurrentQueue<(string Marker, string Node)>();
        var targetDelivered = new ConcurrentQueue<(string Marker, string Node)>();
        var oneWayDone = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        var store = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            roots,
            registerTargetSpot: false,
            configureServices: s =>
            {
                s.AddSingleton(new LifecycleMessageSink(sourceDelivered, oneWayDone));
                s.AddTransient<LifecycleInstanceSendHandler>();
                s.AddTransient<LifecycleInstanceRequestHandler>();
            },
            configureObjects: (_, objects) =>
                objects.AddInstanceSpotFactory<LifecycleInstanceSpot>(
                    LifecycleInstanceSpot.StableType,
                    static f => f.RecreateOnRelocation()
                )
        );

        var sourceSpotClient = source.Services.GetRequiredService<IZLinkSpotClient>();
        // Cold-activate on source before starting target so source deterministically owns the Spot.
        try
        {
            Assert.Equal(
                "warm",
                (
                    await sourceSpotClient
                        .RequestToSpot(spotId, new LifecycleSpotPing("warm"))
                        .InstanceSpot(LifecycleInstanceSpot.StableType)
                        .InMesh(RelocationBehaviorHost.MeshName)
                        .Timeout(DefaultTimeout)
                        .Async<BehaviorAck>()
                ).Marker
            );
        }
        catch (ZLinkFrameworkException ex)
        {
            Assert.Fail(
                $"InstanceSpot cold activation failed: Kind={ex.Kind}, Code={ex.FrameworkFailureCode}, Message={ex.Message}, Inner={ex.InnerException}"
            );
        }

        var (_, preHandle) = await source.Runtime.ResolveInstanceSpotAsync(
            new InstanceSpotIntentAddress(
                RelocationBehaviorHost.MeshName,
                LifecycleInstanceSpot.StableType,
                spotId
            ),
            CancellationToken.None,
            deadlineAt: null
        );
        Assert.NotNull(preHandle);
        var preSnapshot = preHandle.Snapshot;
        Assert.Equal(source.LocalNodeRid, preSnapshot.NodeRid);
        var readyRoute = ZLinkServiceWireCodec.CreateInstanceReadyRoute(
            preSnapshot,
            instanceIntent: true
        );
        Assert.NotNull(readyRoute);

        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            roots,
            registerTargetSpot: false,
            configureServices: s =>
            {
                s.AddSingleton(new LifecycleMessageSink(targetDelivered, oneWayDone));
                s.AddTransient<LifecycleInstanceSendHandler>();
                s.AddTransient<LifecycleInstanceRequestHandler>();
            },
            configureObjects: (_, objects) =>
                objects.AddInstanceSpotFactory<LifecycleInstanceSpot>(
                    LifecycleInstanceSpot.StableType,
                    static f => f.RecreateOnRelocation()
                )
        );
        await RelocationBehaviorConformanceTests.WaitForRelocationPeerPairAsync(source, target);

        var relocated = await source
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    Deadline = DefaultTimeout,
                }
            );
        Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, relocated.Outcome);
        await WaitForSteadySpotAsync(store, spotId).WaitAsync(DefaultTimeout);

        // Source sends its first one-way send after relocation using the cached Ready route targeting source.
        var sourceNode = (
            (ZLinkBackendSpotNodeWrapper)
                source.Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName).Node
        ).NativeNode;
        sourceNode.ObserveSpotAuthority(
            preSnapshot.NodeRid,
            preSnapshot.SpotId,
            (ulong)preSnapshot.Generation,
            preSnapshot.NodeGeneration,
            preSnapshot.AuthorityOwnerGeneration,
            preSnapshot.OwnerLeaseGeneration
        );
        var sendParts = EncodeSpotCallParts(
            source.Runtime,
            preSnapshot,
            ZLinkMessageKind.Command,
            new LifecycleSpotSendPing("first-send"),
            instanceSpotType: LifecycleInstanceSpot.StableType
        );
        await sourceNode.SendToSpotDirectAsync(
            string.Empty,
            preSnapshot.NodeRid,
            preSnapshot.SpotId,
            (ulong)preSnapshot.Generation,
            sendParts,
            SendFlags.None,
            null,
            CancellationToken.None,
            readyRoute: readyRoute
        );
        var reqParts = EncodeSpotCallParts(
            source.Runtime,
            preSnapshot,
            ZLinkMessageKind.Request,
            new LifecycleSpotPing("first-req"),
            instanceSpotType: LifecycleInstanceSpot.StableType
        );
        var reply = await sourceNode.RequestToSpotDirectAsync(
            string.Empty,
            preSnapshot.NodeRid,
            preSnapshot.SpotId,
            (ulong)preSnapshot.Generation,
            reqParts,
            SendFlags.None,
            null,
            DefaultTimeout,
            CancellationToken.None,
            readyRoute: readyRoute
        );
        var ack = DecodeSpotAck(source.Runtime, reply.Parts);
        Assert.Equal("first-req", ack.Marker);
        await oneWayDone.Task.WaitAsync(DefaultTimeout);
        Assert.Contains(targetDelivered, item => item.Marker == "first-send");
        Assert.Contains(targetDelivered, item => item.Marker == "first-req");
    }

    [Fact]
    public async Task Host_relocating_rejects_create_local_join_remote_join_and_leave_actor()
    {
        var blockerActorId = $"lc-reloc-blocker-{Guid.NewGuid():N}";
        var actorId = $"lc-reloc-actor-{Guid.NewGuid():N}";
        var remoteActorId = $"lc-reloc-remote-{Guid.NewGuid():N}";
        var spotId = $"lc-reloc-spot-{Guid.NewGuid():N}";
        var trace = new RelocationBehaviorTrace
        {
            ActorId = actorId,
            ExpectedJoinAccepted = null,
            CaptureNodes = ["source"],
            RestoreNodes = ["target"],
        };
        trace.ReleaseJoinHandler.TrySetResult();
        trace.ReleaseTargetLifecycle.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();

        var store = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        var sourceDelivered = new ConcurrentQueue<(string Marker, string Node)>();
        var targetDelivered = new ConcurrentQueue<(string Marker, string Node)>();
        var dummy = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var leaveResult = new TaskCompletionSource<Exception?>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var leaveCount = 0;

        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            roots,
            registerTargetSpot: true,
            relocateSpots: true,
            configureServices: s =>
            {
                s.AddSingleton(new LifecycleMessageSink(sourceDelivered, dummy));
                s.AddTransient<LifecycleLeaveHandler>();
                s.AddSingleton(
                    new LeaveHook(
                        () => Interlocked.Increment(ref leaveCount),
                        ex => leaveResult.TrySetResult(ex)
                    )
                );
            },
            configureObjects: (_, objects) =>
                objects.AddSpotFactory<LifecycleSpot>(
                    LifecycleSpot.StableType,
                    f => f.PreserveStateWith<LifecycleSpotAdapter>()
                )
        );
        // Create source-owned actors and spot before starting target so placement is deterministic.
        await CreateActorAsync(source, blockerActorId);
        await CreateActorAsync(source, actorId);
        var spot = await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(spotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Timeout(DefaultTimeout)
            .Async();
        var joinDone = trace.ObserveAsync("publicJoinCompleted");
        await source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new BeginBehaviorJoin(spot.Spot.SpotId, DefaultTimeout))
            .Timeout(DefaultTimeout)
            .Async<BehaviorAck>();
        await joinDone.WaitAsync(DefaultTimeout);

        // Zero source placement weight before starting target so remoteActorId is placed on target.
        source
            .Services.GetRequiredService<IZLinkRouteMeshRuntimeOptions>()
            .Mesh(RelocationBehaviorHost.MeshName)
            .PlacementWeight = 0;
        var weightRepo = new ZLinkProviderLocationRepository(store);
        await WaitUntilAsync(async () =>
        {
            var nodes = await weightRepo.ListMeshNodesAsync(
                RelocationBehaviorHost.MeshName,
                default
            );
            return nodes.Items.Any(item =>
                item.Rid == source.LocalNodeRid && item.PlacementWeight == 0
            );
        });

        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            roots,
            registerTargetSpot: true,
            relocateSpots: true,
            configureServices: s =>
            {
                s.AddSingleton(new LifecycleMessageSink(targetDelivered, dummy));
                s.AddTransient<LifecycleLeaveHandler>();
                s.AddSingleton(new LeaveHook(() => { }, _ => { }));
            },
            configureObjects: (_, objects) =>
                objects.AddSpotFactory<LifecycleSpot>(
                    LifecycleSpot.StableType,
                    f => f.PreserveStateWith<LifecycleSpotAdapter>()
                )
        );
        trace.TargetNodeRid = target.LocalNodeRid;
        await RelocationBehaviorConformanceTests.WaitForRelocationPeerPairAsync(source, target);
        var remoteCreated = await target
            .Services.GetRequiredService<IZLinkActorManager>()
            .GetOrCreate(remoteActorId, RelocationBehaviorHost.ActorType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Request(new BehaviorCreate(7))
            .Async();
        var remoteRef = Assert.IsType<ZLinkActorCreateResult.Created>(remoteCreated).Actor;
        Assert.Equal(target.LocalNodeRid, remoteRef.NodeRid);

        // Hold capture ONLY for the host RelocateAsync (after initial Join finishes).
        var captureGate = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        trace.SourceActorCaptureGate = captureGate.Task;
        var relocateTask = source
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    Deadline = DefaultTimeout,
                }
            )
            .AsTask();

        // Wait until source transitions to Relocating (or finishes early).
        var deadline = DateTimeOffset.UtcNow + DefaultTimeout;
        while (
            source.Services.GetRequiredService<IZLinkFrameworkRuntime>().Status.State
                != ZLinkFrameworkRuntimeState.Relocating
            && !relocateTask.IsCompleted
            && DateTimeOffset.UtcNow < deadline
        )
            await Task.Delay(10);
        if (relocateTask.IsCompleted)
        {
            var early = await relocateTask;
            Assert.Fail(
                $"RelocateAsync finished early without staying in Relocating: Outcome={early.Outcome}, Reason={early.Reason}"
            );
        }
        try
        {
            Assert.Equal(
                ZLinkFrameworkRuntimeState.Relocating,
                source.Services.GetRequiredService<IZLinkFrameworkRuntime>().Status.State
            );

            // 1. create Spot rejected with Unavailable (host relocation §7)
            var spotEx = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await source
                    .Services.GetRequiredService<IZLinkSpotManager>()
                    .GetOrCreate($"lc-new-spot-{Guid.NewGuid():N}", RelocationBehaviorHost.SpotType)
                    .InMesh(RelocationBehaviorHost.MeshName)
                    .Timeout(DefaultTimeout)
                    .Async()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, spotEx.Kind);
            var createErrorKind = spotEx.Kind;

            // 2. create Actor rejected with exact same error kind
            var actorEx = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await source
                    .Services.GetRequiredService<IZLinkActorManager>()
                    .GetOrCreate(
                        $"lc-new-actor-{Guid.NewGuid():N}",
                        RelocationBehaviorHost.ActorType
                    )
                    .InMesh(RelocationBehaviorHost.MeshName)
                    .Request(new BehaviorCreate(1))
                    .Async()
            );
            Assert.Equal(createErrorKind, actorEx.Kind);

            // 3. local-initiated Join rejected with exact same error kind
            Assert.True(source.Runtime.TryGetActorState(actorId, out var sourceState));
            var localJoinEx = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await source.Runtime.JoinActorAsync(
                    spotId,
                    sourceState.Actor!,
                    ZLinkMessage.Empty,
                    operationId: null
                )
            );
            Assert.Equal(createErrorKind, localJoinEx.Kind);

            // 4. incoming remote Join from target node rejected with exact same error kind
            await target
                .Services.GetRequiredService<IZLinkActorClient>()
                .RequestToActor(remoteActorId, new BeginBehaviorJoin(spotId, DefaultTimeout))
                .Timeout(DefaultTimeout)
                .Async<BehaviorAck>();
            await WaitUntilAsync(() =>
                Task.FromResult(trace.JoinCompletions.Any(c => c.Node == "target"))
            );
            var remoteOutcome = trace.JoinCompletions.Single(c => c.Node == "target");
            Assert.Equal("target", remoteOutcome.Node);
            var remoteFailed = Assert.IsType<ZLinkActorJoinCompletion.Failed>(
                remoteOutcome.Completion
            );
            Assert.Equal(createErrorKind, remoteFailed.Kind);

            // 5. LeaveActorAsync rejected with exact same error kind, membership & OnLeaveActor unchanged
            var spotActivation = Assert.IsType<ZLinkUserSpotActivation>(sourceState.LiveActivation);
            var leaveEx = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await ((IZLinkSpotContext)spotActivation).LeaveActorAsync(sourceState.Actor!)
            );
            Assert.Equal(createErrorKind, leaveEx.Kind);
            Assert.Equal(0, Volatile.Read(ref leaveCount));
            Assert.DoesNotContain("targetMembershipLeaveCallback", trace.Events);
            Assert.True(spotActivation.TryGetJoinedActor(actorId, out _));
        }
        finally
        {
            captureGate.TrySetResult();
        }

        var relocated = await relocateTask.WaitAsync(DefaultTimeout);
        Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, relocated.Outcome);
        await WaitForSteadySpotAndActorAsync(store, spotId, actorId).WaitAsync(DefaultTimeout);
        await WaitForSteadyActorAuthorityAsync(store, remoteActorId).WaitAsync(DefaultTimeout);
        var repo = new ZLinkProviderLocationRepository(store);
        var movedActorRead = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await repo.ReadAuthorityAsync(ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId))
        );
        Assert.True(
            ZLinkActorAuthorityPayloadCodec.TryDecode(
                movedActorRead.Snapshot.Payload.Span,
                out var movedActorAuthority
            )
        );
        Assert.Equal(target.LocalNodeRid, movedActorAuthority.NodeRid);
        Assert.Equal(spotId, movedActorAuthority.CurrentSpotId);
        var remoteActorRead = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await repo.ReadAuthorityAsync(
                ZLinkActorAuthorityPayloadCodec.AuthorityKey(remoteActorId)
            )
        );
        Assert.True(
            ZLinkActorAuthorityPayloadCodec.TryDecode(
                remoteActorRead.Snapshot.Payload.Span,
                out var remoteActorAuthority
            )
        );
        Assert.Equal(target.LocalNodeRid, remoteActorAuthority.NodeRid);
    }

    [Fact]
    public async Task Host_relocation_waits_for_in_flight_join_before_fixing_inventory()
    {
        var actorId = $"lc-inflight-join-{Guid.NewGuid():N}";
        var spotId = $"lc-inflight-spot-{Guid.NewGuid():N}";
        var trace = new RelocationBehaviorTrace
        {
            ActorId = actorId,
            ExpectedJoinAccepted = null,
            CaptureNodes = ["source"],
            RestoreNodes = ["target"],
        };
        trace.ReleaseTargetLifecycle.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();
        var joinAdmissionEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseJoinAdmission = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        trace.BeforeTargetAdmissionReply = async () =>
        {
            joinAdmissionEntered.TrySetResult();
            await releaseJoinAdmission.Task;
        };

        var store = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            roots,
            registerTargetSpot: true,
            relocateSpots: true
        );
        // Create Actor and Spot on source before starting target so placement is deterministic.
        var createdActor = Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Async()
        );
        Assert.Equal(source.LocalNodeRid, createdActor.Actor.NodeRid);
        var createdSpot = await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(spotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Timeout(DefaultTimeout)
            .Async();
        Assert.Equal(source.LocalNodeRid, createdSpot.Spot.NodeRid);

        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            roots,
            registerTargetSpot: true,
            relocateSpots: true
        );
        trace.TargetNodeRid = target.LocalNodeRid;
        await RelocationBehaviorConformanceTests.WaitForRelocationPeerPairAsync(source, target);

        trace.ReleaseJoinHandler.TrySetResult();
        var joinCompletion = trace.ObserveAsync("publicJoinCompleted");
        await source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new BeginBehaviorJoin(spotId, DefaultTimeout))
            .Timeout(DefaultTimeout)
            .Async<BehaviorAck>();
        await joinAdmissionEntered.Task.WaitAsync(DefaultTimeout);

        var relocateTask = source
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    Deadline = DefaultTimeout,
                }
            )
            .AsTask();

        await Task.Delay(150);
        Assert.False(relocateTask.IsCompleted);
        Assert.NotEqual(
            ZLinkFrameworkRuntimeState.Relocating,
            source.Services.GetRequiredService<IZLinkFrameworkRuntime>().Status.State
        );

        releaseJoinAdmission.TrySetResult();
        await joinCompletion.WaitAsync(DefaultTimeout);
        var joinEntry = Assert.Single(trace.JoinCompletions);
        Assert.True(
            joinEntry.Completion is ZLinkActorJoinCompletion.Accepted,
            $"In-flight join on node={joinEntry.Node} completed as {joinEntry.Completion} (events={string.Join(",", trace.Events)})"
        );
        var relocated = await relocateTask.WaitAsync(DefaultTimeout);
        Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, relocated.Outcome);
        await WaitForSteadySpotAndActorAsync(store, spotId, actorId).WaitAsync(DefaultTimeout);
        var repo = new ZLinkProviderLocationRepository(store);
        var finalActorRead = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await repo.ReadAuthorityAsync(ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId))
        );
        Assert.True(
            ZLinkActorAuthorityPayloadCodec.TryDecode(
                finalActorRead.Snapshot.Payload.Span,
                out var finalActorAuthority
            )
        );
        Assert.Equal(target.LocalNodeRid, finalActorAuthority.NodeRid);
        Assert.Equal(spotId, finalActorAuthority.CurrentSpotId);
    }

    [Fact]
    public async Task Relocate_completes_promptly_under_continuous_membership_traffic()
    {
        const int actorCount = 16;
        var spotId = $"lc-traffic-spot-{Guid.NewGuid():N}";
        var trace = new RelocationBehaviorTrace();
        trace.ReleaseJoinHandler.TrySetResult();
        trace.ReleaseTargetLifecycle.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();
        var store = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        Task<RelocationBehaviorHost> Start(string name) =>
            RelocationBehaviorHost.StartAsync(
                name,
                trace,
                store,
                roots,
                registerTargetSpot: false,
                configureServices: s =>
                {
                    s.AddSingleton(new LifecycleMessageSink(new(), done));
                    s.AddTransient<LifecycleLeaveHandler>();
                    s.AddSingleton(new LeaveHook(() => { }, _ => { }));
                },
                configureObjects: (_, objects) =>
                    objects.AddSpotFactory<LifecycleSpot>(
                        LifecycleSpot.StableType,
                        f => f.PreserveStateWith<LifecycleSpotAdapter>()
                    )
            );

        await using var source = await Start("source");
        var ids = Enumerable
            .Range(0, actorCount)
            .Select(i => $"lc-traffic-{i}-{Guid.NewGuid():N}")
            .ToArray();
        foreach (var id in ids)
            await CreateActorAsync(source, id);
        await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(spotId, LifecycleSpot.StableType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Timeout(DefaultTimeout)
            .Async();
        await using var target = await Start("target");
        trace.TargetNodeRid = target.LocalNodeRid;
        await RelocationBehaviorConformanceTests.WaitForRelocationPeerPairAsync(source, target);

        using var stop = new CancellationTokenSource();
        var endedReasons = new ConcurrentQueue<ZLinkFrameworkErrorKind?>();
        var trafficStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        long completedJoins = 0;
        var loops = ids.Select(id =>
                Task.Run(async () =>
                {
                    while (!stop.IsCancellationRequested)
                    {
                        try
                        {
                            if (!source.Runtime.TryGetActorState(id, out var state))
                                return;
                            await source.Runtime.JoinActorAsync(
                                spotId,
                                state.Actor!,
                                ZLinkMessage.Empty,
                                operationId: null
                            );
                            if (Interlocked.Increment(ref completedJoins) >= actorCount)
                                trafficStarted.TrySetResult();
                            await Task.Delay(1);
                            await (
                                (IZLinkSpotContext)(ZLinkUserSpotActivation)state.LiveActivation!
                            ).LeaveActorAsync(state.Actor!);
                            await Task.Delay(1);
                        }
                        catch (ZLinkFrameworkException ex)
                        {
                            endedReasons.Enqueue(ex.Kind);
                            return;
                        }
                    }
                })
            )
            .ToArray();

        await trafficStarted.Task.WaitAsync(DefaultTimeout);
        var relocated = await source
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    Deadline = TimeSpan.FromSeconds(8),
                }
            );
        stop.Cancel();
        await Task.WhenAll(loops).WaitAsync(DefaultTimeout);

        Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, relocated.Outcome);
        Assert.Contains(endedReasons, kind => kind == ZLinkFrameworkErrorKind.Unavailable);
    }

    [Fact]
    public async Task Target_wait_keeps_admission_open_for_create_join_leave_and_stream_then_relocates()
    {
        var initialActorId = $"lc-tw-init-{Guid.NewGuid():N}";
        var newActorId = $"lc-tw-new-{Guid.NewGuid():N}";
        var spotId = $"lc-tw-spot-{Guid.NewGuid():N}";
        var trace = new RelocationBehaviorTrace();
        trace.ReleaseJoinHandler.TrySetResult();
        trace.ReleaseTargetLifecycle.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();
        var store = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        var streamHandler = new SealStageHandler();
        var targetWaitEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            roots,
            registerTargetSpot: false,
            streamHandler: streamHandler,
            meshResolverWrapper: inner => new SignalingMeshNodeResolver(
                inner,
                () => targetWaitEntered.TrySetResult()
            ),
            configureServices: s =>
            {
                s.AddSingleton(new LifecycleMessageSink(new(), done));
                s.AddTransient<LifecycleLeaveHandler>();
                s.AddSingleton(new LeaveHook(() => { }, _ => { }));
            },
            configureObjects: (_, objects) =>
                objects.AddSpotFactory<LifecycleSpot>(
                    LifecycleSpot.StableType,
                    f => f.PreserveStateWith<LifecycleSpotAdapter>()
                )
        );
        await CreateActorAsync(source, initialActorId);
        await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(spotId, LifecycleSpot.StableType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Timeout(DefaultTimeout)
            .Async();

        var relocateTask = source
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    Deadline = TimeSpan.FromSeconds(10),
                }
            )
            .AsTask();

        await targetWaitEntered.Task.WaitAsync(DefaultTimeout);
        await Task.Delay(50);
        Assert.False(relocateTask.IsCompleted);
        Assert.Equal(
            ZLinkFrameworkRuntimeState.Serving,
            source.Services.GetRequiredService<IZLinkFrameworkRuntime>().Status.State
        );

        // Create succeeds while waiting for an eligible target.
        await CreateActorAsync(source, newActorId);

        // Join succeeds while waiting for an eligible target.
        Assert.True(source.Runtime.TryGetActorState(newActorId, out var newState));
        var join = await source.Runtime.JoinActorAsync(
            spotId,
            newState.Actor!,
            ZLinkMessage.Empty,
            operationId: null
        );
        Assert.IsType<ZLinkActorJoinResult.Accepted>(join);

        // LeaveActor succeeds while waiting for an eligible target.
        var spotActivation = Assert.IsType<ZLinkUserSpotActivation>(newState.LiveActivation);
        await ((IZLinkSpotContext)spotActivation).LeaveActorAsync(newState.Actor!);

        // New STREAM session succeeds (not rejected with ServerDrain) while waiting for a target.
        var streamEndpoint = source
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .GetListenerStatus(ZLinkListenerKind.Stream, "bound-member-stream")
            .Endpoint!;
        await using var connector = ZlinkStreamConnectorFactory.Create(
            new ZlinkStreamConnectorOptions
            {
                Endpoint = new Uri(streamEndpoint),
                DispatchMode = ZlinkStreamDispatchMode.Immediate,
                Reconnect = new ZlinkStreamReconnectOptions { Enabled = false },
                Heartbeat = new ZlinkStreamHeartbeatOptions { Enabled = false },
            }
        );
        ZlinkStreamCloseReason? closeReason = null;
        using var onDisconnect = connector.OnDisconnected(
            (closed, _) =>
            {
                closeReason = closed.CloseReason;
                return ValueTask.CompletedTask;
            }
        );
        await connector.Connect.Async();
        await connector.Send(new SealStageBind(initialActorId)).Async();
        await streamHandler.Bound.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var info = await connector
            .Request(new SealStageSessionInfoRequest())
            .Async<SealStageSessionInfo>();
        Assert.Equal(initialActorId, info.ActorId);
        Assert.Null(closeReason);

        // Now start target and verify relocation finishes cleanly.
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            roots,
            registerTargetSpot: false,
            configureServices: s =>
            {
                s.AddSingleton(new LifecycleMessageSink(new(), done));
                s.AddTransient<LifecycleLeaveHandler>();
                s.AddSingleton(new LeaveHook(() => { }, _ => { }));
            },
            configureObjects: (_, objects) =>
                objects.AddSpotFactory<LifecycleSpot>(
                    LifecycleSpot.StableType,
                    f => f.PreserveStateWith<LifecycleSpotAdapter>()
                )
        );
        await RelocationBehaviorConformanceTests.WaitForRelocationPeerPairAsync(source, target);

        var relocated = await relocateTask.WaitAsync(DefaultTimeout);
        Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, relocated.Outcome);
    }

    [Theory]
    [InlineData(ZLinkFrameworkRelocationReason.None)]
    [InlineData(ZLinkFrameworkRelocationReason.TargetUnavailable)]
    [InlineData(ZLinkFrameworkRelocationReason.ShutdownRequested)]
    public async Task Actor_drain_waits_for_a_missing_target_after_admission_closes(
        ZLinkFrameworkRelocationReason expected
    )
    {
        var trace = new RelocationBehaviorTrace();
        trace.ReleaseJoinHandler.TrySetResult();
        trace.ReleaseTargetLifecycle.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();
        var store = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        var clock = new ControllableTimeProvider(DateTimeOffset.UtcNow);
        var poll = TimeSpan.FromMilliseconds(37);
        var waiting = new TaskCompletionSource<Task>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var available = false;
        IZLinkFrameworkRuntime? lifecycle = null;
        bool HideTarget()
        {
            if (lifecycle?.Status.State != ZLinkFrameworkRuntimeState.Relocating)
                return false;
            if (Volatile.Read(ref available))
                return false;
            waiting.TrySetResult(clock.WaitForNextTimerAsync(poll));
            return true;
        }

        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            roots,
            registerTargetSpot: false,
            pollingInterval: poll,
            timeProvider: clock,
            meshResolverWrapper: inner => new SignalingMeshNodeResolver(
                inner,
                hideTargets: HideTarget
            ),
            locationTimeProvider: TimeProvider.System
        );
        var actorId = $"route-gap-{Guid.NewGuid():N}";
        await CreateActorAsync(source, actorId);
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            roots,
            registerTargetSpot: false
        );
        trace.TargetNodeRid = target.LocalNodeRid;
        var resolver = source.Runtime.Services.GetRequiredService<ZLinkStoreLocationResolvers>();
        await WaitUntilAsync(async () =>
        {
            var nodes = await resolver.ListLiveMeshNodesAsync(RelocationBehaviorHost.MeshName);
            return nodes.Any(node => node.Rid == target.LocalNodeRid)
                && source
                    .Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
                    .Node.ObservePeerRoute(target.LocalNodeRid)
                    .ReadyGeneration != 0;
        });
        lifecycle = source.Services.GetRequiredService<IZLinkFrameworkRuntime>();
        var relocation = lifecycle
            .RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    Deadline = DefaultTimeout,
                }
            )
            .AsTask();
        var pending = waiting.Task.Unwrap();
        var first = await Task.WhenAny(pending, relocation).WaitAsync(DefaultTimeout);
        Assert.Same(pending, first);
        Assert.True(source.Runtime.DrainAdmission.IsDraining);
        if (expected == ZLinkFrameworkRelocationReason.ShutdownRequested)
        {
            var shutdown = lifecycle.ShutdownAsync(DefaultTimeout).AsTask();
            var interrupted = await relocation.WaitAsync(DefaultTimeout);
            Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, interrupted.Outcome);
            Assert.Equal(expected, interrupted.Reason);
            var stopped = await shutdown.WaitAsync(DefaultTimeout);
            Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, stopped.Outcome);
            return;
        }

        var recovers = expected == ZLinkFrameworkRelocationReason.None;
        Volatile.Write(ref available, recovers);
        await clock
            .AdvanceMonotonicAndFireTimerAsync(recovers ? poll : DefaultTimeout, poll)
            .WaitAsync(DefaultTimeout);

        var result = await relocation.WaitAsync(DefaultTimeout);
        Assert.Equal(expected, result.Reason);
        if (recovers)
        {
            Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, result.Outcome);
            Assert.True(target.Runtime.TryGetActorState(actorId, out _));
        }
        else
        {
            Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, result.Outcome);
            Assert.Equal(ZLinkFrameworkRuntimeState.Serving, lifecycle.Status.State);
            Assert.False(source.Runtime.DrainAdmission.IsDraining);
        }
    }

    [Fact]
    public async Task Standalone_actor_waits_for_admission_after_target_descriptor_is_serving()
    {
        var trace = new RelocationBehaviorTrace();
        trace.ReleaseJoinHandler.TrySetResult();
        trace.ReleaseTargetLifecycle.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();
        var store = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        var discovery = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var secondScan = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        Action? observeScan = null;

        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            roots,
            registerTargetSpot: false,
            autoConnectGate: discovery.Task,
            meshResolverWrapper: inner => new SignalingMeshNodeResolver(
                inner,
                () => observeScan?.Invoke()
            )
        );
        await CreateActorAsync(source, $"waiting-actor-{Guid.NewGuid():N}");
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            roots,
            registerTargetSpot: false,
            autoConnectGate: discovery.Task
        );

        var resolver = source.Runtime.Services.GetRequiredService<ZLinkStoreLocationResolvers>();
        await WaitUntilAsync(async () =>
        {
            var nodes = await resolver.ListLiveMeshNodesAsync(RelocationBehaviorHost.MeshName);
            return nodes.Any(node =>
                node.Rid == target.LocalNodeRid && node.State == ZLinkFrameworkRuntimeState.Serving
            );
        });
        var mesh = source.Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName).Node;
        Assert.Equal(0UL, mesh.ObservePeerRoute(target.LocalNodeRid).ReadyGeneration);

        var lifecycle = source.Services.GetRequiredService<IZLinkFrameworkRuntime>();
        var scans = 0;
        observeScan = () =>
        {
            if (Interlocked.Increment(ref scans) == 2)
                secondScan.TrySetResult(source.Runtime.DrainAdmission.IsDraining);
        };
        var relocation = lifecycle
            .RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    Deadline = DefaultTimeout,
                }
            )
            .AsTask();
        try
        {
            // A descriptor alone must leave admission open on the next target scan.
            var draining = await secondScan.Task.WaitAsync(DefaultTimeout);
            Assert.False(draining);
            Assert.False(relocation.IsCompleted);
            Assert.Equal(ZLinkFrameworkRuntimeState.Serving, lifecycle.Status.State);
        }
        finally
        {
            discovery.TrySetResult();
        }

        var result = await relocation.WaitAsync(DefaultTimeout);
        Assert.Equal(
            (ZLinkFrameworkRelocationOutcome.Relocated, ZLinkFrameworkRelocationReason.None),
            (result.Outcome, result.Reason)
        );
    }

    [Fact]
    public async Task Target_wait_keeps_admission_open_when_only_inflight_creation_exists()
    {
        var actorId = $"lc-tw-inflight-{Guid.NewGuid():N}";
        var trace = new RelocationBehaviorTrace();
        trace.ReleaseJoinHandler.TrySetResult();
        trace.ReleaseTargetLifecycle.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();
        var inner = new ZLinkInMemoryProviderLocationStore();
        var faultStore = new FaultInjectingLocationStore(inner);
        var roots = new SynchronizedRelocationStore();
        var actorMetaKey = ZLinkProviderLocationRepository.AuthorityMetaKey(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
        );
        var createWriteEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseCreateWrite = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var targetLookupSeen = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            faultStore,
            roots,
            registerTargetSpot: false,
            meshResolverWrapper: innerResolver => new SignalingMeshNodeResolver(
                innerResolver,
                () => targetLookupSeen.TrySetResult()
            )
        );
        var sourceOwnerId = source.Runtime.LocationLifecycle!.OwnerToken.OwnerId;
        faultStore.OnBeforeWriteAsync = async (req, ct) =>
        {
            if (IsActorOwnedBy(req, actorMetaKey, sourceOwnerId))
            {
                createWriteEntered.TrySetResult();
                await releaseCreateWrite.Task.WaitAsync(ct);
            }
        };

        var createTask = CreateActorAsync(source, actorId);
        try
        {
            await createWriteEntered.Task.WaitAsync(DefaultTimeout);
            Assert.Equal(1, source.Runtime.DrainAdmission.SnapshotActorAdmissions().ActiveCount);

            var relocateTask = source
                .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                .RelocateAsync(
                    new ZLinkFrameworkRelocationOptions
                    {
                        Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                        Deadline = TimeSpan.FromSeconds(10),
                    }
                )
                .AsTask();

            // Must inspect target availability instead of treating the host as empty
            // and closing admission into Relocated while creation is in-flight.
            await targetLookupSeen.Task.WaitAsync(DefaultTimeout);
            await Task.Delay(50);
            Assert.False(relocateTask.IsCompleted);
            Assert.Equal(
                ZLinkFrameworkRuntimeState.Serving,
                source.Services.GetRequiredService<IZLinkFrameworkRuntime>().Status.State
            );
            Assert.False(source.Runtime.DrainAdmission.IsDraining);
            Assert.True(source.Runtime.DrainAdmission.TryEnterActorAdmission(out var probeLease));
            probeLease.Dispose();

            await using var target = await RelocationBehaviorHost.StartAsync(
                "target",
                trace,
                faultStore,
                roots,
                registerTargetSpot: false
            );
            await RelocationBehaviorConformanceTests.WaitForRelocationPeerPairAsync(source, target);

            releaseCreateWrite.TrySetResult();
            await createTask.WaitAsync(DefaultTimeout);
            var relocated = await relocateTask.WaitAsync(DefaultTimeout);
            Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, relocated.Outcome);
            await WaitForSteadyActorAuthorityAsync(faultStore, actorId).WaitAsync(DefaultTimeout);
            var repo = new ZLinkProviderLocationRepository(faultStore);
            var read = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await repo.ReadAuthorityAsync(ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId))
            );
            Assert.True(
                ZLinkActorAuthorityPayloadCodec.TryDecode(read.Snapshot.Payload.Span, out var final)
            );
            Assert.Equal(target.LocalNodeRid, final.NodeRid);
        }
        finally
        {
            releaseCreateWrite.TrySetResult();
        }
    }

    [Fact]
    public async Task Blocked_relocation_reopens_admission_for_subsequent_join()
    {
        var actorId = $"lc-reopen-actor-{Guid.NewGuid():N}";
        var subsequentActorId = $"lc-reopen-next-{Guid.NewGuid():N}";
        var spotId = $"lc-reopen-spot-{Guid.NewGuid():N}";
        var trace = new RelocationBehaviorTrace
        {
            ActorId = actorId,
            ExpectedJoinAccepted = null,
            CaptureNodes = ["source"],
            RestoreNodes = ["target"],
        };
        trace.ReleaseTargetLifecycle.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();
        var joinAdmissionEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseJoinAdmission = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        trace.BeforeTargetAdmissionReply = async () =>
        {
            joinAdmissionEntered.TrySetResult();
            await releaseJoinAdmission.Task;
        };

        var store = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            roots,
            registerTargetSpot: true,
            relocateSpots: true
        );
        await CreateActorAsync(source, actorId);
        await CreateActorAsync(source, subsequentActorId);
        await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(spotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Timeout(DefaultTimeout)
            .Async();

        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            roots,
            registerTargetSpot: true,
            relocateSpots: true
        );
        trace.TargetNodeRid = target.LocalNodeRid;
        await RelocationBehaviorConformanceTests.WaitForRelocationPeerPairAsync(source, target);

        trace.ReleaseJoinHandler.TrySetResult();
        var joinCompletion = trace.ObserveAsync("publicJoinCompleted");
        try
        {
            await source
                .Services.GetRequiredService<IZLinkActorClient>()
                .RequestToActor(actorId, new BeginBehaviorJoin(spotId, DefaultTimeout))
                .Timeout(DefaultTimeout)
                .Async<BehaviorAck>();
            await joinAdmissionEntered.Task.WaitAsync(DefaultTimeout);

            var blocked = await source
                .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                .RelocateAsync(
                    new ZLinkFrameworkRelocationOptions
                    {
                        Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                        Deadline = TimeSpan.FromMilliseconds(500),
                    }
                );
            Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, blocked.Outcome);
            Assert.Equal(ZLinkFrameworkRelocationReason.DeadlineExceeded, blocked.Reason);
            Assert.Equal(
                ZLinkFrameworkRuntimeState.Serving,
                source.Services.GetRequiredService<IZLinkFrameworkRuntime>().Status.State
            );
            Assert.False(source.Runtime.DrainAdmission.IsDraining);
        }
        finally
        {
            releaseJoinAdmission.TrySetResult();
        }

        await joinCompletion.WaitAsync(DefaultTimeout);
        await WaitForSteadySpotAndActorAsync(store, spotId, actorId).WaitAsync(DefaultTimeout);

        Assert.True(source.Runtime.TryGetActorState(subsequentActorId, out var state));
        var join = await source.Runtime.JoinActorAsync(
            spotId,
            state.Actor!,
            ZLinkMessage.Empty,
            operationId: null
        );
        Assert.IsType<ZLinkActorJoinResult.Accepted>(join);
    }

    private static IReadOnlyList<Message> EncodeSpotCallParts<TMessage>(
        ZLinkFrameworkRuntime runtime,
        ZLinkSpotHandleSnapshot snapshot,
        ZLinkMessageKind kind,
        TMessage message,
        string? instanceSpotType
    )
    {
        var header = ZLinkClientCallCodec.CreateEnvelope(
            runtime.Registration.TimeProvider,
            kind,
            snapshot.RouterChannelId,
            ZLinkMessageNameResolver.ResolveFromMessage(message)
        );
        return ZLinkClientCallCodec.EncodeOutboundParts(
            runtime.Flow,
            new ZLinkOutboundMessage(
                instanceSpotType is not null
                    ? ZLinkDispatchErrorSurface.InstanceSpot
                    : ZLinkDispatchErrorSurface.SpotRoute,
                kind == ZLinkMessageKind.Request
                    ? ZLinkDispatchMessageKind.Request
                    : ZLinkDispatchMessageKind.Send,
                header.MessageName,
                MeshName: snapshot.RouterChannelId,
                SpotId: snapshot.SpotId,
                InstanceSpotType: instanceSpotType,
                TargetRid: snapshot.NodeRid
            ),
            header,
            message,
            runtime.Registration.Codecs
        );
    }

    private static BehaviorAck DecodeSpotAck(
        ZLinkFrameworkRuntime runtime,
        IReadOnlyList<Message> parts
    )
    {
        try
        {
            return ZLinkEnvelopeReplyDecoder.Decode<BehaviorAck>(
                parts,
                "Spot reply was empty.",
                "Spot reply returned an error.",
                runtime.Registration.Codecs,
                runtime.Flow.CaptureEnabled
            );
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }
    }

    private static async Task CreateActorAsync(RelocationBehaviorHost host, string actorId) =>
        Assert.IsType<ZLinkActorCreateResult.Created>(
            await host
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Async()
        );

    private static bool IsActorOwnedBy(
        ZLinkStoreWriteRequest request,
        ZLinkStoreKey metaKey,
        string ownerId,
        bool? hasRelocation = null
    )
    {
        var put = request
            .Mutations.OfType<ZLinkStoreMutation.Put>()
            .SingleOrDefault(mutation => mutation.Key == metaKey);
        if (put is null)
            return false;
        using var doc = JsonDocument.Parse(put.Bytes);
        if (
            !doc.RootElement.TryGetProperty("ownerId", out var owner)
            || owner.GetString() != ownerId
        )
            return false;
        if (hasRelocation is null)
            return true;
        var present =
            doc.RootElement.TryGetProperty("aggregate", out var agg)
            && agg.ValueKind == JsonValueKind.Object
            && agg.TryGetProperty("relocation", out var rel)
            && rel.ValueKind == JsonValueKind.Object;
        return present == hasRelocation.Value;
    }

    private static bool HasRelocationPhase(
        ZLinkStoreWriteRequest request,
        ZLinkStoreKey metaKey,
        string phase
    )
    {
        var put = request
            .Mutations.OfType<ZLinkStoreMutation.Put>()
            .SingleOrDefault(mutation => mutation.Key == metaKey);
        if (put is null)
            return false;
        using var doc = JsonDocument.Parse(put.Bytes);
        return doc.RootElement.TryGetProperty("aggregate", out var agg)
            && agg.ValueKind == JsonValueKind.Object
            && agg.TryGetProperty("relocation", out var rel)
            && rel.ValueKind == JsonValueKind.Object
            && rel.TryGetProperty("phase", out var p)
            && p.GetString() == phase;
    }

    private static bool IsSpotOwnedBy(
        ZLinkStoreWriteRequest request,
        ZLinkStoreKey metaKey,
        string ownerId,
        bool? hasRelocation = null
    ) => IsActorOwnedBy(request, metaKey, ownerId, hasRelocation);

    private static async Task WaitForSteadySpotAsync(IZLinkLocationStore store, string spotId)
    {
        var repo = new ZLinkProviderLocationRepository(store);
        var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId);
        while (true)
        {
            var read = await repo.ReadAuthorityAsync(key);
            if (read is ZLinkAuthorityReadResult.Found found && found.Snapshot.Relocation is null)
                return;
            await Task.Delay(25);
        }
    }

    private static async Task WaitForSteadySpotAndActorAsync(
        IZLinkLocationStore store,
        string spotId,
        string actorId
    )
    {
        await WaitForSteadySpotAsync(store, spotId);
        await WaitForSteadyActorAuthorityAsync(store, actorId);
    }

    private static async Task WaitForSteadyActorAuthorityAsync(
        IZLinkLocationStore store,
        string actorId
    )
    {
        var repo = new ZLinkProviderLocationRepository(store);
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
        while (true)
        {
            var read = await repo.ReadAuthorityAsync(key);
            if (read is ZLinkAuthorityReadResult.Found found && found.Snapshot.Relocation is null)
                return;
            await Task.Delay(25);
        }
    }

    private static async Task WaitUntilAsync(Func<Task<bool>> predicate, TimeSpan? timeout = null)
    {
        var limit = timeout ?? DefaultTimeout;
        var deadline = DateTimeOffset.UtcNow + limit;
        while (DateTimeOffset.UtcNow < deadline)
        {
            if (await predicate())
                return;
            await Task.Delay(25);
        }
        Assert.Fail($"Condition was not met within {limit}.");
    }

    private sealed record LifecycleSpotPing(string Marker);

    private sealed record LifecycleSpotSendPing(string Marker);

    private sealed record LifecycleLeaveRequest;

    private sealed class LifecycleMessageSink(
        ConcurrentQueue<(string Marker, string Node)> delivered,
        TaskCompletionSource oneWayDone
    )
    {
        internal void Record(string marker, string node)
        {
            delivered.Enqueue((marker, node));
            if (marker == "first-send")
                oneWayDone.TrySetResult();
        }
    }

    private sealed class LeaveHook(Action onLeave, Action<Exception?> onResult)
    {
        internal void Left() => onLeave();

        internal void Result(Exception? ex) => onResult(ex);
    }

    private static readonly System.Runtime.CompilerServices.ConditionalWeakTable<
        RelocationBehaviorTrace,
        LifecycleMessageSink
    > LifecycleSinks = new();

    private sealed class LifecycleSpot(IZLinkSpotContext context) : IZLinkSpot<BehaviorActor>
    {
        internal const string StableType = "lc-user-spot";
        public IZLinkSpotContext Context { get; } = context;

        public void Configure()
        {
            Context.Handlers.AddActorPacket<LifecycleLeaveHandler, BehaviorActor>(
                nameof(LifecycleLeaveRequest)
            );
        }

        public ValueTask<ZLinkSpotCreateResponse> OnCreateAsync(
            ZLinkMessage request,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(ZLinkSpotCreateResponse.Accept());

        public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId,
            ZLinkMessage request,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept(request));

        public ValueTask OnJoinedActorAsync(
            BehaviorActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(
            BehaviorActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;
    }

    private sealed class LifecycleActorEntryPingHandler(
        RelocationBehaviorTrace trace,
        BehaviorNode node
    )
        : IZLinkEntrySpotActorRequestHandler<
            BehaviorEntrySpot,
            BehaviorActor,
            LifecycleSpotPing,
            BehaviorAck
        >
    {
        public ValueTask<BehaviorAck> HandleAsync(
            BehaviorEntrySpot spot,
            BehaviorActor actor,
            IZLinkMessageContext context,
            LifecycleSpotPing request,
            CancellationToken cancellationToken
        )
        {
            if (LifecycleSinks.TryGetValue(trace, out var sink))
                sink.Record(request.Marker, node.Name);
            return ValueTask.FromResult(new BehaviorAck(request.Marker));
        }
    }

    private sealed class LifecycleActorEntrySendHandler(
        RelocationBehaviorTrace trace,
        BehaviorNode node
    ) : IZLinkEntrySpotActorSendHandler<BehaviorEntrySpot, BehaviorActor, LifecycleSpotSendPing>
    {
        public ValueTask HandleAsync(
            BehaviorEntrySpot spot,
            BehaviorActor actor,
            IZLinkMessageContext context,
            LifecycleSpotSendPing message,
            CancellationToken cancellationToken
        )
        {
            if (LifecycleSinks.TryGetValue(trace, out var sink))
                sink.Record(message.Marker, node.Name);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class LifecycleActorTargetPingHandler(
        RelocationBehaviorTrace trace,
        BehaviorNode node
    )
        : IZLinkSpotActorRequestHandler<
            BehaviorTargetSpot,
            BehaviorActor,
            LifecycleSpotPing,
            BehaviorAck
        >
    {
        public ValueTask<BehaviorAck> HandleAsync(
            BehaviorTargetSpot spot,
            BehaviorActor actor,
            IZLinkMessageContext context,
            LifecycleSpotPing request,
            CancellationToken cancellationToken
        )
        {
            if (LifecycleSinks.TryGetValue(trace, out var sink))
                sink.Record(request.Marker, node.Name);
            return ValueTask.FromResult(new BehaviorAck(request.Marker));
        }
    }

    private sealed class LifecycleActorTargetSendHandler(
        RelocationBehaviorTrace trace,
        BehaviorNode node
    ) : IZLinkSpotActorSendHandler<BehaviorTargetSpot, BehaviorActor, LifecycleSpotSendPing>
    {
        public ValueTask HandleAsync(
            BehaviorTargetSpot spot,
            BehaviorActor actor,
            IZLinkMessageContext context,
            LifecycleSpotSendPing message,
            CancellationToken cancellationToken
        )
        {
            if (LifecycleSinks.TryGetValue(trace, out var sink))
                sink.Record(message.Marker, node.Name);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class LifecycleSpotAdapter : IZLinkSpotRelocationAdapter<LifecycleSpot>
    {
        public ValueTask<byte[]> CaptureAsync(
            LifecycleSpot spot,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(Array.Empty<byte>());

        public ValueTask RestoreAsync(
            LifecycleSpot spot,
            ReadOnlyMemory<byte> payload,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;
    }

    private sealed class LifecycleSpotSendHandler(LifecycleMessageSink sink, BehaviorNode node)
        : IZLinkSpotPacketHandler<LifecycleSpot, LifecycleSpotSendPing>
    {
        public ValueTask HandleAsync(
            LifecycleSpot spot,
            IZLinkMessageContext context,
            LifecycleSpotSendPing message,
            CancellationToken cancellationToken
        )
        {
            sink.Record(message.Marker, node.Name);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class LifecycleSpotRequestHandler(LifecycleMessageSink sink, BehaviorNode node)
        : IZLinkSpotRequestHandler<LifecycleSpot, LifecycleSpotPing, BehaviorAck>
    {
        public ValueTask<BehaviorAck> HandleAsync(
            LifecycleSpot spot,
            IZLinkMessageContext context,
            LifecycleSpotPing request,
            CancellationToken cancellationToken
        )
        {
            sink.Record(request.Marker, node.Name);
            return ValueTask.FromResult(new BehaviorAck(request.Marker));
        }
    }

    private sealed class LifecycleLeaveHandler(LeaveHook hook)
        : IZLinkSpotActorRequestHandler<
            LifecycleSpot,
            BehaviorActor,
            LifecycleLeaveRequest,
            BehaviorAck
        >
    {
        public async ValueTask<BehaviorAck> HandleAsync(
            LifecycleSpot spot,
            BehaviorActor actor,
            IZLinkMessageContext context,
            LifecycleLeaveRequest request,
            CancellationToken cancellationToken
        )
        {
            try
            {
                await spot.Context.LeaveActorAsync(actor, cancellationToken);
                hook.Result(null);
            }
            catch (Exception ex)
            {
                hook.Result(ex);
                throw;
            }
            return new BehaviorAck("left");
        }
    }

    private sealed class LifecycleInstanceSpot(IZLinkInstanceSpotContext context)
        : IZLinkInstanceSpot
    {
        internal const string StableType = "lc-instance-spot";
        public IZLinkInstanceSpotContext Context { get; } = context;
    }

    private sealed class LifecycleInstanceSendHandler(LifecycleMessageSink sink, BehaviorNode node)
        : IZLinkSpotPacketHandler<LifecycleInstanceSpot, LifecycleSpotSendPing>
    {
        public ValueTask HandleAsync(
            LifecycleInstanceSpot spot,
            IZLinkMessageContext context,
            LifecycleSpotSendPing message,
            CancellationToken cancellationToken
        )
        {
            sink.Record(message.Marker, node.Name);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class LifecycleInstanceRequestHandler(
        LifecycleMessageSink sink,
        BehaviorNode node
    ) : IZLinkSpotRequestHandler<LifecycleInstanceSpot, LifecycleSpotPing, BehaviorAck>
    {
        public ValueTask<BehaviorAck> HandleAsync(
            LifecycleInstanceSpot spot,
            IZLinkMessageContext context,
            LifecycleSpotPing request,
            CancellationToken cancellationToken
        )
        {
            sink.Record(request.Marker, node.Name);
            return ValueTask.FromResult(new BehaviorAck(request.Marker));
        }
    }

    private sealed class SignalingMeshNodeResolver(
        IZLinkMeshNodeLocationResolver inner,
        Action? onList = null,
        Func<bool>? hideTargets = null
    ) : IZLinkMeshNodeLocationResolver
    {
        public async ValueTask<IReadOnlyList<ZLinkMeshNodeDescriptor>> ListLiveMeshNodesAsync(
            string meshName,
            CancellationToken cancellationToken = default
        )
        {
            var result = await inner.ListLiveMeshNodesAsync(meshName, cancellationToken);
            onList?.Invoke();
            return hideTargets?.Invoke() == true ? [] : result;
        }
    }

    private sealed class FaultInjectingLocationStore(IZLinkLocationStore inner)
        : IZLinkLocationStore
    {
        internal Action<ZLinkStoreKey>? OnBeforeRead { get; set; }
        internal Action<ZLinkStoreWriteRequest>? OnBeforeWrite { get; set; }
        internal Func<
            ZLinkStoreWriteRequest,
            CancellationToken,
            ValueTask
        >? OnBeforeWriteAsync { get; set; }
        internal Action<ZLinkStoreWriteRequest>? OnAfterWrite { get; set; }

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        )
        {
            OnBeforeRead?.Invoke(key);
            return inner.ReadAsync(key, cancellationToken);
        }

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            OnBeforeWrite?.Invoke(request);
            if (OnBeforeWriteAsync is { } beforeAsync)
                await beforeAsync(request, cancellationToken);
            var result = await inner.WriteAsync(request, cancellationToken);
            if (result is ZLinkStoreWriteResult.Applied)
                OnAfterWrite?.Invoke(request);
            return result;
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);
    }
}
