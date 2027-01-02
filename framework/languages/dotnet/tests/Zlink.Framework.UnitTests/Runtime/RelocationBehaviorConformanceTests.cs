using System.Collections.Concurrent;
using System.Diagnostics;
using System.Reflection;
using System.Runtime.ExceptionServices;
using System.Text.Json;
using Google.Protobuf;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Systems.Zlink.Framework.Runtime.Protocol;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Streams;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Backend.DotNet;
using Zlink.Framework.Runtime.Backend.DotNet.Wrappers;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using Zlink.Framework.Runtime.Streams;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;
using WireCommand = Zlink.Framework.Runtime.Protocol.ServiceWireV1.ServiceRecord.CommandOneofCase;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class RelocationBehaviorConformanceTests
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Routed_actor_join_waits_for_peer_within_its_deadline(
        bool releaseBeforeDeadline
    )
    {
        using var flowListener = Environment.GetEnvironmentVariable(
            RelocationBehaviorHost.FlowPathEnvironmentVariable
        )
            is { } flowPath
            ? new TestHostMessageFlowListener(flowPath)
            : null;
        var timeout = TimeSpan.FromSeconds(5);
        var actorId = $"peer-ready-actor-{Guid.NewGuid():N}";
        var spotId = $"peer-ready-spot-{Guid.NewGuid():N}";
        var trace = new RelocationBehaviorTrace { ActorId = actorId, ExpectedJoinAccepted = null };
        var discovery = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var transport = new CanonicalRelocationTransportProbe(trace);
        var store = new RecordingLocationStore(new ZLinkInMemoryProviderLocationStore(), trace);
        trace.ReleaseJoinHandler.SetResult();
        trace.ReleaseSourceLeave.SetResult();
        trace.ReleaseTargetLifecycle.SetResult();
        transport.ReleasePrepareCall.SetResult();
        transport.ReleaseCutoverSend.SetResult();

        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            registerTargetSpot: false,
            canonicalTransportProbe: transport,
            autoConnectGate: discovery.Task
        );
        var actor = Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Async()
        );
        trace.SourceNodeRid = actor.Actor.NodeRid;
        trace.SourceObjectGeneration = actor.Actor.ObjectGeneration;
        await store.ObserveActorAuthorityAsync(actorId);

        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            registerTargetSpot: true,
            canonicalTransportProbe: transport,
            autoConnectGate: discovery.Task
        );
        trace.TargetNodeRid = target.LocalNodeRid;
        var spot = await target
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(spotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Async();
        Assert.Equal(target.LocalNodeRid, spot.Spot.NodeRid);

        var topology = source.Services.GetRequiredService<ZLinkLocationAutoConnectHost>();
        await WaitUntilAsync(() =>
            topology.GetCompleteRouteMeshPeers(RelocationBehaviorHost.MeshName) is { Count: 0 }
        );
        var sourceMesh = source.Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName);
        Assert.Equal(0UL, sourceMesh.Node.ObservePeerRoute(target.LocalNodeRid).ReadyGeneration);
        var requester = ((ProbedBackendSpotNode)(object)sourceMesh.Node).NativeNode;
        Assert.Equal(0, requester.PendingOperationCount);

        var completion = trace.ObserveAsync("publicJoinCompleted");
        var ack = await source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new BeginBehaviorJoin(spotId, timeout))
            .Async<BehaviorAck>();
        Assert.Equal("join", ack.Marker);

        if (releaseBeforeDeadline)
        {
            // Release discovery after the routed request has registered for admission.
            await WaitUntilAsync(() =>
                requester.PendingOperationCount != 0 || completion.IsCompleted
            );
            Assert.DoesNotContain("targetAdmissionReplied", trace.Events);
            discovery.SetResult();
            await WaitForRelocationPeerPairAsync(source, target);
            await completion.WaitAsync(timeout);

            var accepted = Assert.Single(trace.JoinCompletions);
            Assert.IsType<ZLinkActorJoinCompletion.Accepted>(accepted.Completion);
            Assert.Equal("target", accepted.Node);
            Assert.Contains("targetAdmissionReplied", trace.Events);
        }
        else
        {
            await completion.WaitAsync(timeout + timeout);
            var result = Assert.Single(trace.JoinCompletions);
            Assert.Equal("source", result.Node);
            var failed = Assert.IsType<ZLinkActorJoinCompletion.Failed>(result.Completion);
            Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, failed.Kind);

            discovery.SetResult();
            await WaitForRelocationPeerPairAsync(source, target);
            Assert.Equal(0, requester.PendingOperationCount);
            Assert.DoesNotContain("targetAdmissionReplied", trace.Events);
            Assert.Single(trace.JoinCompletions);
        }
    }

    [Theory]
    [InlineData("cleanup timeout")]
    [InlineData("cleanup failure")]
    [InlineData("terminal")]
    [InlineData("deadline")]
    [InlineData("replayed send")]
    [InlineData("replayed request")]
    public async Task ActorJoin_waits_for_previous_target_publication_within_its_deadline(
        string scenario
    )
    {
        using var flowListener = Environment.GetEnvironmentVariable(
            RelocationBehaviorHost.FlowPathEnvironmentVariable
        )
            is { } flowPath
            ? new TestHostMessageFlowListener(flowPath)
            : null;
        var actorId = $"previous-target-{Guid.NewGuid():N}";
        var trace = new RelocationBehaviorTrace
        {
            ActorId = actorId,
            ExpectedJoinAccepted = null,
            CaptureNodes = ["source", "target"],
            RestoreNodes = ["target", "final"],
        };
        trace.ReleaseTargetLifecycle.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();
        var shortDeadline = scenario == "deadline";
        var nextJoinTimeout = TimeSpan.FromSeconds(shortDeadline ? 2 : 15);
        var targetTime = shortDeadline ? new ControllableTimeProvider() : null;
        var store = new RecordingLocationStore(new ZLinkInMemoryProviderLocationStore(), trace);
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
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
        trace.SourceNodeRid = created.Actor.NodeRid;
        trace.SourceObjectGeneration = created.Actor.ObjectGeneration;
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            registerTargetSpot: true,
            relocateSpots: true,
            timeProvider: targetTime,
            locationTimeProvider: TimeProvider.System
        );
        trace.TargetNodeRid = target.LocalNodeRid;
        const string finalSpotType = "subsequent-behavior-spot";
        await using var finalTarget = await RelocationBehaviorHost.StartAsync(
            "final",
            trace,
            store,
            registerTargetSpot: true,
            spotType: finalSpotType
        );
        await WaitUntilAsync(() =>
            new[] { source, target, finalTarget }.All(host =>
                host.Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
                    .Node.Status()
                    .ActivePeerCount == 2
            )
        );
        var manager = source.Services.GetRequiredService<IZLinkSpotManager>();
        var first = await manager
            .GetOrCreate($"previous-{actorId}", RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Request(ZLinkMessage.Empty)
            .Async();
        var second = await manager
            .GetOrCreate($"subsequent-{actorId}", finalSpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Request(ZLinkMessage.Empty)
            .Async();
        Assert.Equal(target.LocalNodeRid, first.Spot.NodeRid);
        Assert.Equal(finalTarget.LocalNodeRid, second.Spot.NodeRid);
        var client = source.Services.GetRequiredService<IZLinkActorClient>();
        try
        {
            var replayedJoin = scenario is "replayed send" or "replayed request";
            store.HoldFirstTargetCleaning = !replayedJoin;
            var cleanupAttempts = 0;
            var cleanupScenario = scenario is "cleanup failure" or "cleanup timeout";
            var callbackEntered = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var releaseCallback = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var workEntered = new TaskCompletionSource<bool>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            if (cleanupScenario)
            {
                trace.OnPublicJoinCompleted = async _ =>
                {
                    callbackEntered.TrySetResult();
                    await releaseCallback.Task.WaitAsync(nextJoinTimeout);
                };
                trace.OnTargetWork = (_, _) =>
                    workEntered.TrySetResult(releaseCallback.Task.IsCompleted);
            }
            store.BeforeTargetCompletedWriteAsync = async () =>
            {
                if (Interlocked.Increment(ref cleanupAttempts) != 1)
                    return;
                if (scenario == "cleanup timeout")
                    await callbackEntered.Task.WaitAsync(nextJoinTimeout);
                throw new IOException("First target cleanup failed.");
            };
            var firstJoin = client
                .RequestToActor(actorId, new BeginBehaviorJoin(first.Spot.SpotId))
                .Timeout(TimeSpan.FromSeconds(15))
                .Async<BehaviorAck>()
                .AsTask();
            await trace.WaitAsync("relocationRequested");

            var next = new NextBehaviorJoin(second.Spot.SpotId, TimeSpan.FromSeconds(15));
            Task<BehaviorAck>? capturedRequest = null;
            if (scenario == "replayed send")
                await client.SendToActor(actorId, new NextBehaviorJoinSend(next)).Async();
            else if (scenario == "replayed request")
                capturedRequest = client
                    .RequestToActor(actorId, next)
                    .Timeout(TimeSpan.FromSeconds(15))
                    .Async<BehaviorAck>()
                    .AsTask();
            else if (!cleanupScenario)
                capturedRequest = client
                    .RequestToActor(actorId, new BehaviorWork("saved"))
                    .Timeout(TimeSpan.FromSeconds(15))
                    .Async<BehaviorAck>()
                    .AsTask();

            if (!cleanupScenario)
            {
                Assert.True(source.Runtime.TryGetActorState(actorId, out var state));
                await WaitUntilAsync(() =>
                    state.Handoff._lane.RunAsync(() => state.Handoff._frames.Count != 0)
                );
            }
            trace.ReleaseJoinHandler.TrySetResult();
            if (cleanupScenario)
            {
                try
                {
                    await callbackEntered.Task.WaitAsync(nextJoinTimeout);
                    Assert.Equal(1, Volatile.Read(ref cleanupAttempts));
                    capturedRequest = target
                        .Services.GetRequiredService<IZLinkActorClient>()
                        .RequestToActor(actorId, new BehaviorWork("saved"))
                        .Timeout(nextJoinTimeout)
                        .Async<BehaviorAck>()
                        .AsTask();
                    Assert.False(workEntered.Task.IsCompleted);
                }
                finally
                {
                    releaseCallback.TrySetResult();
                }
            }
            await firstJoin;

            if (replayedJoin)
            {
                if (capturedRequest is not null)
                    await capturedRequest;
                await WaitUntilAsync(() => trace.JoinCompletions.Count == 2);
                var replayed = trace.JoinCompletions.Last();
                Assert.IsType<ZLinkActorJoinCompletion.Accepted>(replayed.Completion);
                Assert.Equal("final", replayed.Node);
                Assert.Equal(2, trace.Events.Count(value => value == "targetAdmissionReplied"));
                return;
            }

            Assert.Equal("saved", (await capturedRequest!).Marker);
            await store.TargetCleaningStarted.Task.WaitAsync(TimeSpan.FromSeconds(10));

            if (cleanupScenario)
            {
                Assert.True(await workEntered.Task.WaitAsync(nextJoinTimeout));
                Assert.Equal(2, Volatile.Read(ref cleanupAttempts));
                Assert.False(store.ReleaseTargetCleaning.Task.IsCompleted);
                Assert.IsType<ZLinkActorJoinCompletion.Accepted>(
                    Assert.Single(trace.JoinCompletions).Completion
                );
                store.ReleaseTargetCleaning.TrySetResult();
                await WaitForSteadyActorAuthorityAsync(store, actorId).WaitAsync(nextJoinTimeout);
                return;
            }

            var repository = new ZLinkProviderLocationRepository(store);
            var authorityKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
            var previous = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await repository.ReadAuthorityAsync(authorityKey)
                )
                .Snapshot;

            // The previous target still owns the publication. Its Actor can already dispatch.
            var dispatch = await client
                .RequestToActor(actorId, new BehaviorWork("direct"))
                .Timeout(TimeSpan.FromSeconds(5))
                .Async<BehaviorAck>();
            Assert.Equal("direct", dispatch.Marker);

            var hostRelocation = await target
                .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                .RelocateAsync(
                    new ZLinkFrameworkRelocationOptions
                    {
                        Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                        Deadline = TimeSpan.FromSeconds(5),
                    }
                );
            Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, hostRelocation.Outcome);
            Assert.Equal(ZLinkFrameworkRelocationReason.OperationInProgress, hostRelocation.Reason);

            var waiting = targetTime?.WaitForNextTimerAsync(nextJoinTimeout);
            await client
                .RequestToActor(actorId, new NextBehaviorJoin(second.Spot.SpotId, nextJoinTimeout))
                .Async<BehaviorAck>();
            if (targetTime is not null)
            {
                await waiting!.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Single(trace.JoinCompletions);
                targetTime.Advance(nextJoinTimeout);
            }
            else
            {
                Assert.Single(trace.JoinCompletions);
                Assert.True(store.TargetCleaningStarted.Task.IsCompletedSuccessfully);
                store.ReleaseTargetCleaning.TrySetResult();
                await WaitUntilAsync(() =>
                    trace.Events.Count(value => value == "targetAdmissionReplied") == 2
                );
            }
            await WaitUntilAsync(() => trace.JoinCompletions.Count == 2);
            var completion = trace.JoinCompletions.Last();
            if (shortDeadline)
            {
                Assert.Equal("target", completion.Node);
                Assert.Equal(
                    ZLinkFrameworkErrorKind.DeadlineExceeded,
                    Assert.IsType<ZLinkActorJoinCompletion.Failed>(completion.Completion).Kind
                );
                var current = Assert
                    .IsType<ZLinkAuthorityReadResult.Found>(
                        await repository.ReadAuthorityAsync(authorityKey)
                    )
                    .Snapshot;
                Assert.Equal(previous.StoreVersion, current.StoreVersion);
                Assert.Equal(previous.Payload.ToArray(), current.Payload.ToArray());
                Assert.Equal(previous.Relocation, current.Relocation);
            }
            else
            {
                Assert.IsType<ZLinkActorJoinCompletion.Accepted>(completion.Completion);
                Assert.Equal("final", completion.Node);
            }
        }
        finally
        {
            trace.ReleaseJoinHandler.TrySetResult();
            store.ReleaseTargetCleaning.TrySetResult();
        }
    }

    [Theory]
    [InlineData((byte)ServiceWireCodec.RelocationPhase.Committed)]
    [InlineData((byte)ServiceWireCodec.RelocationPhase.Activated)]
    [InlineData((byte)ServiceWireCodec.RelocationPhase.Cleaning)]
    [InlineData((byte)ServiceWireCodec.RelocationPhase.Completed)]
    public async Task ActorJoin_reports_unavailable_when_previous_publication_has_no_local_target(
        byte phase
    )
    {
        using var flowListener = Environment.GetEnvironmentVariable(
            RelocationBehaviorHost.FlowPathEnvironmentVariable
        )
            is { } flowPath
            ? new TestHostMessageFlowListener(flowPath)
            : null;
        var actorId = $"orphaned-relocation-{Guid.NewGuid():N}";
        var spotId = $"orphaned-relocation-destination-{Guid.NewGuid():N}";
        var trace = new RelocationBehaviorTrace
        {
            ActorId = actorId,
            ExpectedJoinAccepted = false,
            CaptureNodes = [],
        };
        var store = new RecordingLocationStore(new ZLinkInMemoryProviderLocationStore(), trace);
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            registerTargetSpot: false
        );
        var actor = Assert
            .IsType<ZLinkActorCreateResult.Created>(
                await source
                    .Services.GetRequiredService<IZLinkActorManager>()
                    .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                    .InMesh(RelocationBehaviorHost.MeshName)
                    .Request(new BehaviorCreate(7))
                    .Timeout(TimeSpan.FromSeconds(10))
                    .Async()
            )
            .Actor;
        trace.SourceNodeRid = actor.NodeRid;
        trace.SourceObjectGeneration = actor.ObjectGeneration;
        await using var destination = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            registerTargetSpot: true
        );
        trace.TargetNodeRid = destination.LocalNodeRid;
        await WaitUntilAsync(() =>
            source
                .Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
                .Node.Status()
                .ActivePeerCount == 1
            && destination
                .Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
                .Node.Status()
                .ActivePeerCount == 1
        );
        var spot = await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(spotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Request(ZLinkMessage.Empty)
            .Timeout(TimeSpan.FromSeconds(10))
            .Async();
        Assert.Equal(destination.LocalNodeRid, spot.Spot.NodeRid);

        var repository = new ZLinkProviderLocationRepository(store);
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
        var current = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(await repository.ReadAuthorityAsync(key))
            .Snapshot;
        var nodeGeneration = current.Allocation.DescriptorLifecycleGeneration;
        var publication = new ZLinkCanonicalRelocationAuthorityState(
            31,
            7,
            1,
            RoutingId.From("previous-source").ToHex(),
            1,
            "previous-owner",
            1,
            actor.NodeRid.ToHex(),
            nodeGeneration,
            current.OwnerId,
            checked((ulong)current.OwnerLeaseGeneration),
            "previous-owner",
            1,
            RoutingId.From("previous-source").ToHex(),
            1,
            phase,
            1
        )
        {
            AggregateGeneration = 1,
            CoordinatorExpectedAuthorityStoreVersion = "previous-source-version",
            RelocationReference =
                ZLinkStandaloneActorRelocationPrecommitCoordinator.DirectTransferReference,
        };
        var published = Assert
            .IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
                await repository.CompareExchangeAuthorityAsync(
                    key,
                    current.StoreVersion,
                    new ZLinkAuthorityMutation.Put(
                        current.Payload,
                        ZLinkAuthorityGenerationTransition.Preserve,
                        null,
                        null
                    )
                    {
                        Relocation = ZLinkAuthorityRelocation.FromState(
                            Guid.Parse("00000000-0000-001f-0000-000000000007"),
                            publication,
                            new string('a', 64)
                        ),
                    }
                )
            )
            .Snapshot;

        trace.ReleaseJoinHandler.TrySetResult();
        await source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new BeginBehaviorJoin(spotId))
            .Timeout(TimeSpan.FromSeconds(10))
            .Async<BehaviorAck>();
        await WaitUntilAsync(() => !trace.JoinCompletions.IsEmpty);
        var completion = Assert.IsType<ZLinkActorJoinCompletion.Failed>(
            Assert.Single(trace.JoinCompletions).Completion
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, completion.Kind);
        Assert.DoesNotContain("sourceStateCapturing", trace.Events);
        var after = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(await repository.ReadAuthorityAsync(key))
            .Snapshot;
        Assert.Equal(published.StoreVersion, after.StoreVersion);
        Assert.Equal(published.Payload.ToArray(), after.Payload.ToArray());
        Assert.Equal(published.Relocation, after.Relocation);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task LateRequestRequiresSuccessfulJoinCompletion(bool failCompletion)
    {
        var flowDirectory =
            Environment.GetEnvironmentVariable("ZLINK_TEST_FLOW_DIRECTORY")
            ?? Common.FrameworkTestEnvironment.CreateTestLogDirectory("late-join");
        using var flow = new TestHostMessageFlowListener(
            Path.Combine(flowDirectory, $"late-join-{failCompletion}.flow")
        );
        var trace = new RelocationBehaviorTrace
        {
            ExpectedDeliveryNode = "source",
            ConfigureTarget = context =>
                context.Handlers.AddActorPacket<JoinCallbackSendHandler, BehaviorActor>(
                    nameof(JoinCallbackSend)
                ),
        };
        if (failCompletion)
            trace.OnPublicJoinCompleted = _ =>
                throw new InvalidOperationException("Controlled Join completion failure.");
        trace.ReleaseJoinHandler.SetResult();
        trace.ReleaseSourceLeave.SetResult();
        trace.ReleaseTargetLifecycle.SetResult();
        var store = new RecordingLocationStore(new ZLinkInMemoryProviderLocationStore(), trace);
        await using var host = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            registerTargetSpot: true
        );
        host.Runtime.Registration.DispatchOptions.Diagnostics.SetLevel(
            ZLinkDiagnosticsLevel.Normal
        );
        var actorId = $"late-join-{Guid.NewGuid():N}";
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await host
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Async()
        );
        var spot = await host
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate($"late-join-spot-{Guid.NewGuid():N}", RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Request(ZLinkMessage.Empty)
            .Async();
        Assert.Equal(created.Actor.NodeRid, spot.Spot.NodeRid);
        var client = host.Services.GetRequiredService<IZLinkActorClient>();
        await client
            .RequestToActor(actorId, new BeginBehaviorJoin(spot.Spot.SpotId))
            .Async<BehaviorAck>();
        await trace.WaitAsync("publicJoinCompleted");
        Assert.True(host.Runtime.TryGetActorState(actorId, out var state));
        // The callback records its result before returning. Wait for the barrier's
        // terminal so this is late ingress even when the callback throws.
        await WaitUntilAsync(() => state.PendingLifecycleCount == 0);
        Assert.Equal(spot.Spot.SpotId, state.SpotId);
        Assert.IsType<ZLinkActorJoinCompletion.Accepted>(
            Assert.Single(trace.JoinCompletions).Completion
        );

        const string marker = "direct";
        var request = client
            .RequestToActor(actorId, new BehaviorWork(marker))
            .Timeout(TimeSpan.FromSeconds(3));
        var start = Stopwatch.StartNew();
        if (failCompletion)
        {
            var failure = await Record.ExceptionAsync(async () =>
            {
                await request.Async<BehaviorAck>();
            });
            Assert.True(
                failure is ZLinkFrameworkException { Kind: ZLinkFrameworkErrorKind.Unavailable }
                    && start.Elapsed < TimeSpan.FromSeconds(1)
                    && trace.DeliveredMarkers.Count == 0,
                $"result={(failure as ZLinkFrameworkException)?.Kind.ToString() ?? failure?.GetType().Name ?? "reply"} elapsed={start.Elapsed} handler_calls={trace.DeliveredMarkers.Count}"
            );

            await client.SendToActor(actorId, new JoinCallbackSend()).Async();
            await WaitUntilAsync(
                () =>
                    trace.Events.Contains("joinedSendDelivered")
                    || flow.ReadLines()
                        .Any(line =>
                            line.Contains(
                                $"packet={nameof(JoinCallbackSend)} ",
                                StringComparison.Ordinal
                            )
                            && line.Contains(
                                $"\"actor_id\":\"{actorId}\"",
                                StringComparison.Ordinal
                            )
                            && line.Contains("\"action\":\"drop\"", StringComparison.Ordinal)
                        ),
                TimeSpan.FromSeconds(3)
            );
            Assert.DoesNotContain("joinedSendDelivered", trace.Events);
        }
        else
        {
            Assert.Equal(marker, (await request.Async<BehaviorAck>()).Marker);
            Assert.Equal([marker], trace.DeliveredMarkers);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task LateRemoteRequestRequiresSuccessfulJoinCompletion(bool failCompletion)
    {
        var flowDirectory =
            Environment.GetEnvironmentVariable("ZLINK_TEST_FLOW_DIRECTORY")
            ?? Common.FrameworkTestEnvironment.CreateTestLogDirectory("late-remote-join");
        var actorId = $"late-remote-join-{Guid.NewGuid():N}";
        using var flow = new TestHostMessageFlowListener(
            Path.Combine(flowDirectory, $"{actorId}.flow")
        );
        var trace = new RelocationBehaviorTrace
        {
            ActorId = actorId,
            ConfigureTarget = context =>
                context.Handlers.AddActorPacket<JoinCallbackSendHandler, BehaviorActor>(
                    nameof(JoinCallbackSend)
                ),
        };
        if (failCompletion)
            trace.OnPublicJoinCompleted = _ =>
                throw new InvalidOperationException("Controlled remote Join completion failure.");
        trace.ReleaseJoinHandler.SetResult();
        trace.ReleaseSourceLeave.SetResult();
        trace.ReleaseTargetLifecycle.SetResult();
        var store = new RecordingLocationStore(new ZLinkInMemoryProviderLocationStore(), trace);
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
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
        Assert.Equal(source.LocalNodeRid, created.Actor.NodeRid);
        trace.SourceNodeRid = source.LocalNodeRid;
        trace.SourceObjectGeneration = created.Actor.ObjectGeneration;
        await store.ObserveActorAuthorityAsync(actorId);
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            registerTargetSpot: true
        );
        await using var sender = await RelocationBehaviorHost.StartAsync(
            "sender",
            trace,
            store,
            registerTargetSpot: false
        );
        foreach (var host in new[] { source, target, sender })
        {
            host.Runtime.Registration.DispatchOptions.Diagnostics.SetLevel(
                ZLinkDiagnosticsLevel.Normal
            );
            await WaitUntilAsync(() =>
                host.Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
                    .Node.Status()
                    .ActivePeerCount == 2
            );
        }
        var spot = await target
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate($"{actorId}-spot", RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Request(ZLinkMessage.Empty)
            .Async();
        Assert.Equal(target.LocalNodeRid, spot.Spot.NodeRid);
        trace.TargetNodeRid = target.LocalNodeRid;
        await source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new BeginBehaviorJoin(spot.Spot.SpotId))
            .Async<BehaviorAck>();
        await trace.WaitAsync("publicJoinCompleted");
        var completion = Assert.Single(trace.JoinCompletions);
        Assert.Equal("target", completion.Node);
        Assert.IsType<ZLinkActorJoinCompletion.Accepted>(completion.Completion);
        Assert.True(target.Runtime.TryGetActorState(actorId, out var targetState));
        await WaitUntilAsync(() => targetState.PendingLifecycleCount == 0);

        const string marker = "direct";
        var client = sender.Services.GetRequiredService<IZLinkActorClient>();
        var request = client
            .RequestToActor(actorId, new BehaviorWork(marker))
            .Timeout(TimeSpan.FromSeconds(5));
        var start = Stopwatch.StartNew();
        if (failCompletion)
        {
            var failure = await Record.ExceptionAsync(async () =>
            {
                await request.Async<BehaviorAck>();
            });
            Assert.True(
                failure is ZLinkFrameworkException { Kind: ZLinkFrameworkErrorKind.Unavailable }
                    && start.Elapsed < TimeSpan.FromSeconds(1)
                    && trace.DeliveredMarkers.Count == 0,
                $"result={(failure as ZLinkFrameworkException)?.Kind.ToString() ?? failure?.GetType().Name ?? "reply"} elapsed={start.Elapsed} handler_calls={trace.DeliveredMarkers.Count}"
            );
        }
        else
        {
            Assert.Equal(marker, (await request.Async<BehaviorAck>()).Marker);
            Assert.Equal([marker], trace.DeliveredMarkers);
        }

        Assert.Equal(spot.Spot.SpotId, targetState.SpotId);
        Assert.False(targetState.Handoff.BlocksLocalDispatch);
        await client.SendToActor(actorId, new JoinCallbackSend()).Async();
        await WaitUntilAsync(
            () =>
                trace.Events.Contains("joinedSendDelivered")
                || flow.ReadLines()
                    .Any(line =>
                        line.Contains(
                            $"packet={nameof(JoinCallbackSend)} ",
                            StringComparison.Ordinal
                        )
                        && line.Contains($"\"actor_id\":\"{actorId}\"", StringComparison.Ordinal)
                        && line.Contains("\"action\":\"drop\"", StringComparison.Ordinal)
                    ),
            TimeSpan.FromSeconds(3)
        );
        Assert.Equal(
            failCompletion ? 0 : 1,
            trace.Events.Count(name => name == "joinedSendDelivered")
        );
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Session_bind_uses_authenticated_ingress_before_reverse_route_is_ready(
        bool staleActor
    )
    {
        var trace = new RelocationBehaviorTrace();
        var store = new RecordingLocationStore(new ZLinkInMemoryProviderLocationStore(), trace);
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            registerTargetSpot: false
        );
        var actorId = $"bind-before-admit-{Guid.NewGuid():N}";
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Async()
        );
        // Publish a live Session owner descriptor while its automatic connector is held.
        var connectGate = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        await using var sessionOwner = await RelocationBehaviorHost.StartAsync(
            "session-owner",
            trace,
            store,
            registerTargetSpot: false,
            autoConnectGate: connectGate.Task
        );
        var ownerNode = sessionOwner
            .Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
            .Node;
        var ownerStatus = ownerNode.MeshStatus();
        var actorNode = source.Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName).Node;
        var actorStatus = actorNode.MeshStatus();
        Assert.True(source.Runtime.TryGetActorState(actorId, out var actorState));
        var actorRef = actorState.NativeActorRef!.Value;
        var authorityReader = Assert.IsAssignableFrom<IZLinkBackendLocalActorAuthorityReader>(
            actorNode
        );
        Assert.True(
            authorityReader.TryGetLocalActorAuthority(actorRef, out var authority, out var lease)
        );
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var peer = context.CreateDealerSocket();
        using var poller = Systems.Zlink.Zlink.CreatePoller();
        poller.Add(peer, PollEventFlags.PollIn | PollEventFlags.PollCompletion, 1);
        peer.SetRoutingId(ownerStatus.RoutingId);
        using var monitor = peer.MonitorOpen(SocketEvent.ConnectionReady);
        peer.Connect(
            source
                .Runtime.GetListenerStatus(
                    ZLinkListenerKind.RouteMesh,
                    RelocationBehaviorHost.MeshName
                )
                .Endpoint
        );
        var events = new PollEvent[1];
        using var monitorPoller = Systems.Zlink.Zlink.CreatePoller();
        monitorPoller.Add(monitor, PollEventFlags.PollIn, 1);
        Assert.NotEqual(0, monitorPoller.Wait(events, TimeSpan.FromSeconds(2)));
        using (
            var hello = ZLinkRecordCodec.Encode(
                ZLinkRecordKind.Service,
                ZLinkServiceWireCodec.EncodeRouteAdmission(
                    WireCommand.Hello,
                    RelocationBehaviorHost.MeshName,
                    sessionOwner
                        .Runtime.GetListenerStatus(
                            ZLinkListenerKind.RouteMesh,
                            RelocationBehaviorHost.MeshName
                        )
                        .Endpoint,
                    ownerStatus.LifecycleGeneration,
                    ownerStatus.DescriptorRevision,
                    new Dictionary<string, uint>(),
                    objectRole: (byte)ZLinkMeshNodeObjectRole.Server
                )
            )
        )
            await PumpAsync(peer.Send().Message(hello).Async().EnsureAcceptedAsync());
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        while (true)
        {
            poller.Wait(events, TimeSpan.FromMilliseconds(1));
            using var received = Received.Create();
            if (!peer.Recv(received, RecvFlags.DontWait))
            {
                await Task.Delay(1, deadline.Token);
                continue;
            }
            Assert.True(
                ZLinkServiceWireCodec.TryDecodeRouteAdmission(
                    RawMeshPeerAdmission.ServiceHead(received.Parts),
                    out var command,
                    out _,
                    out _
                )
            );
            if (command == WireCommand.Admit)
                break;
            Assert.Equal(WireCommand.Hello, command);
        }
        // The raw Session owner can submit after receiving ADMIT, but never answers HELLO.
        Assert.False(Assert.Single(actorNode.MeshPeers()).IsAdmitted);
        var request = new Pb.BoundSessionBind
        {
            Correlation = 1,
            Actor = new()
            {
                ActorId = actorId,
                ActorObjectGeneration = staleActor ? actorRef.Generation + 1 : actorRef.Generation,
                TargetNodeRid = ByteString.CopyFrom(actorStatus.RoutingId.ToBytes()),
                TargetNodeGeneration = actorStatus.LifecycleGeneration,
                ExpectedAuthorityOwnerGeneration = authority,
                ExpectedOwnerLeaseGeneration = lease,
            },
            SessionRid = ByteString.CopyFrom(RoutingId.From("bind-before-admit-session").ToBytes()),
            Binding = new() { Case1 = new() { BindingGeneration = 1 } },
        };
        using var head = ZLinkRecordCodec.Encode(
            ZLinkRecordKind.Service,
            ZLinkServiceWireCodec.EncodeBoundSessionBind(request)
        );
        var pending = peer.Request().Message(head).Timeout(TimeSpan.FromSeconds(2)).Async().Reply;
        await PumpAsync(pending, drainHello: true);
        var reply = await pending;
        try
        {
            Assert.True(
                ZLinkServiceWireCodec.TryDecodeBoundSessionTerminal(
                    RawMeshPeerAdmission.ServiceHead(reply),
                    Zlink.Framework.Runtime.Protocol.ServiceWireV1.MeshOperationKind.StreamBind,
                    out var terminal
                )
            );
            Assert.Equal(
                staleActor ? Pb.RequestTerminalResult.InternalError : Pb.RequestTerminalResult.Ok,
                terminal.TerminalResult
            );
            Assert.Equal(!staleActor, actorState.TryGetBoundSession(out var binding));
            if (!staleActor)
            {
                Assert.Equal(ownerStatus.RoutingId, binding.SessionNodeRid);
                Assert.Equal(ownerStatus.LifecycleGeneration, binding.SessionOwnerNodeGeneration);
            }
            Assert.False(Assert.Single(actorNode.MeshPeers()).IsAdmitted);
        }
        finally
        {
            foreach (var part in reply)
                part.Dispose();
        }

        async Task PumpAsync(Task task, bool drainHello = false)
        {
            using var stop = new CancellationTokenSource(TimeSpan.FromSeconds(2));
            while (!task.IsCompleted)
            {
                poller.Wait(events, TimeSpan.FromMilliseconds(1));
                using var control = Received.Create();
                if (drainHello && peer.Recv(control, RecvFlags.DontWait))
                {
                    Assert.True(
                        ZLinkServiceWireCodec.TryDecodeRouteAdmission(
                            RawMeshPeerAdmission.ServiceHead(control.Parts),
                            out var command,
                            out _,
                            out _
                        )
                    );
                    Assert.Equal(WireCommand.Hello, command);
                }
                await Task.Delay(1, stop.Token);
            }
            await task;
        }
    }

    [Fact]
    public async Task ForceStop_preserves_bound_actor_membership_and_context_during_OnClosing()
    {
        var trace = new RelocationBehaviorTrace();
        trace.ReleaseJoinHandler.TrySetResult();
        trace.ReleaseTargetLifecycle.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();
        var joined = new TaskCompletionSource<BehaviorActor>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        trace.OnPublicJoinCompleted = actor =>
        {
            joined.TrySetResult(actor);
            return ValueTask.CompletedTask;
        };
        await using var host = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            new ZLinkInMemoryProviderLocationStore(),
            registerTargetSpot: true
        );
        var actorId = $"closing-actor-{Guid.NewGuid():N}";
        var spotId = $"closing-spot-{Guid.NewGuid():N}";
        await host
            .Services.GetRequiredService<IZLinkActorManager>()
            .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Request(new BehaviorCreate(7))
            .Async();
        await host
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(spotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Async();
        await host
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new BeginBehaviorJoin(spotId))
            .Async<BehaviorAck>();
        var actor = await joined.Task.WaitAsync(TimeSpan.FromSeconds(15));
        Assert.True(host.Runtime.TryGetActorState(actorId, out var state));
        var activation = state.Activation!;
        Assert.Equal(1, activation.JoinedActorCount);
        var closing = new TaskCompletionSource<(int Members, bool SameActor, string? SpotId)>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        trace.OnTargetClosing = () =>
        {
            closing.TrySetResult(
                (
                    activation.JoinedActorCount,
                    ReferenceEquals(actor, state.Actor),
                    actor.Context.SpotId
                )
            );
            return ValueTask.CompletedTask;
        };

        await host.Runtime.ForceStopAsync(CancellationToken.None);

        var observed = await closing.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(1, observed.Members);
        Assert.True(observed.SameActor);
        Assert.Equal(spotId, observed.SpotId);
        Assert.Null(state.Actor);
    }

    [Fact]
    public async Task Command_42_requests_target_reconcile_without_waiting_for_it()
    {
        var trace = new RelocationBehaviorTrace();
        trace.ReleaseSourceLeave.TrySetResult();
        var store = new ZLinkInMemoryProviderLocationStore();
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            false
        );
        var actorId = $"seal-reconcile-{Guid.NewGuid():N}";
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Timeout(TimeSpan.FromSeconds(10))
                .Async()
        );
        var visible = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var readStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseRead = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        await using var owner = await RelocationBehaviorHost.StartAsync(
            "t-session",
            trace,
            store,
            false,
            pollingInterval: TimeSpan.FromDays(1),
            autoConnectGate: visible.Task,
            reconcileReadStarted: () => readStarted.TrySetResult(),
            reconcileReadGate: releaseRead.Task
        );
        await WaitUntilAsync(() =>
            source
                .Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
                .Node.Status()
                .ActivePeerCount == 1
        );
        var stream = new RelocationBehaviorStream(RoutingId.From($"session-{Guid.NewGuid():N}"));
        var session = new ZLinkSessionContext(
            owner.Runtime,
            stream,
            new RelocationBehaviorSessionHandlers(),
            static () => ValueTask.CompletedTask,
            static _ => ValueTask.CompletedTask
        );
        var binding = Assert.IsType<ZLinkSessionActor>(
            await session.Actors.BindAsync(created.Actor)
        );
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            true,
            pollingInterval: TimeSpan.FromDays(1)
        );
        var ownerNode = owner.Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName).Node;
        Assert.Equal(0UL, ownerNode.ObservePeerRoute(target.LocalNodeRid).ReadyGeneration);
        Assert.True(source.Runtime.TryGetActorState(actorId, out var actor));
        Assert.True(actor.TryGetBoundSession(out var bound));
        var descriptor = source
            .Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
            .StartupState!.Descriptor;
        var authority = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await source
                .Runtime.Registration.Locations.ResolveStore()!
                .ReadAuthorityAsync(ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId))
        );
        var seal = ZLinkSessionRelocationWire.CreateSeal(
            actorId,
            source.LocalNodeRid,
            bound,
            ZLinkSessionRelocationContext.Create(
                Guid.NewGuid(),
                authority.Snapshot.OwnerId,
                checked((ulong)authority.Snapshot.OwnerLeaseGeneration),
                source.LocalNodeRid,
                descriptor.LifecycleGeneration,
                authority.Snapshot.StoreVersion
            ),
            target.LocalNodeRid,
            target
                .Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
                .StartupState!.Descriptor.LifecycleGeneration
        );
        try
        {
            visible.TrySetResult();
            var response = await owner
                .Runtime.SealCanonicalSessionActorRouteAsync(
                    RelocationBehaviorHost.MeshName,
                    seal,
                    CancellationToken.None
                )
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(Pb.SessionSealResult.Sealed, response!.Value.SealResult);
            await readStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(releaseRead.Task.IsCompleted);
            Assert.Equal(0UL, ownerNode.ObservePeerRoute(target.LocalNodeRid).ReadyGeneration);
            releaseRead.TrySetResult();
            using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            ZLinkPeerRouteObservation route;
            while ((route = ownerNode.ObservePeerRoute(target.LocalNodeRid)).ReadyGeneration == 0)
                await route.Changed.WaitAsync(deadline.Token);
        }
        finally
        {
            releaseRead.TrySetResult();
            owner.Runtime.UnbindSessionActor(actorId, session, binding.BindingToken);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Bound_actor_target_first_push_precedes_periodic_discovery(bool routeAvailable)
    {
        using var flowListener = Environment.GetEnvironmentVariable(
            RelocationBehaviorHost.FlowPathEnvironmentVariable
        )
            is { } flowPath
            ? new TestHostMessageFlowListener(flowPath)
            : null;
        var trace = new RelocationBehaviorTrace
        {
            SendTargetLifecyclePush = true,
            ExpectedDeliveryNode = routeAvailable ? "target" : "source",
            ExpectedJoinAccepted = routeAvailable,
        };
        trace.ReleaseJoinHandler.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();
        var transport = new CanonicalRelocationTransportProbe(trace);
        // Keep the native reply leg open past the encoded boundary so FAILED
        // is observed independently of the source caller's timeout.
        if (!routeAvailable)
            transport.Command40DeadlineOverride = static () =>
                checked((ulong)DateTimeOffset.UtcNow.AddSeconds(2).ToUnixTimeMilliseconds());
        transport.ReleaseCutoverSend.TrySetResult();
        var store = new ZLinkInMemoryProviderLocationStore();
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            false,
            canonicalTransportProbe: transport
        );
        var actorId = $"target-route-{Guid.NewGuid():N}";
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Timeout(TimeSpan.FromSeconds(10))
                .Async()
        );
        // This owner sorts after target, so only target may initiate their route.
        // Its initial snapshot precedes target publication; periodic discovery
        // cannot establish the missing route during this operation.
        await using var owner = await RelocationBehaviorHost.StartAsync(
            "zsession",
            trace,
            store,
            false,
            pollingInterval: TimeSpan.FromDays(1)
        );
        await WaitUntilAsync(() =>
            source
                .Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
                .Node.Status()
                .ActivePeerCount == 1
        );
        var stream = new RelocationBehaviorStream(RoutingId.From($"session-{Guid.NewGuid():N}"));
        var session = new ZLinkSessionContext(
            owner.Runtime,
            stream,
            new RelocationBehaviorSessionHandlers(),
            static () => ValueTask.CompletedTask,
            static _ => ValueTask.CompletedTask
        );
        _ = await session.Actors.BindAsync(created.Actor);
        var discovery = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            true,
            pollingInterval: TimeSpan.FromDays(1),
            canonicalTransportProbe: transport,
            autoConnectGate: discovery.Task,
            hiddenAutoConnectPeer: owner.LocalNodeRid
        );
        await WaitUntilAsync(() =>
            source
                .Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
                .Node.Status()
                .ActivePeerCount == 2
        );
        Assert.Equal(
            0UL,
            target
                .Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
                .Node.ObservePeerRoute(owner.LocalNodeRid)
                .ReadyGeneration
        );
        var failed = new TaskCompletionSource<Exception>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        target.Runtime.ErrorSink.UnhandledCallbackException += exception =>
            failed.TrySetResult(exception);
        var spotId = $"target-route-spot-{Guid.NewGuid():N}";
        var spot = await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(spotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Request(ZLinkMessage.Empty)
            .Timeout(TimeSpan.FromSeconds(10))
            .Async();
        Assert.Equal(target.LocalNodeRid, spot.Spot.NodeRid);
        var join = source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new BeginBehaviorJoin(spotId))
            .Timeout(TimeSpan.FromSeconds(15))
            .Async<BehaviorAck>()
            .AsTask();
        try
        {
            await transport.PrepareCallStarted.Task.WaitAsync(TimeSpan.FromSeconds(10));
            // Make the descriptor visible at the command-40 barrier. Only an
            // immediate reconcile can now read it before the next periodic tick.
            if (routeAvailable)
                discovery.TrySetResult();
            transport.ReleasePrepareCall.TrySetResult();
            _ = await join.WaitAsync(TimeSpan.FromSeconds(10));
            if (!routeAvailable)
            {
                var rejection = Assert.IsType<ZLinkFrameworkException>(
                    await transport.PrepareFailure.Task.WaitAsync(TimeSpan.FromSeconds(10))
                );
                Assert.Contains("The target rejected canonical relocation", rejection.Message);
                await trace.WaitAsync("publicJoinCompleted");
                await source
                    .Runtime.WaitForAcceptedActorHandoffsAsync(CancellationToken.None)
                    .WaitAsync(TimeSpan.FromSeconds(10));
                Assert.False(transport.ReadyReplyReceived.Task.IsCompleted);
                Assert.False(transport.CutoverSendStarted.Task.IsCompleted);
                Assert.True(source.Runtime.TryGetActorState(actorId, out var restored));
                Assert.True(restored.TryGetBoundSession(out _));
                var response = await source
                    .Services.GetRequiredService<IZLinkActorClient>()
                    .RequestToActor(actorId, new BehaviorWork("saved"))
                    .Timeout(TimeSpan.FromSeconds(2))
                    .Async<BehaviorAck>();
                Assert.Equal("saved", response.Marker);
                Assert.Equal(0, stream.WriteCount);
                return;
            }
            await trace.WaitAsync("targetLifecycleStarted");
            trace.ReleaseTargetLifecycle.TrySetResult();
            var terminal = await Task.WhenAny(stream.FirstWrite.Task, failed.Task)
                .WaitAsync(TimeSpan.FromSeconds(10));
            if (ReferenceEquals(terminal, failed.Task))
                throw await failed.Task;
            Assert.Equal(1, stream.WriteCount);
        }
        finally
        {
            transport.ReleasePrepareCall.TrySetResult();
            trace.ReleaseTargetLifecycle.TrySetResult();
        }
    }

    [Fact]
    public async Task Planned_maintenance_relocates_parallel_standalone_actors_before_shutdown()
    {
        var trace = new RelocationBehaviorTrace();
        var locationStore = new RecordingLocationStore(
            new ZLinkInMemoryProviderLocationStore(),
            trace
        );
        var actorIds = new[]
        {
            $"behavior-maintenance-a-{Guid.NewGuid():N}",
            $"behavior-maintenance-b-{Guid.NewGuid():N}",
        };

        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            locationStore,
            registerTargetSpot: false
        );
        var actorManager = source.Services.GetRequiredService<IZLinkActorManager>();
        foreach (var actorId in actorIds)
        {
            _ = Assert.IsType<ZLinkActorCreateResult.Created>(
                await actorManager
                    .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                    .InMesh(RelocationBehaviorHost.MeshName)
                    .Request(new BehaviorCreate(7))
                    .Timeout(TimeSpan.FromSeconds(10))
                    .Async()
            );
        }

        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            locationStore,
            registerTargetSpot: false
        );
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

        var lifecycle = source.Services.GetRequiredService<IZLinkFrameworkRuntime>();
        var relocated = await lifecycle.RelocateAsync(
            new ZLinkFrameworkRelocationOptions
            {
                Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                Deadline = TimeSpan.FromSeconds(30),
            }
        );
        Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, relocated.Outcome);

        await locationStore.AssertNoAggregateInventoryAsync();

        var shutdown = await lifecycle
            .ShutdownAsync(TimeSpan.FromSeconds(30))
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(35));
        Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, shutdown.Outcome);

        foreach (var actorId in actorIds)
        {
            Assert.True(target.Runtime.TryGetActorState(actorId, out var state));
            Assert.NotNull(state.Actor);
            Assert.Equal(target.LocalNodeRid, state.NativeActorRef?.NodeRid);
        }
    }

    [Fact]
    public void Target_attempt_slot_keeps_identity_until_last_user_quiesces()
    {
        var slots = new ConcurrentDictionary<string, ZLinkRelocationAttemptLeaseState>();
        var slot = slots.GetOrAdd("attempt", static _ => new ZLinkRelocationAttemptLeaseState());
        Assert.True(slot.TryAcquire());
        Assert.True(slot.TryAcquire());

        slot.MarkClosing();
        Assert.False(slot.TryAcquire());
        Assert.False(slot.CanRemove);
        Assert.False(slot.Release());
        Assert.False(slot.CanRemove);
        Assert.Same(slot, slots["attempt"]);

        Assert.True(slot.Release());
        Assert.True(slot.CanRemove);
        Assert.True(
            slots.TryRemove(
                new KeyValuePair<string, ZLinkRelocationAttemptLeaseState>("attempt", slot)
            )
        );
        var replacement = slots.GetOrAdd(
            "attempt",
            static _ => new ZLinkRelocationAttemptLeaseState()
        );
        Assert.NotSame(slot, replacement);
        Assert.True(slot.Quiesced.IsCompletedSuccessfully);
    }

    [Fact]
    public async Task Sweeping_completed_aborts_keeps_active_empty_target_attempt_open()
    {
        var owner = new ZLinkStandaloneActorRelocationRuntime(null!, null!, null!);
        var key = new ZLinkStandaloneActorRelocationRuntime.AttemptKey(1, 2, 1);
        var lease = owner.AcquireTargetAttempt(key);
        try
        {
            var slot = lease.Slot;
            await owner.SweepCompletedTargetAbortsAsync();

            Assert.True(slot.TryAcquire());
            slot.Release();
            Assert.False(slot.CanRemove);
        }
        finally
        {
            lease.Dispose();
        }
    }

    [Fact]
    public async Task ActorJoin_overlapping_prepare_timeout_keeps_original_waiter_owned()
    {
        using var listener = Environment.GetEnvironmentVariable(
            RelocationBehaviorHost.FlowPathEnvironmentVariable
        )
            is { } flowPath
            ? new TestHostMessageFlowListener(flowPath)
            : null;
        var trace = new RelocationBehaviorTrace();
        var transport = new CanonicalRelocationTransportProbe(trace, holdTargetReady: true);
        var locationStore = new RecordingLocationStore(
            new ZLinkInMemoryProviderLocationStore(),
            trace
        );
        var actorId = $"behavior-overlap-actor-{Guid.NewGuid():N}";
        var targetSpotId = $"behavior-overlap-spot-{Guid.NewGuid():N}";
        trace.ActorId = actorId;

        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            locationStore,
            registerTargetSpot: false,
            canonicalTransportProbe: transport
        );
        var actorManager = source.Services.GetRequiredService<IZLinkActorManager>();
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await actorManager
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Timeout(TimeSpan.FromSeconds(10))
                .Async()
        );
        trace.SourceObjectGeneration = created.Actor.ObjectGeneration;
        trace.SourceNodeRid = created.Actor.NodeRid;
        await locationStore.ObserveActorAuthorityAsync(actorId);

        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            locationStore,
            registerTargetSpot: true,
            canonicalTransportProbe: transport
        );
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

        var spot = await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(targetSpotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Request(ZLinkMessage.Empty)
            .Timeout(TimeSpan.FromSeconds(10))
            .Async();
        trace.TargetNodeRid = target.LocalNodeRid;
        Assert.Equal(target.LocalNodeRid, spot.Spot.NodeRid);

        var join = source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new BeginBehaviorJoin(targetSpotId))
            .Timeout(TimeSpan.FromSeconds(15))
            .Async<BehaviorAck>()
            .AsTask();
        await trace.WaitAsync("relocationRequested");
        trace.ReleaseJoinHandler.TrySetResult();
        _ = await join.WaitAsync(TimeSpan.FromSeconds(15));
        await trace.WaitAsync("targetAdmissionReplied");

        try
        {
            await transport.PrepareCallStarted.Task.WaitAsync(TimeSpan.FromSeconds(3));
            transport.ReleasePrepareCall.TrySetResult();
            await transport.TargetPreparedBeforeReadySend.Task.WaitAsync(TimeSpan.FromSeconds(3));

            var overlapping = transport
                .RetryPrepareAsync(CancellationToken.None, TimeSpan.FromMilliseconds(250))
                .AsTask();
            var timeout = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await overlapping
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, timeout.Kind);

            transport.ReleaseTargetReadySend.TrySetResult();
            await transport.ReadyReplyReceived.Task.WaitAsync(TimeSpan.FromSeconds(3));
            await transport.CutoverSendStarted.Task.WaitAsync(TimeSpan.FromSeconds(3));
        }
        finally
        {
            transport.ReleasePrepareCall.TrySetResult();
            transport.ReleaseTargetReadySend.TrySetResult();
            transport.ReleaseCutoverSend.TrySetResult();
            trace.ReleaseTargetLifecycle.TrySetResult();
            trace.ReleaseSourceLeave.TrySetResult();
        }
        // A target stopped before its commit leaves the source settling until the Join deadline.
        await trace.WaitAsync("publicJoinCompleted");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ActorJoin_preserves_one_active_stage_during_replacement_or_cancelled_drain(
        bool replacePrepared
    )
    {
        var trace = new RelocationBehaviorTrace();
        var transport = new CanonicalRelocationTransportProbe(trace, holdTargetReady: true);
        var locationStore = new RecordingLocationStore(
            new ZLinkInMemoryProviderLocationStore(),
            trace
        );
        var actorId = $"behavior-drain-race-actor-{Guid.NewGuid():N}";
        var targetSpotId = $"behavior-drain-race-spot-{Guid.NewGuid():N}";
        trace.ActorId = actorId;

        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            locationStore,
            registerTargetSpot: false,
            canonicalTransportProbe: transport
        );
        var actorManager = source.Services.GetRequiredService<IZLinkActorManager>();
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await actorManager
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Timeout(TimeSpan.FromSeconds(10))
                .Async()
        );
        trace.SourceObjectGeneration = created.Actor.ObjectGeneration;
        trace.SourceNodeRid = created.Actor.NodeRid;
        await locationStore.ObserveActorAuthorityAsync(actorId);

        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            locationStore,
            registerTargetSpot: true,
            canonicalTransportProbe: transport
        );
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
        var spot = await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(targetSpotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Request(ZLinkMessage.Empty)
            .Timeout(TimeSpan.FromSeconds(10))
            .Async();
        trace.TargetNodeRid = target.LocalNodeRid;
        Assert.Equal(target.LocalNodeRid, spot.Spot.NodeRid);

        var client = source.Services.GetRequiredService<IZLinkActorClient>();
        var join = client
            .RequestToActor(actorId, new BeginBehaviorJoin(targetSpotId))
            .Timeout(TimeSpan.FromSeconds(15))
            .Async<BehaviorAck>()
            .AsTask();
        await trace.WaitAsync("relocationRequested");
        var saved = replacePrepared
            ? client
                .RequestToActor(actorId, new BehaviorWork("saved"))
                .Timeout(TimeSpan.FromSeconds(15))
                .Async<BehaviorAck>()
                .AsTask()
            : null;
        if (replacePrepared)
        {
            Assert.True(source.Runtime.TryGetActorState(actorId, out var sourceState));
            // Wait for saved to enter the handoff prefix captured by Prepare, as required by R §4.4 and W's ordered relay boundary.
            await WaitUntilAsync(() =>
                sourceState.Handoff._lane.RunAsync(() => sourceState.Handoff._frames.Count != 0)
            );
            Assert.False(saved!.IsCompleted);
        }
        trace.ReleaseJoinHandler.TrySetResult();
        _ = await join.WaitAsync(TimeSpan.FromSeconds(15));
        await trace.WaitAsync("targetAdmissionReplied");

        try
        {
            await transport.PrepareCallStarted.Task.WaitAsync(TimeSpan.FromSeconds(3));
            transport.ReleasePrepareCall.TrySetResult();
            await transport.TargetPreparedBeforeReadySend.Task.WaitAsync(TimeSpan.FromSeconds(3));
            transport.ReleaseTargetReadySend.TrySetResult();
            await transport.ReadyReplyReceived.Task.WaitAsync(TimeSpan.FromSeconds(3));
            await transport.CutoverSendStarted.Task.WaitAsync(TimeSpan.FromSeconds(3));
            var before = GetTargetAttemptState(target.Runtime);
            Assert.Equal(1, before.Count);
            Assert.Equal(1, before.Staged);
            if (replacePrepared)
            {
                var ready = await transport.PrepareNextTargetAttemptAsync(CancellationToken.None);
                Assert.Equal(2UL, ready.TargetAttemptGeneration);
                await transport.DeliverCapturedCutoverAsync();
                var authority = Assert
                    .IsType<ZLinkAuthorityReadResult.Found>(
                        await target
                            .Runtime.Registration.Locations.ResolveStore()!
                            .ReadAuthorityAsync(
                                ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
                            )
                    )
                    .Snapshot;
                Assert.Equal(2UL, authority.Relocation!.Target!.AttemptGeneration);
                Assert.Equal(trace.SourceNodeRid, authority.Allocation.Descriptor.Rid);
                Assert.Equal(1, GetTargetAttemptState(target.Runtime).Staged);
                Assert.Equal(2, trace.Events.Count(value => value == "targetStateRestored"));
                Assert.False(saved!.IsCompleted);
                await transport.AbortRetriedTargetPrepareAsync();
                Assert.Equal(1, GetTargetAttemptState(target.Runtime).Staged);

                trace.ReleaseTargetLifecycle.TrySetResult();
                trace.ReleaseSourceLeave.TrySetResult();
                await transport.DeliverCapturedCutoverAsync(attemptIncrement: 1);
                await trace.WaitAsync("targetLifecycleStarted");

                var committed = Assert
                    .IsType<ZLinkAuthorityReadResult.Found>(
                        await target
                            .Runtime.Registration.Locations.ResolveStore()!
                            .ReadAuthorityAsync(
                                ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
                            )
                    )
                    .Snapshot;
                Assert.Equal(target.LocalNodeRid, committed.Allocation.Descriptor.Rid);
                await trace.WaitAsync("publicJoinCompleted");
                Assert.Equal("saved", (await saved.WaitAsync(TimeSpan.FromSeconds(5))).Marker);
                var handled = await target
                    .Services.GetRequiredService<IZLinkActorClient>()
                    .RequestToActor(actorId, new BehaviorWork("direct"))
                    .Timeout(TimeSpan.FromSeconds(5))
                    .Async<BehaviorAck>();
                Assert.Equal("direct", handled.Marker);
                Assert.Equal(new[] { "saved", "direct" }, trace.DeliveredMarkers);
                return;
            }

            var rejectedDistinctAttempt = await Assert.ThrowsAsync<ZLinkFrameworkException>(
                async () =>
                    await transport.PrepareNextTargetAttemptAsync(
                        CancellationToken.None,
                        attemptIncrement: 2
                    )
            );
            Assert.Equal(ZLinkFrameworkErrorKind.AlreadyExists, rejectedDistinctAttempt.Kind);
            Assert.Equal(before.Count, GetTargetAttemptState(target.Runtime).Count);
            transport.ReleaseCutoverSend.TrySetResult();
            await transport.CutoverSendSubmitted.Task.WaitAsync(TimeSpan.FromSeconds(3));
            await trace.WaitAsync("targetLifecycleStarted");

            using var drainCancellation = new CancellationTokenSource();
            var drain = InvokeActorGenerationResetAsync(target.Runtime, drainCancellation.Token);
            Assert.True(
                SpinWait.SpinUntil(
                    () => GetTargetAttemptState(target.Runtime).Closing == 1,
                    TimeSpan.FromSeconds(3)
                )
            );

            var newAttemptFailure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await transport
                    .PrepareNextTargetAttemptAsync(CancellationToken.None)
                    .AsTask()
                    .WaitAsync(TimeSpan.FromSeconds(3))
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, newAttemptFailure.Kind);
            Assert.Equal(before.Count, GetTargetAttemptState(target.Runtime).Count);

            drainCancellation.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await drain);
            var after = GetTargetAttemptState(target.Runtime);
            Assert.Equal(before.Count, after.Count);
            Assert.Equal(before.Staged, after.Staged);
        }
        finally
        {
            transport.ReleasePrepareCall.TrySetResult();
            transport.ReleaseTargetReadySend.TrySetResult();
            transport.ReleaseCutoverSend.TrySetResult();
            trace.ReleaseTargetLifecycle.TrySetResult();
            trace.ReleaseSourceLeave.TrySetResult();
        }
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    public async Task ActorJoin_uses_ordered_one_way_cutover_before_target_CAS(int replaceRouteAt)
    {
        using var flowListener = Environment.GetEnvironmentVariable(
            RelocationBehaviorHost.FlowPathEnvironmentVariable
        )
            is { } flowPath
            ? new TestHostMessageFlowListener(flowPath)
            : null;
        var automaticConnections = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        ulong sourceRouteBefore = 0;
        ulong targetRouteBefore = 0;
        var trace = new RelocationBehaviorTrace
        {
            ExpectedJoinAccepted = replaceRouteAt != 1,
            ExpectedDeliveryNode = replaceRouteAt == 1 ? "source" : "target",
        };
        var completionRelease = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        if (replaceRouteAt == 1)
            trace.OnPublicJoinCompleted = async _ =>
            {
                trace.Record("completionCallbackStarted");
                await completionRelease.Task;
                trace.Record("completionCallbackFinished");
            };
        var cutover = new CanonicalRelocationTransportProbe(trace);
        var locationStore = new RecordingLocationStore(
            new ZLinkInMemoryProviderLocationStore(),
            trace
        );
        var actorId = $"behavior-cutover-actor-{Guid.NewGuid():N}";
        var targetSpotId = $"behavior-cutover-spot-{Guid.NewGuid():N}";
        trace.ActorId = actorId;
        var prepareSubmitted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var prepareSubmissions = 0;
        using var progress = new ActivityListener
        {
            ShouldListenTo = static activitySource =>
                activitySource.Name == ZLinkTelemetry.ActivitySourceName,
            Sample = static (ref ActivityCreationOptions<ActivityContext> _) =>
                ActivitySamplingResult.AllData,
            ActivityStopped = activity =>
            {
                if (
                    activity.GetTagItem(ZLinkTraceFormat.ActorIdField)?.ToString() == actorId
                    && activity.GetTagItem(ZLinkTraceFormat.PacketNameField)?.ToString()
                        == nameof(WireCommand.RelocationPrepare)
                    && activity.GetTagItem(ZLinkTraceFormat.PhaseField)?.ToString()
                        == ZLinkTraceFormat.OutcomeKey(ZLinkMessageFlowOutcome.Sent)
                    && activity.GetTagItem(ZLinkTraceFormat.DetailField)?.ToString()
                        == "prepare_submitted"
                )
                {
                    Interlocked.Increment(ref prepareSubmissions);
                    prepareSubmitted.TrySetResult();
                }
            },
        };
        ActivitySource.AddActivityListener(progress);

        await using var routeProxy = replaceRouteAt == 0 ? null : new RouteChangeProxy();
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            locationStore,
            registerTargetSpot: false,
            canonicalTransportProbe: cutover,
            autoConnectGate: replaceRouteAt == 0 ? null : automaticConnections.Task,
            routeProxy: routeProxy
        );
        source.Runtime.Registration.DispatchOptions.Diagnostics.SetLevel(
            ZLinkDiagnosticsLevel.Normal
        );
        var actorManager = source.Services.GetRequiredService<IZLinkActorManager>();
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await actorManager
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Timeout(TimeSpan.FromSeconds(10))
                .Async()
        );
        trace.SourceObjectGeneration = created.Actor.ObjectGeneration;
        trace.SourceNodeRid = created.Actor.NodeRid;
        await locationStore.ObserveActorAuthorityAsync(actorId);
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            locationStore,
            registerTargetSpot: true,
            canonicalTransportProbe: cutover,
            autoConnectGate: replaceRouteAt == 0 ? null : automaticConnections.Task,
            manualPeer: replaceRouteAt == 0 ? null : (source.LocalNodeRid, routeProxy!.Endpoint)
        );
        target.Runtime.Registration.DispatchOptions.Diagnostics.SetLevel(
            ZLinkDiagnosticsLevel.Normal
        );
        try
        {
            await WaitForRelocationPeerPairAsync(source, target);
        }
        catch (Xunit.Sdk.XunitException error)
        {
            throw new Xunit.Sdk.XunitException(
                error.Message
                    + "\nsource="
                    + JsonSerializer.Serialize(
                        source
                            .Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
                            .Node.MeshPeers()
                    )
                    + "\ntarget="
                    + JsonSerializer.Serialize(
                        target
                            .Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
                            .Node.MeshPeers()
                    )
            );
        }
        var spot = await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(targetSpotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Request(ZLinkMessage.Empty)
            .Timeout(TimeSpan.FromSeconds(10))
            .Async();
        trace.TargetNodeRid = target.LocalNodeRid;
        Assert.Equal(target.LocalNodeRid, spot.Spot.NodeRid);

        var client = source.Services.GetRequiredService<IZLinkActorClient>();
        var join = client
            .RequestToActor(
                actorId,
                new BeginBehaviorJoin(
                    targetSpotId,
                    replaceRouteAt == 1 ? TimeSpan.FromSeconds(2) : null
                )
            )
            .Timeout(TimeSpan.FromSeconds(15))
            .Async<BehaviorAck>()
            .AsTask();
        await trace.WaitAsync("relocationRequested");
        var saved = client
            .RequestToActor(actorId, new BehaviorWork("saved"))
            .Timeout(TimeSpan.FromSeconds(15))
            .Async<BehaviorAck>()
            .AsTask();
        trace.ReleaseJoinHandler.TrySetResult();
        _ = await join.WaitAsync(TimeSpan.FromSeconds(15));
        await trace.WaitAsync("targetAdmissionReplied");

        try
        {
            await cutover.PrepareCallStarted.Task.WaitAsync(TimeSpan.FromSeconds(3));
            Assert.False(trace.HasTargetAuthorityMutation);
            Assert.DoesNotContain("targetLifecycleStarted", trace.Events);

            var prefix = client
                .RequestToActor(actorId, new BehaviorWork("prefix"))
                .Timeout(TimeSpan.FromSeconds(15))
                .Async<BehaviorAck>()
                .AsTask();
            await Task.Delay(100);
            if (replaceRouteAt == 1)
            {
                locationStore.HeldSourceAbort = cutover.RelocationId;
                routeProxy!.Pause();
            }
            cutover.ReleasePrepareCall.TrySetResult();
            if (replaceRouteAt == 1)
            {
                await prepareSubmitted.Task.WaitAsync(TimeSpan.FromSeconds(3));
                await ReplaceSelectedRouteAsync();
                routeProxy!.Resume();
                var failure = Assert.IsType<ZLinkFrameworkException>(
                    await cutover.PrepareFailure.Task.WaitAsync(TimeSpan.FromSeconds(3))
                );
                Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
                await locationStore.SourceAbortWriteStarted.Task.WaitAsync(TimeSpan.FromSeconds(3));
                Assert.Empty(trace.JoinCompletions);
                Assert.Empty(trace.DeliveredMarkers);
                Assert.False(saved.IsCompleted);
                Assert.False(prefix.IsCompleted);
                Assert.False(trace.HasTargetAuthorityMutation);
                locationStore.ReleaseSourceAbortWrite.SetResult();
                await trace.WaitAsync("completionCallbackStarted");
                Assert.NotNull(locationStore.ConfirmedSourceAbort);
                Assert.False(cutover.ReadyReplyReceived.Task.IsCompleted);
                Assert.False(cutover.CutoverSendStarted.Task.IsCompleted);
                Assert.Equal(1, prepareSubmissions);
                Assert.False(trace.HasTargetAuthorityMutation);
                Assert.DoesNotContain("targetLifecycleStarted", trace.Events);
                Assert.False(saved.IsCompleted);
                Assert.False(prefix.IsCompleted);
                completionRelease.SetResult();
                Assert.Equal("saved", (await saved.WaitAsync(TimeSpan.FromSeconds(10))).Marker);
                Assert.Equal("prefix", (await prefix.WaitAsync(TimeSpan.FromSeconds(10))).Marker);
                Assert.Equal(new[] { "saved", "prefix" }, trace.DeliveredMarkers);
                Assert.Equal(
                    ZLinkFrameworkErrorKind.Unavailable,
                    Assert
                        .IsType<ZLinkActorJoinCompletion.Failed>(
                            Assert.Single(trace.JoinCompletions).Completion
                        )
                        .Kind
                );
                Assert.True(
                    trace.Events.ToList().IndexOf("completionCallbackFinished")
                        < trace.Events.ToList().IndexOf("savedWorkAdmitted")
                );
                await source
                    .Runtime.WaitForAcceptedActorHandoffsAsync(CancellationToken.None)
                    .WaitAsync(TimeSpan.FromSeconds(2));
                return;
            }

            await cutover.ReadyReplyReceived.Task.WaitAsync(TimeSpan.FromSeconds(3));
            await cutover.CutoverSendStarted.Task.WaitAsync(TimeSpan.FromSeconds(3));
            Assert.True(cutover.DataSendCount > 0);
            Assert.False(trace.HasTargetAuthorityMutation);
            Assert.DoesNotContain("targetLifecycleStarted", trace.Events);

            if (replaceRouteAt == 2)
                routeProxy!.Pause();
            cutover.ReleaseCutoverSend.TrySetResult();
            if (replaceRouteAt == 2)
            {
                await cutover.CutoverSendSubmitted.Task.WaitAsync(TimeSpan.FromSeconds(3));
                await ReplaceSelectedRouteAsync();
                routeProxy!.Resume();
            }
            await cutover.CutoverSendSubmitted.Task.WaitAsync(TimeSpan.FromSeconds(3));
            await trace.WaitAsync("targetLifecycleStarted");
            var temporary = client
                .RequestToActor(actorId, new BehaviorWork("temporary"))
                .Timeout(TimeSpan.FromSeconds(15))
                .Async<BehaviorAck>()
                .AsTask();
            await Task.Delay(100);
            Assert.DoesNotContain("publicJoinCompleted", trace.Events);
            Assert.Empty(trace.DeliveredMarkers);

            trace.ReleaseTargetLifecycle.TrySetResult();
            await trace.WaitAsync("targetLifecycleCompleted");
            await cutover.SourceLeaveSubmitted.Task.WaitAsync(TimeSpan.FromSeconds(3));
            await trace.WaitAsync("publicJoinCompleted");
            Assert.False(trace.ReleaseSourceLeave.Task.IsCompleted);
            await trace.WaitAsync("sourceMembershipLeaveStarted");
            trace.ReleaseSourceLeave.TrySetResult();
            _ = await saved.WaitAsync(TimeSpan.FromSeconds(10));
            _ = await prefix.WaitAsync(TimeSpan.FromSeconds(10));
            _ = await temporary.WaitAsync(TimeSpan.FromSeconds(10));
            await target
                .Runtime.WaitForAcceptedActorHandoffsAsync(CancellationToken.None)
                .WaitAsync(TimeSpan.FromSeconds(2));

            Assert.Equal(new[] { "saved", "prefix", "temporary" }, trace.DeliveredMarkers);
            Assert.Equal("target", trace.PublicJoinCompletionNode);
            Assert.Equal(1, trace.TargetLifecycleAttemptCount);
            var orderedEvents = trace.Events;
            Assert.True(
                Array.IndexOf(orderedEvents.ToArray(), "targetLifecycleCompleted")
                    < Array.IndexOf(orderedEvents.ToArray(), "sourceLeaveOneWaySubmitted")
            );
            Assert.True(
                Array.IndexOf(orderedEvents.ToArray(), "sourceLeaveOneWaySubmitted")
                    < Array.IndexOf(orderedEvents.ToArray(), "publicJoinCompleted")
            );
            Assert.True(
                Array.IndexOf(orderedEvents.ToArray(), "publicJoinCompleted")
                    < Array.IndexOf(orderedEvents.ToArray(), "savedWorkAdmitted")
            );
            Assert.Equal(1, trace.Events.Count(static value => value == "publicJoinCompleted"));
            await WaitForSteadyActorAuthorityAsync(locationStore, actorId);
            var authorityMutations = trace.TargetAuthorityMutationCount;
            if (replaceRouteAt != 0)
            {
                var sourceNode = source
                    .Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
                    .Node;
                var targetNode = target
                    .Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
                    .Node;
                Assert.True(
                    sourceNode.ObservePeerRoute(targetNode.RoutingId).SelectedGeneration
                        != sourceRouteBefore
                        || targetNode.ObservePeerRoute(sourceNode.RoutingId).SelectedGeneration
                            != targetRouteBefore,
                    "The reciprocal connection must replace a Core-selected route during Join."
                );
            }
            await cutover.ReplayCutoverAsync(CancellationToken.None);
            await Task.Delay(100);
            Assert.Equal(authorityMutations, trace.TargetAuthorityMutationCount);
            Assert.Equal(1, trace.TargetLifecycleAttemptCount);
            Assert.Equal(1, trace.Events.Count(static value => value == "publicJoinCompleted"));
        }
        catch (Exception error)
        {
            if (
                Environment.GetEnvironmentVariable(
                    RelocationBehaviorHost.FlowPathEnvironmentVariable
                ) is
                { } failurePath
            )
                File.WriteAllText(failurePath + ".failure", error.ToString());
            throw;
        }
        finally
        {
            routeProxy?.Resume();
            completionRelease.TrySetResult();
            locationStore.ReleaseSourceAbortWrite.TrySetResult();
            cutover.ReleasePrepareCall.TrySetResult();
            cutover.ReleaseCutoverSend.TrySetResult();
            trace.ReleaseTargetLifecycle.TrySetResult();
            trace.ReleaseSourceLeave.TrySetResult();
            if (replaceRouteAt != 0)
            {
                await source.Runtime.ForceStopAsync(CancellationToken.None);
                await target.Runtime.ForceStopAsync(CancellationToken.None);
            }
        }

        async Task ReplaceSelectedRouteAsync()
        {
            var sourceNode = source
                .Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
                .Node;
            var targetNode = target
                .Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
                .Node;
            sourceRouteBefore = sourceNode
                .ObservePeerRoute(targetNode.RoutingId)
                .SelectedGeneration;
            targetRouteBefore = targetNode
                .ObservePeerRoute(sourceNode.RoutingId)
                .SelectedGeneration;
            var targetEndpoint = target
                .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                .GetListenerStatus(ZLinkListenerKind.RouteMesh, RelocationBehaviorHost.MeshName)
                .Endpoint;
            // The test injects a reciprocal manual connection while the
            // existing pipe holds a relocation record.
            sourceNode.ConnectPeer(targetNode.RoutingId, targetEndpoint);
            automaticConnections.TrySetResult();
            while (true)
            {
                var sourceRoute = sourceNode.ObservePeerRoute(targetNode.RoutingId);
                var targetRoute = targetNode.ObservePeerRoute(sourceNode.RoutingId);
                if (
                    sourceRoute.SelectedGeneration != sourceRouteBefore
                    && targetRoute.SelectedGeneration != targetRouteBefore
                )
                    break;
                await Task.WhenAny(sourceRoute.Changed, targetRoute.Changed)
                    .WaitAsync(TimeSpan.FromSeconds(3));
            }
        }
    }

    [Fact]
    public async Task ActorJoin_retransmitted_boundary_batch_replaces_the_earlier_copy()
    {
        var trace = new RelocationBehaviorTrace();
        var cutover = new CanonicalRelocationTransportProbe(trace)
        {
            ResendBoundaryBatchBeforeCutover = true,
        };
        var locationStore = new RecordingLocationStore(
            new ZLinkInMemoryProviderLocationStore(),
            trace
        );
        var actorId = $"behavior-resend-actor-{Guid.NewGuid():N}";
        var targetSpotId = $"behavior-resend-spot-{Guid.NewGuid():N}";
        trace.ActorId = actorId;

        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            locationStore,
            registerTargetSpot: false,
            canonicalTransportProbe: cutover
        );
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Timeout(TimeSpan.FromSeconds(10))
                .Async()
        );
        trace.SourceObjectGeneration = created.Actor.ObjectGeneration;
        trace.SourceNodeRid = created.Actor.NodeRid;
        await locationStore.ObserveActorAuthorityAsync(actorId);

        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            locationStore,
            registerTargetSpot: true,
            canonicalTransportProbe: cutover
        );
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
        var spot = await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(targetSpotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Request(ZLinkMessage.Empty)
            .Timeout(TimeSpan.FromSeconds(10))
            .Async();
        trace.TargetNodeRid = target.LocalNodeRid;
        Assert.Equal(target.LocalNodeRid, spot.Spot.NodeRid);

        var client = source.Services.GetRequiredService<IZLinkActorClient>();
        var join = client
            .RequestToActor(actorId, new BeginBehaviorJoin(targetSpotId))
            .Timeout(TimeSpan.FromSeconds(15))
            .Async<BehaviorAck>()
            .AsTask();
        await trace.WaitAsync("relocationRequested");
        trace.ReleaseJoinHandler.TrySetResult();
        _ = await join.WaitAsync(TimeSpan.FromSeconds(15));
        await trace.WaitAsync("targetAdmissionReplied");

        try
        {
            await cutover.PrepareCallStarted.Task.WaitAsync(TimeSpan.FromSeconds(3));
            var prefix = client
                .RequestToActor(actorId, new BehaviorWork("prefix"))
                .Timeout(TimeSpan.FromSeconds(15))
                .Async<BehaviorAck>()
                .AsTask();
            await Task.Delay(100);
            cutover.ReleasePrepareCall.TrySetResult();
            await cutover.CutoverSendStarted.Task.WaitAsync(TimeSpan.FromSeconds(3));
            Assert.True(cutover.DataSendCount > 0);

            //  Relocation flow §4.4: the target keeps each received record and
            //  verifies the last `count` of them — the whole batch the source
            //  sent right before the cutover — so the copy sent twice commits
            //  and every record runs once.
            cutover.ReleaseCutoverSend.TrySetResult();
            await cutover.CutoverSendSubmitted.Task.WaitAsync(TimeSpan.FromSeconds(3));
            await trace.WaitAsync("targetLifecycleStarted");
            trace.ReleaseTargetLifecycle.TrySetResult();
            trace.ReleaseSourceLeave.TrySetResult();
            _ = await prefix.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(new[] { "prefix" }, trace.DeliveredMarkers);
        }
        finally
        {
            cutover.ReleasePrepareCall.TrySetResult();
            cutover.ReleaseCutoverSend.TrySetResult();
            trace.ReleaseTargetLifecycle.TrySetResult();
            trace.ReleaseSourceLeave.TrySetResult();
        }
    }

    [Fact]
    public Task ActorJoin_target_cutover_wait_is_a_warning_and_only_the_verified_cutover_commits() =>
        VerifyTargetReadyAsync(dropReady: false);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public Task ActorJoin_restore_and_preserve_follow_authority_order(bool replay) =>
        VerifyTargetReadyAsync(dropReady: true, replay);

    private static async Task VerifyTargetReadyAsync(bool dropReady, bool replay = false)
    {
        var trace = new RelocationBehaviorTrace
        {
            ExpectedJoinAccepted = !dropReady,
            ExpectedDeliveryNode = dropReady ? "source" : "target",
        };
        var joinTimeout = TimeSpan.FromSeconds(2);
        var sourceTime = new JoinCleanupClock();
        var targetTime = new ControllableTimeProvider();
        using var replyWait = new CancellationTokenSource();
        var cutover = new CanonicalRelocationTransportProbe(trace, holdTargetReady: true);
        var locationStore = new RecordingLocationStore(
            new ZLinkInMemoryProviderLocationStore(),
            trace
        );
        var actorId = $"behavior-fallback-actor-{Guid.NewGuid():N}";
        var targetSpotId = $"behavior-fallback-spot-{Guid.NewGuid():N}";
        trace.ActorId = actorId;

        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            locationStore,
            registerTargetSpot: false,
            timeProvider: dropReady ? sourceTime : null,
            canonicalTransportProbe: cutover
        );
        var actorManager = source.Services.GetRequiredService<IZLinkActorManager>();
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await actorManager
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Timeout(TimeSpan.FromSeconds(10))
                .Async()
        );
        trace.SourceObjectGeneration = created.Actor.ObjectGeneration;
        trace.SourceNodeRid = created.Actor.NodeRid;
        await locationStore.ObserveActorAuthorityAsync(actorId);

        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            locationStore,
            registerTargetSpot: true,
            timeProvider: targetTime,
            canonicalTransportProbe: cutover
        );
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

        var spot = await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(targetSpotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Request(ZLinkMessage.Empty)
            .Timeout(TimeSpan.FromSeconds(10))
            .Async();
        trace.TargetNodeRid = target.LocalNodeRid;
        Assert.Equal(target.LocalNodeRid, spot.Spot.NodeRid);

        var client = source.Services.GetRequiredService<IZLinkActorClient>();
        if (dropReady)
        {
            cutover.FailNextTargetReadySend();
            if (replay)
                cutover.PrepareReplyStop = replyWait.Token;
            locationStore.HoldSourcePreserve = true;
        }
        var join = client
            .RequestToActor(
                actorId,
                new BeginBehaviorJoin(targetSpotId, dropReady ? joinTimeout : null)
            )
            .Timeout(TimeSpan.FromSeconds(15))
            .Async<BehaviorAck>()
            .AsTask();
        await trace.WaitAsync("relocationRequested");
        var saved = client
            .RequestToActor(actorId, new BehaviorWork("saved"))
            .Timeout(TimeSpan.FromSeconds(15))
            .Async<BehaviorAck>()
            .AsTask();
        trace.ReleaseJoinHandler.TrySetResult();
        _ = await join.WaitAsync(TimeSpan.FromSeconds(15));
        await trace.WaitAsync("targetAdmissionReplied");

        try
        {
            await cutover.PrepareCallStarted.Task;
            if (dropReady)
                locationStore.HeldSourceAbort = cutover.RelocationId;
            cutover.ReleasePrepareCall.TrySetResult();
            await cutover.TargetPreparedBeforeReadySend.Task;
            targetTime.AdvanceMonotonic(TimeSpan.FromMilliseconds(1_100));
            Assert.False(trace.HasTargetAuthorityMutation);
            Assert.DoesNotContain("targetLifecycleStarted", trace.Events);
            cutover.ReleaseTargetReadySend.TrySetResult();
            if (dropReady)
            {
                var budget = TimeSpan.FromSeconds(6);
                await cutover.TargetReadyFailureInjected.Task.WaitAsync(budget);
                Assert.Equal(1, GetTargetAttemptState(target.Runtime).Staged);
                Assert.False(cutover.CutoverSendStarted.Task.IsCompleted);
                if (replay)
                {
                    // End the native request wait while the Join itself is still live.
                    replyWait.Cancel();
                    await cutover.PrepareFailure.Task.WaitAsync(budget);
                }
                // Observe Preserve against the same monotonic clock as the Join deadline.
                Assert.False(locationStore.SourceAbortWriteStarted.Task.IsCompleted);
                sourceTime.Advance(joinTimeout);
                await locationStore.SourceAbortWriteStarted.Task.WaitAsync(budget);
                Assert.Empty(trace.JoinCompletions);
                Assert.False(saved.IsCompleted);
                Assert.False(trace.HasTargetAuthorityMutation);
                Assert.Equal(1, GetTargetAttemptState(target.Runtime).Staged);
                if (replay)
                {
                    var response = await cutover.RetryPrepareAsync(CancellationToken.None, budget);
                    Assert.Equal(
                        response,
                        await cutover.RetryPrepareAsync(CancellationToken.None, budget)
                    );
                }
                Assert.Equal(1, cutover.TargetPrepareCallCount);
                Assert.False(cutover.CutoverSendStarted.Task.IsCompleted);
                locationStore.ReleaseSourceAbortWrite.TrySetResult();
                await saved.WaitAsync(budget);
                var result = Assert.Single(trace.JoinCompletions);
                Assert.Equal("source", result.Node);
                Assert.Equal(
                    ZLinkFrameworkErrorKind.DeadlineExceeded,
                    Assert.IsType<ZLinkActorJoinCompletion.Failed>(result.Completion).Kind
                );
                Assert.Equal(
                    new[] { "sourcePreserveConfirmed", "publicJoinCompleted", "savedWorkAdmitted" },
                    trace.Events.Where(e =>
                        e
                            is "sourcePreserveConfirmed"
                                or "publicJoinCompleted"
                                or "savedWorkAdmitted"
                    )
                );
                targetTime.AdvanceMonotonic(TimeSpan.FromSeconds(2));
                await cutover.TargetRollbackDestroyCompleted.Task.WaitAsync(budget);
                Assert.Equal(0, GetTargetAttemptState(target.Runtime).Staged);
                Assert.False(
                    target.Runtime.TryGetCreatedActorState(
                        actorId,
                        RelocationBehaviorHost.ActorType,
                        out _
                    )
                );
                Assert.False(trace.HasTargetAuthorityMutation);
                Assert.DoesNotContain("targetLifecycleStarted", trace.Events);
                return;
            }
            await cutover.ReadyReplyReceived.Task;
            await cutover.CutoverSendStarted.Task;
            Assert.False(cutover.CutoverSendSubmitted.Task.IsCompleted);
            Assert.False(trace.HasTargetAuthorityMutation);

            cutover.FailNextTargetReadySend();
            var duplicate = cutover
                .RetryPrepareAsync(CancellationToken.None, TimeSpan.FromMilliseconds(500))
                .AsTask();
            var signal = cutover.TargetReadyFailureInjected.Task;
            Assert.Same(signal, await Task.WhenAny(signal, duplicate));

            targetTime.AdvanceMonotonic(TimeSpan.FromMilliseconds(900));
            Assert.False(trace.HasTargetAuthorityMutation);
            Assert.DoesNotContain("targetLifecycleStarted", trace.Events);

            var duplicateFailure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await duplicate
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, duplicateFailure.Kind);

            //  Relocation flow §4.4: RelocationCutoverWaitTimeout (1,000 ms) is
            //  only a Warning threshold. Without a verified cutover the target
            //  starts neither its authority CAS nor dispatch.
            targetTime.AdvanceMonotonic(TimeSpan.FromMilliseconds(5_000));
            await Task.Delay(TimeSpan.FromMilliseconds(300));
            Assert.False(trace.HasTargetAuthorityMutation);
            Assert.DoesNotContain("targetLifecycleStarted", trace.Events);

            //  The received cutover verifies the boundary batch and alone
            //  opens the CAS.
            cutover.ReleaseCutoverSend.TrySetResult();
            await cutover.CutoverSendSubmitted.Task;
            await trace.WaitForTargetAuthorityMutationAsync();
            await trace.WaitAsync("targetLifecycleStarted");
            trace.ReleaseTargetLifecycle.TrySetResult();
            await cutover.SourceLeaveSubmitted.Task;
            await trace.WaitAsync("publicJoinCompleted");
            Assert.False(trace.ReleaseSourceLeave.Task.IsCompleted);
            await trace.WaitAsync("sourceMembershipLeaveStarted");

            // Publication releases after the Join callback and before the target stage ends.
            await WaitUntilAsync(() => GetTargetAttemptState(target.Runtime).Count == 0);
            await cutover.TargetCutoverCompleted.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await WaitForSteadyActorAuthorityAsync(locationStore, actorId);
            var authorityMutations = trace.TargetAuthorityMutationCount;
            var lifecycleAttempts = trace.TargetLifecycleAttemptCount;
            var publicCompletions = trace.Events.Count(static value =>
                value == "publicJoinCompleted"
            );

            await cutover.ReplayCutoverAsync(CancellationToken.None);
            await cutover.DuplicateTargetCutoverReturned.Task.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(authorityMutations, trace.TargetAuthorityMutationCount);
            Assert.Equal(lifecycleAttempts, trace.TargetLifecycleAttemptCount);
            Assert.Equal(
                publicCompletions,
                trace.Events.Count(static value => value == "publicJoinCompleted")
            );

            trace.ReleaseSourceLeave.TrySetResult();
            _ = await saved.WaitAsync(TimeSpan.FromSeconds(10));
        }
        finally
        {
            locationStore.ReleaseSourceAbortWrite.TrySetResult();
            cutover.ReleasePrepareCall.TrySetResult();
            cutover.ReleaseTargetReadySend.TrySetResult();
            cutover.ReleaseCutoverSend.TrySetResult();
            trace.ReleaseTargetLifecycle.TrySetResult();
            trace.ReleaseSourceLeave.TrySetResult();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ActorJoin_target_ready_submit_failure_reuses_staging_on_exact_prepare_retry(
        bool sourcePreserves
    )
    {
        var trace = new RelocationBehaviorTrace();
        var transport = new CanonicalRelocationTransportProbe(
            trace,
            holdTargetReady: true,
            failTargetReadyOnce: true
        );
        var locationStore = new RecordingLocationStore(
            new ZLinkInMemoryProviderLocationStore(),
            trace
        );
        var actorId = $"behavior-ready-failure-actor-{Guid.NewGuid():N}";
        var targetSpotId = $"behavior-ready-failure-spot-{Guid.NewGuid():N}";
        trace.ActorId = actorId;

        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            locationStore,
            registerTargetSpot: false,
            canonicalTransportProbe: transport
        );
        var actorManager = source.Services.GetRequiredService<IZLinkActorManager>();
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await actorManager
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Timeout(TimeSpan.FromSeconds(10))
                .Async()
        );
        trace.SourceObjectGeneration = created.Actor.ObjectGeneration;
        trace.SourceNodeRid = created.Actor.NodeRid;
        await locationStore.ObserveActorAuthorityAsync(actorId);

        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            locationStore,
            registerTargetSpot: true,
            canonicalTransportProbe: transport
        );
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

        var spot = await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(targetSpotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Request(ZLinkMessage.Empty)
            .Timeout(TimeSpan.FromSeconds(10))
            .Async();
        trace.TargetNodeRid = target.LocalNodeRid;
        Assert.Equal(target.LocalNodeRid, spot.Spot.NodeRid);

        var join = source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new BeginBehaviorJoin(targetSpotId))
            .Timeout(TimeSpan.FromSeconds(15))
            .Async<BehaviorAck>()
            .AsTask();
        await trace.WaitAsync("relocationRequested");
        trace.ReleaseJoinHandler.TrySetResult();
        _ = await join.WaitAsync(TimeSpan.FromSeconds(15));
        await trace.WaitAsync("targetAdmissionReplied");

        try
        {
            await transport.PrepareCallStarted.Task;
            await Assert.ThrowsAsync<IOException>(async () =>
                await transport.RetryGatedTargetPrepareAsync(CancellationToken.None)
            );
            Assert.Equal(0, transport.TargetAbortCallCount);
            Assert.False(trace.HasTargetAuthorityMutation);
            var retry = transport.RetryGatedTargetPrepareAsync(CancellationToken.None).AsTask();
            await transport.TargetPreparedBeforeReadySend.Task;
            transport.ReleaseTargetReadySend.TrySetResult();
            _ = await retry;
            transport.SubmitRetriedTargetReady();
            await transport.AbortRetriedTargetPrepareAsync();
            Assert.False(transport.TargetRollbackDestroyStarted.Task.IsCompleted);
            Assert.False(trace.HasTargetAuthorityMutation);
            Assert.True(
                target.Runtime.TryGetCreatedActorState(
                    actorId,
                    RelocationBehaviorHost.ActorType,
                    out _
                )
            );
            if (sourcePreserves)
            {
                var repository = new ZLinkProviderLocationRepository(locationStore);
                var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
                var authority = Assert
                    .IsType<ZLinkAuthorityReadResult.Found>(
                        await repository.ReadAuthorityAsync(key)
                    )
                    .Snapshot;
                Assert.NotNull(
                    await new ZLinkStandaloneActorRelocationPrecommitCoordinator(
                        repository
                    ).TryPreserveSourceAsync(
                        key,
                        authority,
                        transport.RelocationId,
                        CancellationToken.None
                    )
                );
                await transport.TargetRollbackDestroyStarted.Task.WaitAsync(
                    TimeSpan.FromSeconds(3)
                );
                transport.ReleaseTargetRollbackDestroy.TrySetResult();
                await transport.TargetRollbackDestroyCompleted.Task.WaitAsync(
                    TimeSpan.FromSeconds(3)
                );
                Assert.False(
                    target.Runtime.TryGetCreatedActorState(
                        actorId,
                        RelocationBehaviorHost.ActorType,
                        out _
                    )
                );
                Assert.False(trace.HasTargetAuthorityMutation);
                return;
            }
            //  Relocation flow §4.4–4.5: READY alone never starts the target
            //  CAS. The source's own Prepare reaches the reused staging, and
            //  only its verified cutover opens the CAS and the lifecycle.
            transport.ReleasePrepareCall.TrySetResult();
            transport.ReleaseCutoverSend.TrySetResult();
            await transport.CutoverSendSubmitted.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await trace.WaitAsync("targetLifecycleStarted");
        }
        finally
        {
            transport.ReleasePrepareCall.TrySetResult();
            transport.ReleaseTargetAbortRegistration.TrySetResult();
            transport.ReleaseTargetRollbackDestroy.TrySetResult();
            transport.ReleaseRetriedTargetRollbackDestroy.TrySetResult();
            transport.ReleaseTargetReadySend.TrySetResult();
            transport.FailHeldTargetReadySend.TrySetResult();
            transport.ReleaseCutoverSend.TrySetResult();
            trace.ReleaseTargetLifecycle.TrySetResult();
            trace.ReleaseSourceLeave.TrySetResult();
        }
    }

    [Fact]
    public async Task ActorJoin_force_stop_cancels_held_target_rollback_without_losing_terminal_owner()
    {
        var trace = new RelocationBehaviorTrace();
        AutoConnectLifecycleCoordinatorTests.CancellationObservingResolver? targetDiscovery = null;
        var transport = new CanonicalRelocationTransportProbe(
            trace,
            holdTargetReady: true,
            failTargetReadyOnce: true,
            holdRetriedTargetRollbackDestroy: true
        );
        var locationStore = new RecordingLocationStore(
            new ZLinkInMemoryProviderLocationStore(),
            trace
        );
        var actorId = $"behavior-force-abort-actor-{Guid.NewGuid():N}";
        var targetSpotId = $"behavior-force-abort-spot-{Guid.NewGuid():N}";
        trace.ActorId = actorId;

        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            locationStore,
            registerTargetSpot: false,
            canonicalTransportProbe: transport
        );
        var actorManager = source.Services.GetRequiredService<IZLinkActorManager>();
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await actorManager
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Timeout(TimeSpan.FromSeconds(10))
                .Async()
        );
        trace.SourceObjectGeneration = created.Actor.ObjectGeneration;
        trace.SourceNodeRid = created.Actor.NodeRid;
        await locationStore.ObserveActorAuthorityAsync(actorId);

        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            locationStore,
            registerTargetSpot: true,
            canonicalTransportProbe: transport,
            meshResolverWrapper: inner =>
                targetDiscovery =
                    new AutoConnectLifecycleCoordinatorTests.CancellationObservingResolver(inner)
        );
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
        var spot = await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(targetSpotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Request(ZLinkMessage.Empty)
            .Timeout(TimeSpan.FromSeconds(10))
            .Async();
        trace.TargetNodeRid = target.LocalNodeRid;
        Assert.Equal(target.LocalNodeRid, spot.Spot.NodeRid);

        var join = source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new BeginBehaviorJoin(targetSpotId))
            .Timeout(TimeSpan.FromSeconds(15))
            .Async<BehaviorAck>()
            .AsTask();
        await trace.WaitAsync("relocationRequested");
        trace.ReleaseJoinHandler.TrySetResult();
        _ = await join.WaitAsync(TimeSpan.FromSeconds(15));
        await trace.WaitAsync("targetAdmissionReplied");

        try
        {
            await transport.PrepareCallStarted.Task.WaitAsync(TimeSpan.FromSeconds(3));
            transport.ReleasePrepareCall.TrySetResult();
            await transport.TargetReadyFailureInjected.Task.WaitAsync(TimeSpan.FromSeconds(3));
            //  Spec 15 §4.2 / spec 52 §3.2: a failed READY submission is
            //  retryable submission state, not a relocation failure — the
            //  target keeps the exact prepared stage (removed only by an
            //  explicit abort or preparation-validity expiry), so no rollback
            //  destroy may start here.
            Assert.False(transport.TargetRollbackDestroyStarted.Task.IsCompleted);
            transport.ReleaseTargetReadySend.TrySetResult();
            using var retryDeadline = new CancellationTokenSource(TimeSpan.FromSeconds(3));
            _ = await RetryTargetPrepareAfterCleanupAsync(transport, retryDeadline.Token);
            //  Explicit abort of the retained stage drives the target
            //  rollback destroy, which the probe holds (this constructor
            //  keeps ReleaseTargetRollbackDestroy unset) so force stop finds
            //  it in flight.
            await transport.AbortRetriedTargetPrepareAsync();
            await transport.TargetRollbackDestroyStarted.Task.WaitAsync(TimeSpan.FromSeconds(3));
            var admission = target
                .Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
                .ActivationAdmission;
            Assert.Equal(1, admission.Active);

            // Host relocation §14 requires discovery callbacks to terminate before
            // transport teardown completes, including after the drain deadline.
            targetDiscovery!.HoldReads = true;
            await targetDiscovery.ReadEntered.Task.WaitAsync(TimeSpan.FromSeconds(3));
            var forceStop = target
                .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                .ShutdownAsync(TimeSpan.FromMilliseconds(100))
                .AsTask();
            var result = await forceStop.WaitAsync(TimeSpan.FromSeconds(5));

            Assert.Equal(ZLinkFrameworkTerminationOutcome.ForceStopped, result.Outcome);
            Assert.False(target.Runtime.IsStarted);
            Assert.True(targetDiscovery.ReadExited.Task.IsCompleted);
            Assert.False(transport.TargetRollbackDestroyCompleted.Task.IsCompleted);
            Assert.Equal(0, admission.Active);
        }
        finally
        {
            targetDiscovery?.ReleaseRead.TrySetResult();
            transport.ReleasePrepareCall.TrySetResult();
            transport.ReleaseTargetAbortRegistration.TrySetResult();
            transport.ReleaseTargetRollbackDestroy.TrySetResult();
            transport.ReleaseRetriedTargetRollbackDestroy.TrySetResult();
            transport.ReleaseTargetReadySend.TrySetResult();
            transport.FailHeldTargetReadySend.TrySetResult();
            transport.ReleaseCutoverSend.TrySetResult();
            trace.ReleaseTargetLifecycle.TrySetResult();
            trace.ReleaseSourceLeave.TrySetResult();
        }
    }

    [Fact]
    public async Task Local_closed_seal_reports_deadline_without_a_cancellable_wait()
    {
        var trace = new RelocationBehaviorTrace();
        var store = new RecordingLocationStore(new ZLinkInMemoryProviderLocationStore(), trace);
        await using var host = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            registerTargetSpot: false
        );
        var actorId = $"local-closed-seal-{Guid.NewGuid():N}";
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await host
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Async()
        );
        var session = new ZLinkSessionContext(
            host.Runtime,
            new RelocationBehaviorStream(RoutingId.From("local-closed-session")),
            new RelocationBehaviorSessionHandlers(),
            static () => ValueTask.CompletedTask,
            static _ => ValueTask.CompletedTask
        );
        await session.Actors.BindAsync(created.Actor);
        Assert.True(host.Runtime.TryGetActorState(actorId, out var state));
        Assert.True(state.TryGetBoundSession(out var route));
        var context = ZLinkSessionRelocationContext.Create(
            Guid.NewGuid(),
            "source",
            route.OwnerLeaseGeneration,
            created.Actor.NodeRid,
            route.TargetNodeGeneration,
            "v1"
        );
        var seal = ZLinkSessionRelocationWire.CreateSeal(
            actorId,
            created.Actor.NodeRid,
            route,
            context,
            RoutingId.From("target"),
            3
        );
        Assert.NotNull(
            await host.Runtime.SealCanonicalSessionActorRouteAsync(
                RelocationBehaviorHost.MeshName,
                seal,
                CancellationToken.None
            )
        );
        Assert.True(
            host.Runtime.RouteCanonicalSessionActor(
                ZLinkSessionRelocationWire.CreateAbort(actorId, route, context),
                default
            )
        );
        Assert.Null(
            await host.Runtime.SealCanonicalSessionActorRouteAsync(
                RelocationBehaviorHost.MeshName,
                seal,
                CancellationToken.None
            )
        );
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        // The Session owner has already decided no response. A cancelled token
        // exposes any artificial wait without measuring or waiting for a deadline.
        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await host.Runtime.SealSessionRelocationAsync(
                RelocationBehaviorHost.MeshName,
                host.LocalNodeRid,
                seal,
                cancelled.Token
            )
        );
        Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, error.Kind);
    }

    [Fact]
    public async Task BindingAbsent_closed_Session_allows_relocation_and_inflight_disconnect_once()
    {
        using var flowListener = Environment.GetEnvironmentVariable(
            RelocationBehaviorHost.FlowPathEnvironmentVariable
        )
            is { } flowPath
            ? new TestHostMessageFlowListener(flowPath)
            : null;
        var trace = new RelocationBehaviorTrace();
        var transport = new CanonicalRelocationTransportProbe(trace);
        var locationStore = new RecordingLocationStore(
            new ZLinkInMemoryProviderLocationStore(),
            trace
        );
        var actorId = $"binding-absent-{Guid.NewGuid():N}";
        var targetSpotId = $"binding-absent-spot-{Guid.NewGuid():N}";
        trace.ActorId = actorId;
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            locationStore,
            registerTargetSpot: false
        );
        var failed = new TaskCompletionSource<Exception>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        source.Runtime.ErrorSink.UnhandledCallbackException += exception =>
            failed.TrySetResult(exception);
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Async()
        );
        Assert.Equal(source.LocalNodeRid, created.Actor.NodeRid);
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            locationStore,
            registerTargetSpot: true,
            canonicalTransportProbe: transport
        );
        target.Runtime.ErrorSink.UnhandledCallbackException += exception =>
            failed.TrySetResult(exception);
        await using var sessionOwner = await RelocationBehaviorHost.StartAsync(
            "session-owner",
            trace,
            locationStore,
            registerTargetSpot: false
        );
        var stream = new RelocationBehaviorStream(
            RoutingId.From($"binding-absent-session-{Guid.NewGuid():N}")
        );
        var closed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var session = new ZLinkSessionContext(
            sessionOwner.Runtime,
            stream,
            new RelocationBehaviorSessionHandlers(),
            () =>
            {
                closed.TrySetResult();
                return ValueTask.CompletedTask;
            },
            static _ => ValueTask.CompletedTask
        );
        var bound = Assert.IsType<ZLinkSessionActor>(await session.Actors.BindAsync(created.Actor));
        Assert.True(
            sessionOwner.Runtime.TryGetSessionActorBinding(actorId, session, out var binding)
        );
        var spot = await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(targetSpotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Request(ZLinkMessage.Empty)
            .Async();
        Assert.Equal(target.LocalNodeRid, spot.Spot.NodeRid);
        var join = source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new BeginBehaviorJoin(targetSpotId))
            .Async<BehaviorAck>()
            .AsTask();
        try
        {
            await trace.WaitAsync("relocationRequested");
            // The deferred Join cannot seal until this handler returns. Close
            // the Session binding while its disconnect notification is held.
            sessionOwner.Runtime.UnbindSessionActor(actorId, session, bound.BindingToken);
            await session.CloseAsync();
            await closed.Task;
            Assert.True(source.Runtime.TryGetActorState(actorId, out var sourceState));
            Assert.True(sourceState.TryGetBoundSession(out _));
            trace.ReleaseJoinHandler.TrySetResult();
            await join;
            var lifecycle = trace.WaitAsync("targetLifecycleStarted");
            if (ReferenceEquals(await Task.WhenAny(lifecycle, failed.Task), failed.Task))
                ExceptionDispatchInfo.Capture(await failed.Task).Throw();
            await lifecycle;
            trace.ReleaseTargetLifecycle.TrySetResult();
            await trace.WaitAsync("publicJoinCompleted");
            await target.Runtime.WaitForAcceptedActorHandoffsAsync(CancellationToken.None);
            Assert.False(transport.SessionRouteStarted.Task.IsCompleted);
            // The source learns the target commit by polling the authority
            // (location runtime §10), so the target Join terminal above does
            // not order the source relocation terminal. The source releases
            // its Deferred Join barrier only after that terminal's finally.
            await WaitUntilAsync(() => sourceState._membershipTransitionPending == 0);
            var node = (
                (ZLinkBackendSpotNodeWrapper)
                    source.Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName).Node
            ).NativeNode;
            Assert.Empty(node._sessionRelocationSealReplyTerminals);
            Assert.True(target.Runtime.TryGetActorState(actorId, out var targetState));
            Assert.False(targetState.TryGetBoundSession(out _));
            // Release the one notification retained with the removed binding.
            // Message Follow carries it to the target without a Session route.
            await sessionOwner.Runtime.NotifyActorDisconnectedAsync(
                binding,
                CancellationToken.None
            );
            var disconnected = trace.WaitAsync("targetDisconnected");
            if (ReferenceEquals(await Task.WhenAny(disconnected, failed.Task), failed.Task))
                ExceptionDispatchInfo.Capture(await failed.Task).Throw();
            await disconnected;
            var reply = await target
                .Services.GetRequiredService<IZLinkActorClient>()
                .RequestToActor(actorId, new BehaviorWork("direct"))
                .Async<BehaviorAck>();
            Assert.Equal("direct", reply.Marker);
            Assert.Equal(1, trace.Events.Count(value => value == "targetDisconnected"));
            Assert.Equal(1, trace.Events.Count(value => value == "publicJoinCompleted"));
        }
        finally
        {
            trace.ReleaseJoinHandler.TrySetResult();
            trace.ReleaseTargetLifecycle.TrySetResult();
            trace.ReleaseSourceLeave.TrySetResult();
            await join;
        }
    }

    [Fact]
    public async Task ActorJoin_target_callback_push_converges_after_completed_without_waiting_for_discovery_poll()
    {
        var trace = new RelocationBehaviorTrace { SendTargetLifecyclePush = true };
        var transport = new CanonicalRelocationTransportProbe(trace);
        var locationStore = new RecordingLocationStore(
            new ZLinkInMemoryProviderLocationStore(),
            trace
        );
        var actorId = $"behavior-push-actor-{Guid.NewGuid():N}";
        var targetSpotId = $"behavior-push-spot-{Guid.NewGuid():N}";
        trace.ActorId = actorId;

        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            locationStore,
            registerTargetSpot: false
        );
        var sourceFailure = new TaskCompletionSource<Exception>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        source.Runtime.ErrorSink.UnhandledCallbackException += exception =>
            sourceFailure.TrySetResult(exception);
        var actorManager = source.Services.GetRequiredService<IZLinkActorManager>();
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await actorManager
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Timeout(TimeSpan.FromSeconds(10))
                .Async()
        );
        var stream = new RelocationBehaviorStream(
            RoutingId.From($"behavior-session-{Guid.NewGuid():N}")
        );
        var session = new ZLinkSessionContext(
            source.Runtime,
            stream,
            new RelocationBehaviorSessionHandlers(),
            static () => ValueTask.CompletedTask,
            static _ => ValueTask.CompletedTask
        );
        _ = await session.Actors.BindAsync(created.Actor);

        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            locationStore,
            registerTargetSpot: true,
            pollingInterval: TimeSpan.FromSeconds(3),
            canonicalTransportProbe: transport
        );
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

        var spot = await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(targetSpotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Request(ZLinkMessage.Empty)
            .Timeout(TimeSpan.FromSeconds(10))
            .Async();
        Assert.Equal(target.LocalNodeRid, spot.Spot.NodeRid);

        //  Regression pin (6fa7d6aab8): the direct remote-join cutover once
        //  activated the canonical-maintenance replay against the remote-join
        //  import, threw, and died as a detached task whose only surface was
        //  a target-side ProtocolError — the session route was never
        //  committed and the cross-node push (actor node != session node)
        //  vanished without any error. The target monitor must therefore end
        //  this join with no new protocol errors.
        using var targetMonitor = target
            .Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
            .Node.OpenMeshMonitor();
        var targetProtocolErrorsBeforeJoin = targetMonitor.Status().ProtocolErrors;

        var join = source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new BeginBehaviorJoin(targetSpotId))
            .Timeout(TimeSpan.FromSeconds(15))
            .Async<BehaviorAck>()
            .AsTask();
        await trace.WaitAsync("relocationRequested");
        trace.ReleaseJoinHandler.TrySetResult();
        _ = await join.WaitAsync(TimeSpan.FromSeconds(15));
        await trace.WaitAsync("targetLifecycleStarted");
        trace.ReleaseTargetLifecycle.TrySetResult();
        await trace.WaitAsync("publicJoinCompleted");
        Assert.Equal(1, trace.Events.Count(static value => value == "publicJoinCompleted"));
        Assert.IsType<ZLinkActorJoinCompletion.Accepted>(
            Assert.Single(trace.JoinCompletions).Completion
        );
        await target
            .Runtime.WaitForAcceptedActorHandoffsAsync(CancellationToken.None)
            .WaitAsync(TimeSpan.FromSeconds(1));

        try
        {
            await transport.RemoteSessionPushSubmitted.Task.WaitAsync(TimeSpan.FromSeconds(1));
            await transport.SessionRouteStarted.Task.WaitAsync(TimeSpan.FromSeconds(1));
            await transport.SessionRouteCompleted.Task.WaitAsync(TimeSpan.FromSeconds(1));
            var submittedPush = Assert.IsType<Pb.BoundSessionSend>(transport.RemoteSessionPush);
            Assert.Equal(source.LocalNodeRid, transport.RemoteSessionPushTarget);
            var appliedRoute = Assert.IsType<ZLinkServiceWireCodec.SessionRelocationRouteRecord>(
                transport.SessionRoute
            );
            Assert.Equal(
                appliedRoute.Actor.ObjectGeneration,
                submittedPush.Actor.ActorObjectGeneration
            );
            Assert.Equal(
                appliedRoute.Route.TargetNodeGeneration,
                submittedPush.Actor.TargetNodeGeneration
            );
            Assert.Equal(
                appliedRoute.Route.TargetAuthorityOwnerGeneration,
                submittedPush.Actor.ExpectedAuthorityOwnerGeneration
            );
            Assert.Equal(
                appliedRoute.Session.BindingGeneration,
                submittedPush.ExpectedBindingGeneration
            );
            var delivery = await Task.WhenAny(stream.FirstWrite.Task, sourceFailure.Task)
                .WaitAsync(TimeSpan.FromSeconds(1));
            if (ReferenceEquals(delivery, sourceFailure.Task))
                throw await sourceFailure.Task;
            Assert.Equal(1, stream.WriteCount);
            await WaitUntilAsync(
                () =>
                    source.Runtime.TryGetSessionActorBinding(actorId, session, out var binding)
                    && binding.AppliedCanonicalRelocationRoute is not null,
                TimeSpan.FromSeconds(2)
            );
            Assert.True(
                source.Runtime.TryGetSessionActorBinding(actorId, session, out var routedBinding)
            );
            Assert.NotNull(routedBinding.AppliedCanonicalRelocationRoute);
            Assert.Equal(targetProtocolErrorsBeforeJoin, targetMonitor.Status().ProtocolErrors);
        }
        finally
        {
            trace.ReleaseSourceLeave.TrySetResult();
        }
    }

    [Fact]
    public async Task PendingRelocationReplyIsNotScannedDuringNormalTargetActivation()
    {
        var trace = new RelocationBehaviorTrace();
        trace.ReleaseSourceLeave.SetResult();
        trace.ReleaseTargetLifecycle.SetResult();
        var transport = new CanonicalRelocationTransportProbe(trace);
        transport.ReleasePrepareCall.TrySetResult();
        transport.ReleaseCutoverSend.TrySetResult();
        var locationStore = new RecordingLocationStore(
            new ZLinkInMemoryProviderLocationStore(),
            trace
        );
        var actorId = $"behavior-actor-{Guid.NewGuid():N}";
        var targetSpotId = $"behavior-spot-{Guid.NewGuid():N}";
        trace.ActorId = actorId;

        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            locationStore,
            registerTargetSpot: false,
            canonicalTransportProbe: transport
        );
        var actorManager = source.Services.GetRequiredService<IZLinkActorManager>();
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await actorManager
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Timeout(TimeSpan.FromSeconds(10))
                .Async()
        );
        trace.SourceObjectGeneration = created.Actor.ObjectGeneration;
        trace.SourceNodeRid = created.Actor.NodeRid;
        await locationStore.ObserveActorAuthorityAsync(actorId);

        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            locationStore,
            registerTargetSpot: true,
            canonicalTransportProbe: transport
        );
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

        var spot = await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(targetSpotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Request(ZLinkMessage.Empty)
            .Timeout(TimeSpan.FromSeconds(10))
            .Async();
        Assert.Equal(target.LocalNodeRid, spot.Spot.NodeRid);
        trace.TargetNodeRid = target.LocalNodeRid;

        var sourceMesh = source.Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName);
        var requester = ((ProbedBackendSpotNode)(object)sourceMesh.Node).NativeNode;
        var fence = sourceMesh.LocalSessionOwner!.Value;
        var operation = new TaskCompletionSource<MeshOperationId>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var caller = requester.RunDeadlineRequestAsync<string>(
            TimeSpan.FromSeconds(15),
            CancellationToken.None,
            result =>
            {
                try
                {
                    return System.Text.Encoding.UTF8.GetString(
                        Assert.Single(result.Parts).AsReadOnlySpan()
                    );
                }
                finally
                {
                    ZLinkMessageParts.DisposeAll(result.Parts);
                }
            },
            (pending, _) =>
            {
                operation.SetResult(pending.OperationId);
                return Task.CompletedTask;
            },
            kind: MeshOperationKind.ActorRequest
        );
        var operationId = await operation.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var acceptedOperation = requester.AllocateOperationId();
        var acceptedKey = new TaskCompletionSource<ZLinkStoreKey>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        locationStore.AfterActorAuthorityWriteAsync = async (snapshot, store, token) =>
        {
            if (
                acceptedKey.Task.IsCompleted
                || snapshot.Relocation is not { Phase: Pb.RelocationPhase.Committed } committed
            )
                return;

            var targetFence = target
                .Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
                .LocalSessionOwner!.Value;
            var relay = new ZLinkServiceWireCodec.ReplyRelayRecord(
                operationId,
                operationId.Low,
                transport.CapturedPrepare.RelocationId,
                transport.CapturedPrepare.TargetAttemptGeneration,
                new(
                    targetFence.OwnerId,
                    targetFence.LeaseGeneration,
                    targetFence.NodeRid,
                    targetFence.NodeGeneration,
                    snapshot.StoreVersion
                ),
                1,
                1,
                (uint)RequestResult.Ok,
                Pb.FrameworkErrorCode.Unspecified
            );
            var rawPayload = ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload([
                (ReadOnlyMemory<byte>)"stored reply"u8.ToArray(),
            ]);
            var reply = ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload([
                ZLinkServiceWireCodec.EncodeReplyRelay(relay, rawPayload.Length),
                rawPayload,
            ]);
            var pending = new ZLinkRelocationReplyRow(
                committed.RelocationId,
                new(snapshot.OwnerId, snapshot.OwnerLeaseGeneration),
                new(
                    ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId).Value,
                    $"{operationId.High:x16}{operationId.Low:x16}",
                    operationId.Low,
                    Convert.ToBase64String(reply),
                    new(
                        fence.OwnerId,
                        fence.LeaseGeneration,
                        fence.NodeRid.ToHex(),
                        fence.NodeGeneration
                    )
                )
            );
            var accepted = pending with
            {
                Entry = pending.Entry with
                {
                    OperationId = $"{acceptedOperation.High:x16}{acceptedOperation.Low:x16}",
                    ReplyRouteId = acceptedOperation.Low,
                    Delivery = ZLinkRelocationCompletionDelivery.Accepted,
                    Reply = "",
                },
            };
            Assert.IsType<ZLinkStoreWriteResult.Applied>(
                await store.WriteAsync(
                    new(
                        [
                            new ZLinkStoreCondition.Missing(pending.Key),
                            new ZLinkStoreCondition.Missing(accepted.Key),
                        ],
                        [
                            new ZLinkStoreMutation.Put(
                                pending.Key,
                                pending.Encode(),
                                TimeSpan.FromHours(24)
                            ),
                            new ZLinkStoreMutation.Put(
                                accepted.Key,
                                accepted.Encode(),
                                TimeSpan.FromHours(24)
                            ),
                        ]
                    ),
                    token
                )
            );
            acceptedKey.SetResult(accepted.Key);
        };
        var replyAtActivation = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        trace.OnTargetJoined = _ =>
        {
            replyAtActivation.SetResult(caller.IsCompletedSuccessfully);
            return ValueTask.CompletedTask;
        };

        trace.ReleaseJoinHandler.SetResult();
        await source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new BeginBehaviorJoin(targetSpotId))
            .Timeout(TimeSpan.FromSeconds(15))
            .Async<BehaviorAck>();

        Assert.False(await replyAtActivation.Task.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.False(caller.IsCompletedSuccessfully);
        Assert.Equal(0, Volatile.Read(ref locationStore.RelocationReplyScanCount));
        var stored = Assert.IsType<ZLinkStoreReadResult.Found>(
            await locationStore.ReadAsync(await acceptedKey.Task)
        );
        Assert.Equal(
            ZLinkRelocationCompletionDelivery.Accepted,
            ZLinkRelocationReplyRow
                .Decode(await acceptedKey.Task, stored.Value.Bytes)
                .Entry.Delivery
        );
        Assert.Empty(trace.DeliveredMarkers);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RoutedActorJoinRelocationNormalization(bool failFirstNormalization)
    {
        using var flowListener = Environment.GetEnvironmentVariable(
            RelocationBehaviorHost.FlowPathEnvironmentVariable
        )
            is { } flowPath
            ? new TestHostMessageFlowListener(flowPath)
            : null;
        var trace = new RelocationBehaviorTrace();
        trace.ReleaseSourceLeave.SetResult();
        trace.ReleaseTargetLifecycle.SetResult();
        var transport = new CanonicalRelocationTransportProbe(trace, holdTargetReady: true);
        transport.ReleaseTargetReadySend.SetResult();
        transport.ReleasePrepareCall.TrySetResult();
        transport.ReleaseCutoverSend.TrySetResult();
        var locationStore = new RecordingLocationStore(
            new ZLinkInMemoryProviderLocationStore(),
            trace
        );
        var normalizationFailed = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var actualFailure = new ArgumentException("Controlled steady normalization failure.");
        var normalizationAttempts = 0;
        var secondNormalization = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        locationStore.BeforeTargetCompletedWriteAsync = () =>
        {
            if (Interlocked.Increment(ref normalizationAttempts) == 1)
                throw actualFailure;
            secondNormalization.TrySetResult();
            return ValueTask.CompletedTask;
        };
        var actorId = $"behavior-actor-{Guid.NewGuid():N}";
        var targetSpotId = $"behavior-spot-{Guid.NewGuid():N}";
        trace.ActorId = actorId;

        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            locationStore,
            registerTargetSpot: false,
            canonicalTransportProbe: transport
        );
        var actorManager = source.Services.GetRequiredService<IZLinkActorManager>();
        await WaitUntilAsync(() => source.Runtime.IsOwnerAdmissionOpen);
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await actorManager
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Timeout(TimeSpan.FromSeconds(10))
                .Async()
        );
        trace.SourceObjectGeneration = created.Actor.ObjectGeneration;
        trace.SourceNodeRid = created.Actor.NodeRid;
        await locationStore.ObserveActorAuthorityAsync(actorId);

        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            locationStore,
            registerTargetSpot: true,
            canonicalTransportProbe: transport
        );
        var relocation = target.Runtime.StandaloneActorRelocationRuntime;
        target.Runtime.ErrorSink.UnhandledCallbackException += failure =>
        {
            if (ReferenceEquals(failure, actualFailure))
                normalizationFailed.TrySetResult();
        };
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

        var spot = await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(targetSpotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Request(ZLinkMessage.Empty)
            .Timeout(TimeSpan.FromSeconds(10))
            .Async();
        Assert.Equal(target.LocalNodeRid, spot.Spot.NodeRid);
        trace.TargetNodeRid = target.LocalNodeRid;

        var observedJoinPublication = new TaskCompletionSource<ZLinkAuthorityReadResult>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var authorityStore = new ZLinkProviderLocationRepository(locationStore);
        var actorKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
        trace.OnPublicJoinCompleted = async _ =>
            observedJoinPublication.SetResult(await authorityStore.ReadAuthorityAsync(actorKey));

        var client = source.Services.GetRequiredService<IZLinkActorClient>();
        var join = client
            .RequestToActor(actorId, new BeginBehaviorJoin(targetSpotId))
            .Timeout(TimeSpan.FromSeconds(15))
            .Async<BehaviorAck>()
            .AsTask();
        await trace.WaitAsync("relocationRequested");

        var saved = failFirstNormalization
            ? client
                .RequestToActor(actorId, new BehaviorWork("saved"))
                .Timeout(TimeSpan.FromSeconds(15))
                .Async<BehaviorAck>()
                .AsTask()
            : null;
        trace.ReleaseJoinHandler.SetResult();
        await join.WaitAsync(TimeSpan.FromSeconds(15));

        var failurePath = await Task.WhenAny(
                normalizationFailed.Task,
                transport.TargetCutoverFailure.Task
            )
            .WaitAsync(TimeSpan.FromSeconds(5));
        if (failurePath == transport.TargetCutoverFailure.Task)
        {
            var failure = await transport.TargetCutoverFailure.Task;
            if (failure is null)
                await normalizationFailed.Task.WaitAsync(TimeSpan.FromSeconds(5));
            else
                Assert.Same(actualFailure, failure);
        }
        if (saved is null)
        {
            var stage = Assert.Single(relocation._targetAttempts.Values).Stage!;
            Assert.Empty(stage.AcceptedFrames);
            await relocation.ReconcilePublishedTargetAsync(stage.Prepare, CancellationToken.None);
            var callback = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await observedJoinPublication.Task.WaitAsync(TimeSpan.FromSeconds(5))
            );
            await secondNormalization.Task.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(2, Volatile.Read(ref normalizationAttempts));
            // Spec 03-spot-actor/05-spot-actor-membership §4.2 step 7: with no
            // accepted requests, steady normalization finishes before Accepted.
            Assert.Null(callback.Snapshot.Relocation);
            await WaitForSteadyActorAuthorityAsync(locationStore, actorId);
            await WaitForRecordedActorAuthorityAsync(target.Runtime, authorityStore, actorId);
            Assert.Single(trace.JoinCompletions);
            return;
        }

        var observed = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await observedJoinPublication.Task.WaitAsync(TimeSpan.FromSeconds(5))
        );
        Assert.NotNull(observed.Snapshot.Relocation);
        await relocation.ReconcilePublishedTargetAsync(
            transport.CapturedPrepare,
            CancellationToken.None
        );
        await secondNormalization.Task;
        Assert.Equal(2, Volatile.Read(ref normalizationAttempts));
        await saved.WaitAsync(TimeSpan.FromSeconds(15));
        await WaitForSteadyActorAuthorityAsync(locationStore, actorId);
        await WaitForRecordedActorAuthorityAsync(target.Runtime, authorityStore, actorId);
        Assert.Single(trace.JoinCompletions);
        Assert.Equal(["saved"], trace.DeliveredMarkers);
    }

    [Fact]
    public Task ActorJoin_runtime_preserves_observable_order_and_exact_callback_counts() =>
        VerifyActorJoinOrderAsync(leaveFails: false);

    [Fact]
    public Task ActorJoin_runtime_reports_a_single_old_membership_callback_failure() =>
        VerifyActorJoinOrderAsync(leaveFails: true);

    private async Task VerifyActorJoinOrderAsync(bool leaveFails)
    {
        using var flowListener = Environment.GetEnvironmentVariable(
            RelocationBehaviorHost.FlowPathEnvironmentVariable
        )
            is { } flowPath
            ? new TestHostMessageFlowListener(flowPath)
            : null;
        using var fixture = LoadBehaviorFixture();
        Assert.Equal(
            "zlink.framework.relocation-behavior",
            fixture.RootElement.GetProperty("fixture").GetString()
        );

        var trace = new RelocationBehaviorTrace();
        //  A pass-through probe: every gate is released up front, so the
        //  runtime is unmodified — it only records the one-way OnLeaveActor
        //  submission the fixture's "sourceMembershipLeaveSubmitted" event
        //  stands for.
        var transport = new CanonicalRelocationTransportProbe(trace)
        {
            DuplicateSourceLeave = leaveFails,
        };
        transport.ReleasePrepareCall.TrySetResult();
        transport.ReleaseCutoverSend.TrySetResult();
        var locationStore = new RecordingLocationStore(
            new ZLinkInMemoryProviderLocationStore(),
            trace
        );
        var actorId = $"behavior-actor-{Guid.NewGuid():N}";
        var targetSpotId = $"behavior-spot-{Guid.NewGuid():N}";
        trace.ActorId = actorId;

        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            locationStore,
            registerTargetSpot: false,
            canonicalTransportProbe: transport
        );
        var leaveFailure = new InvalidOperationException("source leave failed");
        var diagnosedLeave = new TaskCompletionSource<Exception>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var leaveFailureCount = 0;
        source.Runtime.ErrorSink.UnhandledCallbackException += failure =>
        {
            if (ReferenceEquals(failure.GetBaseException(), leaveFailure))
            {
                Interlocked.Increment(ref leaveFailureCount);
                diagnosedLeave.TrySetResult(failure);
            }
        };
        var actorManager = source.Services.GetRequiredService<IZLinkActorManager>();
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await actorManager
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Timeout(TimeSpan.FromSeconds(10))
                .Async()
        );
        if (leaveFails)
        {
            transport.BeforeSourceLeaveSubmission = async _ =>
            {
                var retired = source.Runtime.GetOrCreateActorState(actorId);
                await WaitUntilAsync(() => retired.Actor is null && retired.Context is null);
                Assert.Throws<InvalidOperationException>(() => retired.HandlerInstances);
                trace.ObserveSourceLeave = (actor, _) =>
                {
                    Assert.Null(retired.Actor);
                    Assert.Null(retired.Context);
                    Assert.Equal(actorId, actor.ActorId);
                    Assert.Equal(actorId, actor.Context.ActorId);
                    return ValueTask.CompletedTask;
                };
                Assert.DoesNotContain("publicJoinCompleted", trace.Events);
            };
        }
        trace.SourceObjectGeneration = created.Actor.ObjectGeneration;
        trace.SourceNodeRid = created.Actor.NodeRid;
        await locationStore.ObserveActorAuthorityAsync(actorId);

        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            locationStore,
            registerTargetSpot: true,
            canonicalTransportProbe: transport
        );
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

        var spot = await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(targetSpotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Request(ZLinkMessage.Empty)
            .Timeout(TimeSpan.FromSeconds(10))
            .Async();
        Assert.Equal(target.LocalNodeRid, spot.Spot.NodeRid);
        trace.TargetNodeRid = target.LocalNodeRid;

        var observedJoinPublication = new TaskCompletionSource<ZLinkAuthorityReadResult>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var authorityStore = new ZLinkProviderLocationRepository(locationStore);
        var actorKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
        trace.OnPublicJoinCompleted = async _ =>
            observedJoinPublication.SetResult(await authorityStore.ReadAuthorityAsync(actorKey));

        var client = source.Services.GetRequiredService<IZLinkActorClient>();
        var join = client
            .RequestToActor(actorId, new BeginBehaviorJoin(targetSpotId))
            .Timeout(TimeSpan.FromSeconds(15))
            .Async<BehaviorAck>()
            .AsTask();
        await trace.WaitAsync("relocationRequested");

        var saved = client
            .RequestToActor(actorId, new BehaviorWork("saved"))
            .Timeout(TimeSpan.FromSeconds(15))
            .Async<BehaviorAck>()
            .AsTask();
        Assert.True(source.Runtime.TryGetActorState(actorId, out var sourceState));
        await WaitUntilAsync(() =>
            sourceState.Handoff._lane.RunAsync(() => sourceState.Handoff._frames.Count != 0)
        );
        Assert.False(saved.IsCompleted);
        trace.ReleaseJoinHandler.TrySetResult();
        _ = await join.WaitAsync(TimeSpan.FromSeconds(15));

        await trace.WaitAsync("targetLifecycleStarted");
        var temporary = client
            .RequestToActor(actorId, new BehaviorWork("temporary"))
            .Timeout(TimeSpan.FromSeconds(15))
            .Async<BehaviorAck>()
            .AsTask();
        try
        {
            await Task.Delay(50);
            Assert.DoesNotContain(
                trace.Events,
                value =>
                    value
                        is "sourceMembershipLeaveSubmitted"
                            or "publicJoinCompleted"
                            or "savedWorkAdmitted"
                            or "temporaryWorkAdmitted"
            );

            trace.ReleaseTargetLifecycle.TrySetResult();
            await trace.WaitAsync("sourceMembershipLeaveSubmitted");
            try
            {
                await trace.WaitAsync("publicJoinCompleted");
                var committed = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                    await observedJoinPublication.Task.WaitAsync(TimeSpan.FromSeconds(5))
                );
                Assert.NotNull(committed.Snapshot.Relocation);
                var relocationId = committed.Snapshot.Relocation!.RelocationId;
                _ = await saved.WaitAsync(TimeSpan.FromSeconds(15));
                var acceptedRow = Assert.Single(
                    await RelocationCompletionStoreTests.ReadStoredReplyRowsAsync(
                        locationStore,
                        relocationId,
                        default
                    )
                );
                Assert.True(
                    acceptedRow.Entry.Delivery
                        is ZLinkRelocationCompletionDelivery.Pending
                            or ZLinkRelocationCompletionDelivery.TerminalReceived
                );
                Assert.False(trace.ReleaseSourceLeave.Task.IsCompleted);
                _ = await temporary.WaitAsync(TimeSpan.FromSeconds(15));
                await WaitForSteadyActorAuthorityAsync(locationStore, actorId);
                await trace.WaitForTargetAuthorityAsync();
                Assert.Equal(1, trace.TargetLifecycleAttemptCount);
                Assert.False(trace.ReleaseSourceLeave.Task.IsCompleted);

                var direct = await client
                    .RequestToActor(actorId, new BehaviorWork("direct"))
                    .Timeout(TimeSpan.FromSeconds(15))
                    .Async<BehaviorAck>();
                Assert.Equal("direct", direct.Marker);
                await trace.WaitAsync("sourceMembershipLeaveStarted");
                var retired = source.Runtime.GetOrCreateActorState(actorId);
                await WaitUntilAsync(() => !retired.Handoff.IsSourceMigrationInProgress);
                Assert.Null(retired.Actor);
                Assert.Null(retired.Context);
                Assert.False(trace.ReleaseSourceLeave.Task.IsCompleted);
            }
            finally
            {
                if (leaveFails)
                    trace.ReleaseSourceLeave.TrySetException(leaveFailure);
                else
                    trace.ReleaseSourceLeave.TrySetResult();
            }

            if (leaveFails)
            {
                var diagnosed = await diagnosedLeave.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Same(leaveFailure, diagnosed.GetBaseException());
                Assert.Equal(1, Volatile.Read(ref leaveFailureCount));
            }

            await WaitUntilAsync(async () =>
            {
                var current = await actorManager.FindAsync(actorId);
                return current is { } actor && actor.NodeRid == target.LocalNodeRid;
            });

            Assert.Equal(["saved", "temporary", "direct"], trace.DeliveredMarkers);
            Assert.Equal(
                1,
                trace.Events.Count(static value => value == "sourceMembershipLeaveStarted")
            );
            Assert.Equal(trace.SourceObjectGeneration, trace.TargetObjectGeneration);
            Assert.True(trace.TargetOwnerGeneration > trace.SourceOwnerGeneration);
            await target
                .Runtime.WaitForAcceptedActorHandoffsAsync(CancellationToken.None)
                .WaitAsync(TimeSpan.FromSeconds(5));
            var settled = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await authorityStore.ReadAuthorityAsync(actorKey)
            );
            Assert.Null(settled.Snapshot.Relocation);
            var completedRelocation =
                (await observedJoinPublication.Task) as ZLinkAuthorityReadResult.Found;
            var completedId = completedRelocation!.Snapshot.Relocation!.RelocationId;
            await WaitUntilAsync(async () =>
                Assert
                    .Single(
                        await RelocationCompletionStoreTests.ReadStoredReplyRowsAsync(
                            locationStore,
                            completedId,
                            default
                        )
                    )
                    .Entry.Delivery
                    is ZLinkRelocationCompletionDelivery.TerminalReceived
                        or ZLinkRelocationCompletionDelivery.AlreadyTerminal
            );
            AssertObservedBehavior(fixture.RootElement, trace.Events);
            var retiredSource = source.Runtime.GetOrCreateActorState(actorId);
            await WaitUntilAsync(() => !retiredSource.Handoff.IsSourceMigrationInProgress);
            Assert.Null(retiredSource.Actor);
            Assert.Null(retiredSource.Context);
            Assert.Null(retiredSource.Activation);
            Assert.False(retiredSource.Handoff.IsSourceMigrationInProgress);
        }
        finally
        {
            trace.ReleaseTargetLifecycle.TrySetResult();
            trace.ReleaseSourceLeave.TrySetResult();
        }
    }

    [Fact]
    public async Task CapturedActorRequestCanDeferAnotherCrossNodeJoin()
    {
        var timeout = TimeSpan.FromSeconds(15);
        var releaseCapture = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var trace = new RelocationBehaviorTrace
        {
            SourceActorCaptureGate = releaseCapture.Task,
            CaptureNodes = ["source", "target"],
            RestoreNodes = ["target", "destination"],
        };
        using var backlog = new SpotWideMemberSealCaptureTests.HandoffBacklogLoggerProvider();
        trace.ReleaseJoinHandler.TrySetResult();
        trace.ReleaseTargetLifecycle.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();
        var locations = new RecordingLocationStore(new ZLinkInMemoryProviderLocationStore(), trace);
        var actorId = $"round-trip-actor-{Guid.NewGuid():N}";
        var targetSpotId = $"round-trip-target-{Guid.NewGuid():N}";
        var returnSpotId = $"round-trip-return-{Guid.NewGuid():N}";
        const string returnSpotType = "round-trip-return";

        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            locations,
            registerTargetSpot: false,
            configureServices: services =>
                services.AddLogging(logging => logging.AddProvider(backlog))
        );
        var actors = source.Services.GetRequiredService<IZLinkActorManager>();
        Assert.IsType<ZLinkActorCreateResult.Created>(
            await actors
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Timeout(timeout)
                .Async()
        );
        var spots = source.Services.GetRequiredService<IZLinkSpotManager>();
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            locations,
            registerTargetSpot: true
        );
        var targetSpot = await spots
            .GetOrCreate(targetSpotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Request(ZLinkMessage.Empty)
            .Timeout(timeout)
            .Async();
        Assert.Equal(target.LocalNodeRid, targetSpot.Spot.NodeRid);

        await using var destination = await RelocationBehaviorHost.StartAsync(
            "destination",
            trace,
            locations,
            registerTargetSpot: true,
            spotType: returnSpotType
        );
        var returnSpot = await spots
            .GetOrCreate(returnSpotId, returnSpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Request(ZLinkMessage.Empty)
            .Timeout(timeout)
            .Async();
        Assert.Equal(destination.LocalNodeRid, returnSpot.Spot.NodeRid);

        var authority = new ZLinkProviderLocationRepository(locations);
        var actorKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
        var firstPublication = new TaskCompletionSource<Guid>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        trace.OnPublicJoinCompleted = async _ =>
        {
            if (firstPublication.Task.IsCompleted)
                return;
            var found = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await authority.ReadAuthorityAsync(actorKey)
            );
            firstPublication.SetResult(found.Snapshot.Relocation!.RelocationId);
        };

        trace.OnTargetWork = (actor, request) =>
        {
            Assert.Equal("saved", request.Marker);
            actor
                .Context.JoinSpot(returnSpotId, new BeginBehaviorJoin(returnSpotId))
                .Timeout(timeout)
                .Defer();
        };
        var client = source.Services.GetRequiredService<IZLinkActorClient>();
        var move = client
            .RequestToActor(actorId, new BeginBehaviorJoin(targetSpotId))
            .Timeout(timeout)
            .Async<BehaviorAck>()
            .AsTask();
        Task<BehaviorAck> captured;
        try
        {
            await trace.WaitAsync("sourceStateCapturing");
            captured = client
                .RequestToActor(actorId, new BehaviorWork("saved"))
                .Timeout(timeout)
                .Async<BehaviorAck>()
                .AsTask();
            await backlog.WaitForBacklogAsync(actorId).WaitAsync(timeout);
            Assert.False(captured.IsCompleted);
        }
        finally
        {
            releaseCapture.TrySetResult();
        }

        _ = await move.WaitAsync(timeout);
        Assert.Equal("saved", (await captured.WaitAsync(timeout)).Marker);
        await WaitUntilAsync(() => trace.JoinCompletions.Count >= 2);
        var secondJoin = trace.JoinCompletions.ToArray()[1];
        Assert.True(
            secondJoin.Completion is ZLinkActorJoinCompletion.Accepted,
            secondJoin.Completion.ToString()
        );
        Assert.Equal("destination", secondJoin.Item1);
        var actor = await actors.FindAsync(actorId);
        Assert.Equal(destination.LocalNodeRid, actor?.NodeRid);
        var relocationId = await firstPublication.Task.WaitAsync(timeout);
        Assert.Single(
            await RelocationCompletionStoreTests.ReadStoredReplyRowsAsync(
                locations,
                relocationId,
                default
            )
        );
        Assert.Single(trace.DeliveredMarkers, marker => marker == "saved");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Committed_join_source_cleanup_observes_shutdown_but_not_join_expiry(
        bool shutdown
    )
    {
        var actorId = $"cleanup-actor-{Guid.NewGuid():N}";
        var spotId = $"cleanup-spot-{Guid.NewGuid():N}";
        var trace = new RelocationBehaviorTrace { ActorId = actorId };
        trace.ReleaseJoinHandler.SetResult();
        trace.ReleaseTargetLifecycle.SetResult();
        trace.ReleaseSourceLeave.SetResult();
        var clock = new JoinCleanupClock();
        var store = new RecordingLocationStore(new ZLinkInMemoryProviderLocationStore(), trace);
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            registerTargetSpot: false,
            timeProvider: clock,
            locationTimeProvider: TimeProvider.System
        );
        var failures = new ConcurrentQueue<Exception>();
        source.Runtime.ErrorSink.UnhandledCallbackException += failures.Enqueue;
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Async()
        );
        trace.SourceNodeRid = source.LocalNodeRid;
        trace.SourceObjectGeneration = created.Actor.ObjectGeneration;
        await store.ObserveActorAuthorityAsync(actorId);
        var state = source.Runtime.GetOrCreateActorState(actorId);
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            registerTargetSpot: true
        );
        trace.TargetNodeRid = target.LocalNodeRid;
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
        var spot = await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(spotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Request(ZLinkMessage.Empty)
            .Async();
        Assert.Equal(target.LocalNodeRid, spot.Spot.NodeRid);

        // CompleteSource publishes synchronously before the Joiner schedules cleanup.
        var timeout = TimeSpan.FromSeconds(15);
        using var listener = new System.Diagnostics.Metrics.MeterListener();
        listener.InstrumentPublished = (instrument, observer) =>
        {
            if (
                instrument.Meter.Name == Zlink.Framework.Runtime.Diagnostics.ZLinkMeters.Framework
                && instrument.Name == "zlink.relocation.completed"
            )
                observer.EnableMeasurementEvents(instrument);
        };
        var deadlineAdvanced = 0;
        listener.SetMeasurementEventCallback<long>(
            (_, _, _, _) =>
            {
                if (!shutdown && Interlocked.Exchange(ref deadlineAdvanced, 1) == 0)
                    clock.Advance(timeout + TimeSpan.FromTicks(1));
            }
        );
        listener.Start();

        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
        var meta = ZLinkProviderLocationRepository.AuthorityMetaKey(key);
        // The source submits a versioned delete. The newer target row must survive.
        var cleanup = new TaskCompletionSource<CancellationToken>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var canceled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        store.BeforeDeleteAsync = async (deleted, token) =>
        {
            if (deleted != meta || !cleanup.TrySetResult(token) || !shutdown)
                return;
            using var registration = token.Register(() => canceled.TrySetResult());
            await canceled.Task.WaitAsync(timeout);
            token.ThrowIfCancellationRequested();
        };

        await source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new BeginBehaviorJoin(spotId, timeout))
            .Async<BehaviorAck>();
        var cleanupToken = await cleanup.Task.WaitAsync(timeout);
        if (!shutdown)
            Assert.Equal(1, Volatile.Read(ref deadlineAdvanced));
        Assert.False(cleanupToken.IsCancellationRequested);
        await trace.WaitAsync("publicJoinCompleted");
        var completion = Assert.Single(trace.JoinCompletions);
        Assert.IsType<ZLinkActorJoinCompletion.Accepted>(completion.Completion);
        if (shutdown)
        {
            source.Runtime.Registration.Locations.ShutdownDeadline.Cancel();
            await canceled.Task.WaitAsync(timeout);
            Assert.True(cleanupToken.IsCancellationRequested);
        }
        await WaitUntilAsync(() =>
            state.Actor is null && !state.Handoff.IsSourceMigrationInProgress
        );
        Assert.Equal(0, source.Runtime.GetDrainRemainderCounts().Actors);
        await WaitForSteadyActorAuthorityAsync(store, actorId);
        var owner = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await new ZLinkProviderLocationRepository(store).ReadAuthorityAsync(key)
        );
        Assert.True(
            ZLinkActorAuthorityPayloadCodec.TryDecode(owner.Snapshot.Payload.Span, out var row)
        );
        Assert.Equal(target.LocalNodeRid, row.NodeRid);
        Assert.Equal(trace.SourceObjectGeneration, owner.Snapshot.ObjectGeneration);
        Assert.True(owner.Snapshot.AuthorityOwnerGeneration > trace.SourceOwnerGeneration);
        Assert.Empty(failures);
    }

    private sealed class JoinCleanupClock : TimeProvider
    {
        private long _offset;

        public override long GetTimestamp() => base.GetTimestamp() + Volatile.Read(ref _offset);

        internal void Advance(TimeSpan delta) =>
            Interlocked.Add(ref _offset, (long)(delta.TotalSeconds * TimestampFrequency));
    }

    [Fact]
    public async Task ActorJoin_repeated_moves_release_source_instances_and_membership_obligations()
    {
        const int iterations = 20;
        var trace = new RelocationBehaviorTrace();
        trace.ReleaseJoinHandler.TrySetResult();
        trace.ReleaseTargetLifecycle.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();
        var locationStore = new RecordingLocationStore(
            new ZLinkInMemoryProviderLocationStore(),
            trace
        );
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            locationStore,
            registerTargetSpot: false
        );
        var actorManager = source.Services.GetRequiredService<IZLinkActorManager>();
        var actorIds = new string[iterations];
        // Create the workload before the target joins placement discovery,
        // exactly as in the single-Actor ordering regression.
        for (var iteration = 0; iteration < iterations; iteration++)
        {
            var actorId = actorIds[iteration] = $"cleanup-actor-{Guid.NewGuid():N}";
            var created = Assert.IsType<ZLinkActorCreateResult.Created>(
                await actorManager
                    .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                    .InMesh(RelocationBehaviorHost.MeshName)
                    .Request(new BehaviorCreate(iteration))
                    .Timeout(TimeSpan.FromSeconds(10))
                    .Async()
            );
            Assert.Equal(source.LocalNodeRid, created.Actor.NodeRid);
        }
        Assert.Equal(iterations, source.Runtime.GetDrainRemainderCounts().Actors);
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            locationStore,
            registerTargetSpot: true
        );
        trace.SourceNodeRid = source.LocalNodeRid;
        trace.TargetNodeRid = target.LocalNodeRid;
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
        var targetSpotId = $"cleanup-spot-{Guid.NewGuid():N}";
        var spot = await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(targetSpotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Request(ZLinkMessage.Empty)
            .Timeout(TimeSpan.FromSeconds(10))
            .Async();
        Assert.Equal(target.LocalNodeRid, spot.Spot.NodeRid);
        var client = source.Services.GetRequiredService<IZLinkActorClient>();

        for (var iteration = 0; iteration < iterations; iteration++)
        {
            var actorId = actorIds[iteration];
            trace.ActorId = actorId;
            var sourceState = source.Runtime.GetOrCreateActorState(actorId);
            _ = await client
                .RequestToActor(actorId, new BeginBehaviorJoin(targetSpotId))
                .Timeout(TimeSpan.FromSeconds(15))
                .Async<BehaviorAck>();
            await WaitUntilAsync(() => sourceState.Actor is null);
            _ = await client
                .RequestToActor(actorId, new BehaviorWork("direct"))
                .Timeout(TimeSpan.FromSeconds(15))
                .Async<BehaviorAck>();

            // Keep both runtimes alive for all iterations. The source may
            // retain its routing tombstone, but no application activation or
            // pending source membership obligation may accumulate with it.
            Assert.Null(sourceState.Context);
            Assert.Null(sourceState.Activation);
            Assert.False(sourceState.IsConfigured);
            Assert.False(sourceState.Handoff.IsSourceMigrationInProgress);
            Assert.Equal(
                iterations - iteration - 1,
                source.Runtime.GetDrainRemainderCounts().Actors
            );
            Assert.Equal(iteration + 1, target.Runtime.GetDrainRemainderCounts().Actors);
            await WaitUntilAsync(() =>
                trace.Events.Count(value => value == "sourceMembershipLeaveStarted")
                >= iteration + 1
            );
            Assert.Equal(
                iteration + 1,
                trace.Events.Count(value => value == "sourceMembershipLeaveStarted")
            );
            Assert.Equal(
                0,
                await source.Runtime._actorSessionManager._actorSessions.CountSourceMembershipNoticesAsync()
            );
        }
        Assert.Equal(iterations, trace.Events.Count(value => value == "publicJoinCompleted"));
    }

    [Fact]
    public async Task Actor_host_drain_retries_after_transient_target_submit_failure()
    {
        var trace = new RelocationBehaviorTrace();
        trace.ReleaseJoinHandler.TrySetResult();
        trace.ReleaseTargetLifecycle.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();
        var store = new RecordingLocationStore(new ZLinkInMemoryProviderLocationStore(), trace);
        var submitCount = 0;
        var probe = new CanonicalRelocationTransportProbe(trace)
        {
            BeforePrepare = () =>
            {
                if (Interlocked.Increment(ref submitCount) == 1)
                    throw new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotConnected);
            },
        };
        probe.ReleasePrepareCall.TrySetResult();
        probe.ReleaseCutoverSend.TrySetResult();
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            registerTargetSpot: false,
            canonicalTransportProbe: probe
        );
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate($"retry-actor-{Guid.NewGuid():N}", RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(0))
                .Timeout(TimeSpan.FromSeconds(10))
                .Async()
        );
        Assert.Equal(source.LocalNodeRid, created.Actor.NodeRid);
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            registerTargetSpot: true
        );
        await WaitForRelocationPeerPairAsync(source, target);

        var relocation = source
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    Deadline = TimeSpan.FromSeconds(10),
                }
            )
            .AsTask();
        var result = await relocation.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, result.Outcome);
        Assert.Equal(2, Volatile.Read(ref submitCount));
    }

    private static void AssertObservedBehavior(JsonElement fixture, IReadOnlyList<string> events)
    {
        string[] observedRequired =
        [
            "relocationRequested",
            "sourceStateCaptured",
            "targetStateRestored",
            "targetLifecycleCompleted",
            "sourceMembershipLeaveSubmitted",
            "publicJoinCompleted",
            "savedWorkAdmitted",
            "temporaryWorkAdmitted",
        ];
        var actorJoin = fixture
            .GetProperty("profiles")
            .EnumerateArray()
            .Single(item => item.GetProperty("name").GetString() == "actorJoin");
        var required = fixture
            .GetProperty("commonLifecycle")
            .GetProperty("requiredEvents")
            .EnumerateArray()
            .Select(static item => item.GetString()!)
            .Concat(
                actorJoin
                    .GetProperty("requiredEvents")
                    .EnumerateArray()
                    .Select(static item => item.GetString()!)
            )
            .ToArray();
        Assert.All(observedRequired, name => Assert.Contains(name, required));
        Assert.All(observedRequired, name => Assert.Equal(1, events.Count(value => value == name)));

        var order = fixture
            .GetProperty("commonLifecycle")
            .GetProperty("requiredOrder")
            .EnumerateArray()
            .Concat(actorJoin.GetProperty("additionalOrder").EnumerateArray())
            .Select(edge =>
                edge.EnumerateArray().Select(static item => item.GetString()!).ToArray()
            )
            .ToArray();
        foreach (var before in observedRequired)
        {
            foreach (var after in observedRequired)
            {
                if (!IsRequiredBefore(before, after, order))
                    continue;
                Assert.True(
                    events.IndexOf(before) < events.IndexOf(after),
                    $"Expected {before} before {after}: {string.Join(',', events)}"
                );
            }
        }

        var counts = actorJoin.GetProperty("callbackCounts");
        Assert.Equal(
            counts.GetProperty("targetMembershipJoin").GetInt32(),
            events.Count(value => value == "targetMembershipJoinCallback")
        );
        Assert.Equal(
            counts.GetProperty("sourceMembershipLeave").GetInt32(),
            events.Count(value => value == "sourceMembershipLeaveSubmitted")
        );
        var terminal = actorJoin.GetProperty("terminalEvent").GetString()!;
        Assert.Equal(1, events.Count(value => value == terminal));
    }

    private static bool IsRequiredBefore(string before, string after, IReadOnlyList<string[]> order)
    {
        if (string.Equals(before, after, StringComparison.Ordinal))
            return false;
        var pending = new Queue<string>();
        var visited = new HashSet<string>(StringComparer.Ordinal) { before };
        pending.Enqueue(before);
        while (pending.TryDequeue(out var current))
        {
            foreach (var edge in order.Where(edge => edge[0] == current))
            {
                if (edge[1] == after)
                    return true;
                if (visited.Add(edge[1]))
                    pending.Enqueue(edge[1]);
            }
        }
        return false;
    }

    private static JsonDocument LoadBehaviorFixture()
    {
        var path = Path.Combine(
            Common.FrameworkTestEnvironment.GetRepoRoot(),
            "framework",
            "runtime",
            "conformance",
            "relocation-behavior-v1.json"
        );
        return JsonDocument.Parse(File.ReadAllText(path));
    }

    private static async Task WaitUntilAsync(Func<bool> predicate, TimeSpan? timeout = null) =>
        await WaitUntilAsync(() => ValueTask.FromResult(predicate()), timeout);

    private static Task WaitForSteadyActorAuthorityAsync(IZLinkLocationStore store, string actorId)
    {
        var repository = new ZLinkProviderLocationRepository(store);
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
        return WaitUntilAsync(async () =>
            await repository.ReadAuthorityAsync(key) is ZLinkAuthorityReadResult.Found found
            && !ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(found.Snapshot, out _)
        );
    }

    private static Task InvokeActorGenerationResetAsync(
        ZLinkFrameworkRuntime runtime,
        CancellationToken cancellationToken
    )
    {
        return runtime.ResetActorRuntimeGenerationAsync(cancellationToken, null).AsTask();
    }

    private static (int Count, int Staged, int Closing) GetTargetAttemptState(
        ZLinkFrameworkRuntime runtime
    )
    {
        var owner = runtime.StandaloneActorRelocationRuntime;
        var attempts = owner._targetAttempts;
        var count = attempts.Count;
        var staged = 0;
        var closing = 0;
        foreach (var slot in attempts.Values)
        {
            if (slot.Stage is not null)
                staged++;
            if (slot._leases._closing)
                closing++;
        }
        return (count, staged, closing);
    }

    private static async Task<ZLinkServiceWireCodec.RelocationReadyRecord> RetryTargetPrepareAfterCleanupAsync(
        CanonicalRelocationTransportProbe transport,
        CancellationToken cancellationToken
    )
    {
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                return await transport
                    .RetryTargetPrepareAsync(cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (ZLinkFrameworkException exception)
                when (exception.Kind == ZLinkFrameworkErrorKind.Unavailable)
            {
                await Task.Yield();
            }
        }
    }

    private static async Task WaitUntilAsync(
        Func<ValueTask<bool>> predicate,
        TimeSpan? timeout = null,
        Func<string>? timeoutDiagnostics = null
    )
    {
        var deadlineTimeout = timeout ?? TimeSpan.FromSeconds(15);
        var deadlineStarted = Stopwatch.GetTimestamp();
        while (Stopwatch.GetElapsedTime(deadlineStarted) < deadlineTimeout)
        {
            if (await predicate())
                return;
            await Task.Delay(10);
        }
        var reached = await predicate();
        if (reached)
            return;
        Assert.True(
            reached,
            timeoutDiagnostics is null
                ? "The runtime did not reach the expected behavior state."
                : $"The runtime did not reach the expected behavior state. {timeoutDiagnostics()}"
        );
    }
}

internal sealed class RelocationBehaviorTrace
{
    internal const string OrdinarySendBatchEventPrefix = "ordinarySendBatch:";

    private readonly object _gate = new();
    private readonly List<string> _events = [];
    private readonly List<string> _deliveredMarkers = [];
    private readonly HashSet<string> _targetAuthorityVersions = [];
    private readonly ConcurrentDictionary<string, TaskCompletionSource> _signals = new(
        StringComparer.Ordinal
    );

    internal ConcurrentQueue<(
        string Node,
        ZLinkActorJoinCompletion Completion
    )> JoinCompletions { get; } = new();
    internal TaskCompletionSource SecondJoinCompletion { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    internal string? ActorId { get; set; }
    internal RoutingId SourceNodeRid { get; set; }
    internal RoutingId TargetNodeRid { get; set; }
    internal ulong SourceObjectGeneration { get; set; }
    internal ulong TargetObjectGeneration { get; private set; }
    internal ulong SourceOwnerGeneration { get; private set; }
    internal ulong TargetOwnerGeneration { get; private set; }
    internal int ActorCreateCount;
    internal int TargetLifecycleAttemptCount;
    internal int TargetAuthorityMutationCount;
    internal long TargetAuthorityMutationTimestamp;
    internal bool SendTargetLifecyclePush { get; init; }
    internal string ExpectedDeliveryNode { get; init; } = "target";
    internal bool? ExpectedJoinAccepted { get; init; } = true;
    internal IReadOnlyList<string> CaptureNodes { get; init; } = ["source"];
    internal IReadOnlyList<string> RestoreNodes { get; init; } = ["target"];
    internal Action<IZLinkSpotContext>? ConfigureTarget { get; set; }
    internal Func<IZLinkSpotContext, CancellationToken, ValueTask>? InitializeTarget { get; set; }
    internal Action<IZLinkEntrySpotContext>? ConfigureEntry { get; init; }
    internal int OrdinarySendCount;
    internal int OrdinarySendBatchSize { get; init; }
    internal Func<ValueTask>? BeforeTargetAdmissionReply { get; set; }
    internal Func<BehaviorActor, ValueTask>? OnTargetJoined { get; set; }
    internal Func<CancellationToken, ValueTask>? BeforeTargetWorkReply { get; set; }
    internal Func<ValueTask>? OnTargetClosing { get; set; }
    internal Action<Task<bool>>? OnCloseStarted { get; set; }
    internal Func<
        ZLinkSpotClosingContext,
        CancellationToken,
        ValueTask
    >? OnSpotClosing { get; set; }
    internal Func<BehaviorActor, ValueTask>? OnPublicJoinCompleted { get; set; }
    internal Action<BehaviorActor, BehaviorWork>? OnTargetWork { get; set; }
    internal Action<IZLinkActorContext>? OnActorContextCreated { get; set; }

    // The source Actor state capture and the target Actor restore wait for
    // these tasks. The source unit is sealed and holds member ingress while
    // either waits.
    internal Task SourceActorCaptureGate { get; set; } = Task.CompletedTask;
    internal Task TargetActorRestoreGate { get; set; } = Task.CompletedTask;
    internal string? PublicJoinCompletionNode { get; private set; }
    internal bool HasTargetAuthorityMutation =>
        Volatile.Read(ref TargetAuthorityMutationCount) != 0;
    internal TaskCompletionSource ReleaseJoinHandler { get; } = Signal();
    internal TaskCompletionSource ReleaseTargetLifecycle { get; } = Signal();
    internal TaskCompletionSource ReleaseSourceLeave { get; } = Signal();
    internal bool HoldShutdownSaved { get; set; }
    internal TaskCompletionSource ShutdownSavedStarted { get; } = Signal();
    internal TaskCompletionSource ReleaseShutdownSaved { get; } = Signal();
    internal Func<BehaviorActor, CancellationToken, ValueTask>? ObserveSourceLeave { get; set; }
    internal TaskCompletionSource ReleaseSealStageWork { get; } = Signal();
    private TaskCompletionSource TargetAuthorityObserved { get; } = Signal();
    private TaskCompletionSource TargetAuthorityMutationObserved { get; } = Signal();

    internal IReadOnlyList<string> Events
    {
        get
        {
            lock (_gate)
                return _events.ToArray();
        }
    }

    internal IReadOnlyList<string> DeliveredMarkers
    {
        get
        {
            lock (_gate)
                return _deliveredMarkers.ToArray();
        }
    }

    internal void Record(string name)
    {
        lock (_gate)
            _events.Add(name);
        _signals.GetOrAdd(name, static _ => Signal()).TrySetResult();
    }

    internal void RecordDelivery(string marker, string node)
    {
        Assert.Equal(ExpectedDeliveryNode, node);
        lock (_gate)
            _deliveredMarkers.Add(marker);
        Record(
            marker switch
            {
                "saved" => "savedWorkAdmitted",
                "prefix" => "prefixWorkAdmitted",
                "temporary" => "temporaryWorkAdmitted",
                "direct" => "directWorkAdmitted",
                _ => throw new InvalidOperationException($"Unknown marker '{marker}'."),
            }
        );
    }

    internal Task ObserveAsync(string name) => _signals.GetOrAdd(name, static _ => Signal()).Task;

    internal async Task WaitAsync(string name)
    {
        try
        {
            await ObserveAsync(name).WaitAsync(TimeSpan.FromSeconds(15));
        }
        catch (TimeoutException failure)
        {
            throw new TimeoutException(
                $"Timed out waiting for '{name}'. Observed: {string.Join(", ", Events)}",
                failure
            );
        }
    }

    internal async Task WaitForTargetAuthorityAsync() =>
        await TargetAuthorityObserved.Task.WaitAsync(TimeSpan.FromSeconds(15));

    internal async Task WaitForTargetAuthorityMutationAsync() =>
        await TargetAuthorityMutationObserved.Task.WaitAsync(TimeSpan.FromSeconds(15));

    internal void RecordPublicJoinCompletion(string node)
    {
        lock (_gate)
            PublicJoinCompletionNode = node;
        Record("publicJoinCompleted");
    }

    internal void ObserveActorAuthority(ZLinkAuthoritySnapshot snapshot)
    {
        ObserveReadyActorAuthority(snapshot);
        if (
            SourceOwnerGeneration == 0
            || snapshot.AuthorityOwnerGeneration <= SourceOwnerGeneration
        )
            return;
        if (
            (
                !ZLinkActorAuthorityPayloadCodec.TryDecode(snapshot.Payload.Span, out var authority)
                && !ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(
                    snapshot.Payload.Span,
                    out authority
                )
            )
            || authority.ActorId != ActorId
            || authority.NodeRid != TargetNodeRid
        )
            return;
        lock (_gate)
        {
            if (!_targetAuthorityVersions.Add(snapshot.StoreVersion))
                return;
            Interlocked.Increment(ref TargetAuthorityMutationCount);
            Interlocked.CompareExchange(
                ref TargetAuthorityMutationTimestamp,
                Stopwatch.GetTimestamp(),
                0
            );
            TargetAuthorityMutationObserved.TrySetResult();
        }
    }

    internal void ObserveReadyActorAuthority(ZLinkAuthoritySnapshot snapshot)
    {
        if (
            !ZLinkActorAuthorityPayloadCodec.TryDecode(snapshot.Payload.Span, out var authority)
            || authority.State != ZLinkActorAuthorityState.Ready
            || authority.ActorId != ActorId
        )
            return;
        if (authority.NodeRid == SourceNodeRid)
        {
            SourceOwnerGeneration = snapshot.AuthorityOwnerGeneration;
            return;
        }
        if (authority.NodeRid != TargetNodeRid)
            return;
        TargetObjectGeneration = snapshot.ObjectGeneration;
        TargetOwnerGeneration = snapshot.AuthorityOwnerGeneration;
        TargetAuthorityObserved.TrySetResult();
    }

    private static TaskCompletionSource Signal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);
}

internal sealed class RecordingLocationStore(
    IZLinkLocationStore inner,
    RelocationBehaviorTrace trace
) : IZLinkLocationStore
{
    private readonly ZLinkProviderLocationRepository _reader = new(inner);

    private const string InventoryPrefix = "zlink:v11:aggregate-inventory:";
    private readonly ConcurrentQueue<ZLinkStoreKey> _inventoryWrites = new();

    internal async Task AssertNoAggregateInventoryAsync()
    {
        var inventory = Assert.IsType<ZLinkStoreScanResult.Page>(
            await ScanAsync(new ZLinkStoreScanRequest(InventoryPrefix, null, 1))
        );
        Assert.Empty(inventory.Value.Items);
        Assert.Empty(_inventoryWrites);
    }

    internal Guid? HeldSourceAbort { get; set; }
    internal bool HoldSourcePreserve { get; set; }
    internal TaskCompletionSource SourceAbortWriteStarted { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    internal TaskCompletionSource ReleaseSourceAbortWrite { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    internal ZLinkAuthoritySnapshot? ConfirmedSourceAbort { get; private set; }
    internal ZLinkAuthoritySnapshot? CapturedSourceAbort { get; private set; }
    internal Exception? SourceAbortWriteFailure { get; set; }
    internal int SourceAbortWriteCount;
    internal CancellationToken SourceAbortWriteCancellation { get; private set; }
    internal bool HoldFirstTargetCleaning { get; set; }
    internal int RelocationReplyScanCount;
    internal Func<ValueTask>? BeforeTargetCompletedWriteAsync { get; set; }
    internal Func<
        ZLinkAuthoritySnapshot,
        IZLinkLocationStore,
        CancellationToken,
        ValueTask
    >? AfterActorAuthorityWriteAsync { get; set; }
    internal TaskCompletionSource TargetCleaningStarted { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    internal TaskCompletionSource ReleaseTargetCleaning { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    internal Func<ZLinkStoreKey, CancellationToken, ValueTask>? BeforeReadAsync { get; init; }

    public async ValueTask<ZLinkStoreReadResult> ReadAsync(
        ZLinkStoreKey key,
        CancellationToken cancellationToken = default
    )
    {
        if (BeforeReadAsync is { } beforeRead)
            await beforeRead(key, cancellationToken);
        return await inner.ReadAsync(key, cancellationToken);
    }

    internal Func<ZLinkStoreKey, CancellationToken, ValueTask>? BeforeDeleteAsync { get; set; }
    internal Func<ZLinkStoreWriteRequest, ValueTask>? BeforeAuthorityWrite { get; set; }

    public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
        ZLinkStoreWriteRequest request,
        CancellationToken cancellationToken = default
    )
    {
        if (BeforeDeleteAsync is { } beforeDelete)
        {
            foreach (var delete in request.Mutations.OfType<ZLinkStoreMutation.Delete>())
                await beforeDelete(delete.Key, cancellationToken).ConfigureAwait(false);
        }
        if (BeforeAuthorityWrite is { } beforeAuthorityWrite)
            await beforeAuthorityWrite(request).ConfigureAwait(false);
        ZLinkAuthoritySnapshot? captured = null;
        if (
            (HoldFirstTargetCleaning || BeforeTargetCompletedWriteAsync is not null)
            && trace.ActorId is { } cleaningActorId
        )
        {
            var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(cleaningActorId);
            var put = request
                .Mutations.OfType<ZLinkStoreMutation.Put>()
                .SingleOrDefault(mutation =>
                    mutation.Key == ZLinkProviderLocationRepository.AuthorityMetaKey(key)
                );
            if (put is not null)
            {
                using var incoming = JsonDocument.Parse(put.Bytes);
                if (
                    incoming.RootElement.TryGetProperty("aggregate", out var aggregate)
                    && aggregate.TryGetProperty("relocation", out var relocation)
                    && relocation.GetProperty("phase").GetString() == "completed"
                    && RoutingId.FromHex(
                        relocation.GetProperty("target").GetProperty("nodeRid").GetString()!
                    ) == trace.TargetNodeRid
                )
                {
                    if (BeforeTargetCompletedWriteAsync is { } beforeWrite)
                        await beforeWrite();
                    if (HoldFirstTargetCleaning)
                    {
                        TargetCleaningStarted.TrySetResult();
                        await ReleaseTargetCleaning.Task.WaitAsync(cancellationToken);
                    }
                }
            }
        }
        if (HeldSourceAbort is { } relocationId && trace.ActorId is { } heldActorId)
        {
            var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(heldActorId);
            var put = request
                .Mutations.OfType<ZLinkStoreMutation.Put>()
                .SingleOrDefault(mutation =>
                    mutation.Key == ZLinkProviderLocationRepository.AuthorityMetaKey(key)
                );
            if (
                put is not null
                && await _reader.ReadAuthorityAsync(key, cancellationToken)
                    is ZLinkAuthorityReadResult.Found current
                && ZLinkStandaloneActorRelocationPrecommitCoordinator.IsSourcePrecommit(
                    current.Snapshot,
                    relocationId
                )
                && ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(
                    current.Snapshot,
                    out var projection
                )
            )
            {
                using var incoming = JsonDocument.Parse(put.Bytes);
                // The first write changes Prepared to Aborted. The next clears the
                // relocation metadata after Preserve has already succeeded.
                if (
                    HoldSourcePreserve
                        ? current.Snapshot.Relocation?.Phase == Pb.RelocationPhase.Prepared
                        : (
                            !incoming.RootElement.TryGetProperty("aggregate", out var aggregate)
                            || !aggregate.TryGetProperty("relocation", out _)
                        )
                            && incoming
                                .RootElement.GetProperty("payload")
                                .GetBytesFromBase64()
                                .AsSpan()
                                .SequenceEqual(projection.SteadyAuthorityPayload.Span)
                )
                {
                    captured = current.Snapshot;
                    CapturedSourceAbort = captured;
                    SourceAbortWriteCancellation = cancellationToken;
                    Interlocked.Increment(ref SourceAbortWriteCount);
                    SourceAbortWriteStarted.TrySetResult();
                    await ReleaseSourceAbortWrite.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    if (SourceAbortWriteFailure is { } failure)
                        throw failure;
                }
            }
        }
        var result = await inner.WriteAsync(request, cancellationToken);
        if (result is ZLinkStoreWriteResult.Applied)
        {
            foreach (var put in request.Mutations.OfType<ZLinkStoreMutation.Put>())
            {
                if (put.Key.Value.StartsWith(InventoryPrefix, StringComparison.Ordinal))
                    _inventoryWrites.Enqueue(put.Key);
            }
        }
        if (result is ZLinkStoreWriteResult.Applied && trace.ActorId is { } actorId)
        {
            var read = await _reader.ReadAuthorityAsync(
                ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId),
                cancellationToken
            );
            if (read is ZLinkAuthorityReadResult.Found found)
            {
                if (captured is not null)
                {
                    ConfirmedSourceAbort = found.Snapshot;
                    trace.Record("sourcePreserveConfirmed");
                }
                if (
                    AfterActorAuthorityWriteAsync is { } afterWrite
                    && request
                        .Mutations.OfType<ZLinkStoreMutation.Put>()
                        .Any(mutation =>
                            mutation.Key
                            == ZLinkProviderLocationRepository.AuthorityMetaKey(
                                ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
                            )
                        )
                )
                    await afterWrite(found.Snapshot, inner, cancellationToken);
                trace.ObserveActorAuthority(found.Snapshot);
            }
        }
        return result;
    }

    internal async ValueTask ObserveActorAuthorityAsync(
        string actorId,
        CancellationToken cancellationToken = default
    )
    {
        var read = await _reader.ReadAuthorityAsync(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId),
            cancellationToken
        );
        if (read is ZLinkAuthorityReadResult.Found found)
            trace.ObserveActorAuthority(found.Snapshot);
    }

    public ValueTask<ZLinkStoreScanResult> ScanAsync(
        ZLinkStoreScanRequest request,
        CancellationToken cancellationToken = default
    )
    {
        if (request.Prefix.StartsWith("$zlink/relocation-reply/", StringComparison.Ordinal))
            Interlocked.Increment(ref RelocationReplyScanCount);
        return inner.ScanAsync(request, cancellationToken);
    }
}

/// <summary>
/// Holds the response of an owner-lease read after the store has answered, so a test can move
/// the clock while the reader still waits for the answer.
/// </summary>
internal sealed class OwnerLeaseReadGateStore(IZLinkLocationStore inner) : IZLinkLocationStore
{
    private readonly TaskCompletionSource _held = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );
    private readonly TaskCompletionSource _release = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );
    private ZLinkStoreKey _key;
    private int _armed;

    internal Task Held => _held.Task;

    internal void Arm(ZLinkStoreKey key)
    {
        _key = key;
        Volatile.Write(ref _armed, 1);
    }

    internal void Release() => _release.TrySetResult();

    public async ValueTask<ZLinkStoreReadResult> ReadAsync(
        ZLinkStoreKey key,
        CancellationToken cancellationToken = default
    )
    {
        var result = await inner.ReadAsync(key, cancellationToken);
        if (Volatile.Read(ref _armed) == 1 && _key == key)
        {
            _held.TrySetResult();
            await _release.Task.WaitAsync(cancellationToken);
        }
        return result;
    }

    public ValueTask<ZLinkStoreWriteResult> WriteAsync(
        ZLinkStoreWriteRequest request,
        CancellationToken cancellationToken = default
    ) => inner.WriteAsync(request, cancellationToken);

    public ValueTask<ZLinkStoreScanResult> ScanAsync(
        ZLinkStoreScanRequest request,
        CancellationToken cancellationToken = default
    ) => inner.ScanAsync(request, cancellationToken);
}

internal sealed class RelocationBehaviorHost : IAsyncDisposable
{
    internal const string FlowPathEnvironmentVariable = "ZLINK_RELOCATION_TEST_FLOW_PATH";
    internal const string MeshName = "relocation-behavior";
    internal const string ActorType = "relocation-behavior-actor";
    internal const string SpotType = "relocation-behavior-spot";

    private readonly ServiceProvider _provider;
    private readonly IHostedService _hosted;
    private readonly TimeProvider? _timeProvider;

    private RelocationBehaviorHost(
        ServiceProvider provider,
        IHostedService hosted,
        TimeProvider? timeProvider
    )
    {
        _provider = provider;
        _hosted = hosted;
        _timeProvider = timeProvider;
        Runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
    }

    internal IServiceProvider Services => _provider;
    internal ZLinkFrameworkRuntime Runtime { get; }
    internal RoutingId LocalNodeRid => Runtime.GetMeshNodeRuntime(MeshName).Node.RoutingId;

    internal static async Task<RelocationBehaviorHost> StartAsync(
        string node,
        RelocationBehaviorTrace trace,
        IZLinkLocationStore locationStore,
        bool registerTargetSpot,
        TimeSpan? pollingInterval = null,
        TimeProvider? timeProvider = null,
        CanonicalRelocationTransportProbe? canonicalTransportProbe = null,
        bool relocateSpots = false,
        Task? autoConnectGate = null,
        (RoutingId Rid, string Endpoint)? manualPeer = null,
        RouteChangeProxy? routeProxy = null,
        Action<IServiceCollection>? configureServices = null,
        RoutingId? hiddenAutoConnectPeer = null,
        Action? reconcileReadStarted = null,
        Task? reconcileReadGate = null,
        Func<IZLinkMeshNodeLocationResolver, IZLinkMeshNodeLocationResolver>? meshResolverWrapper =
            null,
        string? spotType = null,
        TimeProvider? locationTimeProvider = null,
        bool registerCaptureInstanceSpot = false,
        SealStageHandler? streamHandler = null,
        Action<IZLinkMeshNodeBuilder, IZLinkMeshObjectServerBuilder>? configureObjects = null,
        Action<IServiceProvider>? beforeStart = null,
        TimeSpan? sessionRelocationSealTimeout = null
    )
    {
        var services = new ServiceCollection();
        var fixedRidTime =
            manualPeer is not null && timeProvider is null ? new ManualTimeProvider() : null;
        configureServices?.Invoke(services);
        if (canonicalTransportProbe is not null)
            services.AddSingleton<IZLinkBackendAdapterFactory>(
                new ProbedBackendAdapterFactory(
                    new ZLinkDotNetBackendAdapterFactory(),
                    canonicalTransportProbe,
                    routeProxy
                )
            );
        if (registerCaptureInstanceSpot)
            services.AddTransient<CaptureInstanceSpotHandler>();
        if (streamHandler is not null)
            services.AddSingleton(streamHandler);
        services.AddSingleton(trace);
        services.AddSingleton(new BehaviorNode(node));
        services.AddTransient<BeginBehaviorJoinHandler>();
        services.AddTransient<NextBehaviorJoinHandler>();
        services.AddTransient<NextBehaviorJoinSendHandler>();
        services.AddTransient<EntryBehaviorWorkHandler>();
        services.AddTransient<TargetBehaviorWorkHandler>();
        services.AddTransient<JoinCallbackSendHandler>();
        services.AddTransient<OrdinaryLocalSendHandler>();
        services.AddTransient<SealStagePushHandler>();
        services.AddTransient<SealStageEntryPushHandler>();
        services.AddZLinkFramework(options =>
        {
            if (timeProvider is not null)
                options.UseTestTimeProvider(timeProvider);
            else if (fixedRidTime is not null)
                options.UseTestTimeProvider(fixedRidTime);
            options.AddLocationStore(locationStore);
            if (streamHandler is not null)
                options
                    .AddStreamNode("bound-member-stream")
                    .Bind("tcp://127.0.0.1:0")
                    .SetHeartbeat(TimeSpan.FromSeconds(10), TimeSpan.FromSeconds(60))
                    .EnableActorDispatch()
                    .AddSession<SealStageSession>();
            var locations = options.ConfigureLocations();
            locations.PollingInterval = pollingInterval ?? TimeSpan.FromMilliseconds(10);
            locations.SessionRelocationSealTimeout =
                sessionRelocationSealTimeout ?? TimeSpan.FromSeconds(20);
            var mesh = options
                .AddRouteMesh(MeshName)
                .Listen("tcp://127.0.0.1:0")
                .SetActorLimit(100)
                .SetSpotLimit(100);
            if (manualPeer is { } configuredPeer)
            {
                mesh.SetRoutingId(RoutingId.From($"behavior-{node}-{Guid.NewGuid():N}"));
                mesh.PeerConnections.Connect(configuredPeer.Rid, configuredPeer.Endpoint);
            }
            else
                mesh.SetRoutingIdPrefix($"behavior-{node}");
            var objects = mesh.Objects()
                .Server()
                .AddEntrySpot<BehaviorEntrySpot>()
                .AddActorFactory<BehaviorActor, BehaviorActorFactory>(
                    ActorType,
                    factory => factory.PreserveStateWith<BehaviorActorRelocationAdapter>()
                );
            if (registerCaptureInstanceSpot)
                objects.AddInstanceSpotFactory<CaptureInstanceSpot>(
                    CaptureInstanceSpot.StableType,
                    static factory => factory.RecreateOnRelocation()
                );
            configureObjects?.Invoke(mesh, objects);
            if (registerTargetSpot)
                objects.AddSpotFactory<BehaviorTargetSpot>(
                    spotType ?? SpotType,
                    factory =>
                    {
                        if (relocateSpots)
                            factory.PreserveStateWith<ShutdownBehaviorSpotAdapter>();
                        else
                            factory.DisableRelocation();
                    }
                );
        });
        if (locationTimeProvider is not null)
        {
            // The framework registrar builds the health tracker and the owner-lease tracker on
            // the controllable clock. Keep them on the same clock as the location runtime so the
            // store lease timing is not driven by the test clock.
            var health = new ZLinkLocationStoreHealth(locationTimeProvider);
            services.AddSingleton(health);
            services.AddSingleton(provider => new ZLinkOwnerLeaseTracker(
                provider.GetRequiredService<IZLinkLocationRepository>(),
                provider.GetRequiredService<ZLinkLocationOptions>(),
                locationTimeProvider,
                health
            ));
        }
        if (locationTimeProvider is not null)
            services.AddSingleton(provider =>
            {
                var registration = provider.GetRequiredService<ZLinkFrameworkRegistration>();
                return new ZLinkLocationRuntime(
                    provider.GetRequiredService<ZLinkLocationOptions>(),
                    provider.GetRequiredService<IZLinkLocationRepository>(),
                    locationTimeProvider,
                    metricScopes: registration
                        .SpotNodes.Keys.Select(static name => new KeyValuePair<string, string>(
                            "mesh",
                            name
                        ))
                        .Concat(
                            registration.Channels.Keys.Select(static name => new KeyValuePair<
                                string,
                                string
                            >("channel", name))
                        )
                        .Distinct()
                        .ToArray()
                );
            });
        if (autoConnectGate is not null)
            services.AddSingleton(provider =>
            {
                var host = new ZLinkLocationAutoConnectHost(
                    provider.GetRequiredService<ZLinkLocationRuntime>(),
                    new ControlledAutoConnectResolver(
                        provider.GetRequiredService<IZLinkMeshNodeLocationResolver>(),
                        autoConnectGate,
                        hiddenAutoConnectPeer,
                        reconcileReadStarted,
                        reconcileReadGate
                    ),
                    provider.GetRequiredService<ZLinkLocationOptions>(),
                    provider.GetService<IZLinkLocationWatchStore>(),
                    leaseTracker: provider.GetRequiredService<ZLinkOwnerLeaseTracker>(),
                    store: provider.GetRequiredService<IZLinkLocationRepository>(),
                    discoveryAdmission: provider.GetRequiredService<ZLinkDrainAdmissionGate>(),
                    discoveryDeadline: provider
                        .GetRequiredService<ZLinkFrameworkRegistration>()
                        .Locations.ShutdownDeadline.Token
                );
                provider
                    .GetService<ZLinkLocationStoreInstanceOwner>()
                    ?.RegisterBeforeStoreDispose(host);
                return host;
            });
        if (meshResolverWrapper is not null)
            services.AddSingleton<IZLinkMeshNodeLocationResolver>(provider =>
                meshResolverWrapper(provider.GetRequiredService<ZLinkStoreLocationResolvers>())
            );
        var provider = services.BuildServiceProvider();
        if (
            Environment.GetEnvironmentVariable(RelocationBehaviorHost.FlowPathEnvironmentVariable)
            is not null
        )
            provider
                .GetRequiredService<ZLinkFrameworkRuntime>()
                .Registration.DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
        var hosted = provider
            .GetServices<IHostedService>()
            .Single(static service => service is ZLinkFrameworkHostedService);
        try
        {
            beforeStart?.Invoke(provider);
            await hosted.StartAsync(CancellationToken.None);
            if (fixedRidTime is not null)
            {
                fixedRidTime.Advance(TimeSpan.FromMilliseconds(3));
                Assert.True(
                    await provider
                        .GetRequiredService<ZLinkLocationRuntime>()
                        .RenewOwnerLeaseOnceAsync()
                );
                using var startupTimeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
                await foreach (
                    var observed in provider
                        .GetRequiredService<ZLinkFrameworkMaintenanceRuntime>()
                        .ObserveAsync(startupTimeout.Token)
                )
                    if (observed.Status.State == ZLinkFrameworkRuntimeState.Serving)
                        break;
            }
            return new RelocationBehaviorHost(provider, hosted, timeProvider);
        }
        catch
        {
            await ControllableTimeProvider
                .RunWithRealTimeAdvanceIfControllableAsync(
                    timeProvider,
                    () => provider.DisposeAsync().AsTask()
                )
                .ConfigureAwait(false);
            throw;
        }
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            if (Runtime.IsStarted)
                await ControllableTimeProvider
                    .RunWithRealTimeAdvanceIfControllableAsync(
                        _timeProvider,
                        () => _hosted.StopAsync(CancellationToken.None)
                    )
                    .ConfigureAwait(false);
        }
        finally
        {
            await ControllableTimeProvider
                .RunWithRealTimeAdvanceIfControllableAsync(
                    _timeProvider,
                    () => _provider.DisposeAsync().AsTask()
                )
                .ConfigureAwait(false);
        }
    }

    internal Task StopAsync() => _hosted.StopAsync(CancellationToken.None);
}

internal sealed class ControlledAutoConnectResolver(
    IZLinkMeshNodeLocationResolver inner,
    Task visible,
    RoutingId? hiddenPeer = null,
    Action? reconcileReadStarted = null,
    Task? reconcileReadGate = null
) : IZLinkMeshNodeLocationResolver
{
    public async ValueTask<IReadOnlyList<ZLinkMeshNodeDescriptor>> ListLiveMeshNodesAsync(
        string meshName,
        CancellationToken cancellationToken = default
    )
    {
        if (!visible.IsCompletedSuccessfully && hiddenPeer is null)
            return [];
        if (visible.IsCompletedSuccessfully)
        {
            reconcileReadStarted?.Invoke();
            if (reconcileReadGate is not null)
                await reconcileReadGate.WaitAsync(cancellationToken);
        }
        var peers = await inner.ListLiveMeshNodesAsync(meshName, cancellationToken);
        return visible.IsCompletedSuccessfully
            ? peers
            : peers.Where(peer => peer.Rid != hiddenPeer!.Value).ToArray();
    }
}

internal sealed record BehaviorNode(string Name);

internal sealed record BehaviorCreate(int State);

internal sealed record BeginBehaviorJoin(string TargetSpotId, TimeSpan? JoinTimeout = null);

internal sealed record NextBehaviorJoin(string TargetSpotId, TimeSpan Timeout);

internal sealed record NextBehaviorJoinSend(NextBehaviorJoin Join);

internal sealed record BehaviorWork(string Marker);

internal sealed record BehaviorAck(string Marker);

internal sealed record BehaviorLifecyclePush(string Marker);

internal sealed class BehaviorActor(
    string actorId,
    IZLinkActorContext context,
    RelocationBehaviorTrace trace,
    BehaviorNode node
) : IZLinkActor
{
    internal int State { get; set; }
    public string ActorId { get; } = actorId;
    public IZLinkActorContext Context { get; } = context;

    public ValueTask OnJoinCompletedAsync(
        ZLinkActorJoinCompletion completion,
        CancellationToken cancellationToken
    )
    {
        trace.JoinCompletions.Enqueue((node.Name, completion));
        if (trace.JoinCompletions.Count == 2)
            trace.SecondJoinCompletion.TrySetResult();
        if (trace.ExpectedJoinAccepted is true)
            Assert.IsType<ZLinkActorJoinCompletion.Accepted>(completion);
        else if (trace.ExpectedJoinAccepted is false)
            Assert.IsType<ZLinkActorJoinCompletion.Failed>(completion);
        trace.RecordPublicJoinCompletion(node.Name);
        return trace.OnPublicJoinCompleted?.Invoke(this) ?? ValueTask.CompletedTask;
    }
}

internal sealed class BehaviorActorFactory(RelocationBehaviorTrace trace, BehaviorNode node)
    : IZLinkActorFactory<BehaviorActor>
{
    public ValueTask<BehaviorActor> CreateAsync(
        IZLinkActorContext context,
        CancellationToken cancellationToken = default
    )
    {
        trace.OnActorContextCreated?.Invoke(context);
        return ValueTask.FromResult(new BehaviorActor(context.ActorId, context, trace, node));
    }
}

internal sealed class BehaviorActorRelocationAdapter(
    RelocationBehaviorTrace trace,
    BehaviorNode node
) : IZLinkActorRelocationAdapter<BehaviorActor>
{
    public async ValueTask<byte[]> CaptureAsync(
        BehaviorActor actor,
        CancellationToken cancellationToken
    )
    {
        Assert.Contains(node.Name, trace.CaptureNodes);
        trace.Record("sourceStateCapturing");
        await trace.SourceActorCaptureGate.WaitAsync(cancellationToken);
        trace.Record("sourceStateCaptured");
        return BitConverter.GetBytes(actor.State);
    }

    public async ValueTask RestoreAsync(
        BehaviorActor actor,
        ReadOnlyMemory<byte> payload,
        CancellationToken cancellationToken
    )
    {
        Assert.Contains(node.Name, trace.RestoreNodes);
        trace.Record("targetStateRestoring");
        await trace.TargetActorRestoreGate.WaitAsync(cancellationToken);
        actor.State = BitConverter.ToInt32(payload.Span);
        trace.Record("targetStateRestored");
    }
}

internal sealed class BehaviorEntrySpot(
    IZLinkEntrySpotContext context,
    RelocationBehaviorTrace trace,
    BehaviorNode node
) : IZLinkEntrySpot<BehaviorActor>
{
    public IZLinkEntrySpotContext Context { get; } = context;

    public void Configure()
    {
        Context.Handlers.AddActorPacket<BeginBehaviorJoinHandler, BehaviorActor>(
            nameof(BeginBehaviorJoin)
        );
        Context.Handlers.AddActorPacket<EntryBehaviorWorkHandler, BehaviorActor>(
            nameof(BehaviorWork)
        );
        trace.ConfigureEntry?.Invoke(Context);
    }

    public ValueTask<ZLinkActorCreateResponse> OnCreateActorAsync(
        BehaviorActor actor,
        ZLinkMessage request,
        CancellationToken cancellationToken
    )
    {
        _ = Interlocked.Increment(ref trace.ActorCreateCount);
        actor.State = request.Decode<BehaviorCreate>().State;
        return ValueTask.FromResult(ZLinkActorCreateResponse.Accept());
    }

    public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
        string actorId,
        ZLinkMessage request,
        CancellationToken cancellationToken
    )
    {
        trace.Record("targetAdmissionReplied");
        return ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept(request));
    }

    public ValueTask OnJoinedActorAsync(BehaviorActor actor, CancellationToken cancellationToken) =>
        ValueTask.CompletedTask;

    public async ValueTask OnLeaveActorAsync(
        BehaviorActor actor,
        CancellationToken cancellationToken
    )
    {
        Assert.Contains(node.Name, trace.CaptureNodes);
        if (trace.ObserveSourceLeave is { } observe)
            await observe(actor, cancellationToken);
        trace.Record("sourceMembershipLeaveStarted");
        await trace.ReleaseSourceLeave.Task.WaitAsync(cancellationToken);
    }
}

internal sealed class BehaviorTargetSpot(IZLinkSpotContext context, RelocationBehaviorTrace trace)
    : IZLinkSpot<BehaviorActor>
{
    public IZLinkSpotContext Context { get; } = context;

    public async ValueTask OnClosingAsync(
        ZLinkSpotClosingContext context,
        CancellationToken cancellationToken
    )
    {
        await (trace.OnTargetClosing?.Invoke() ?? ValueTask.CompletedTask);
        await (trace.OnSpotClosing?.Invoke(context, cancellationToken) ?? ValueTask.CompletedTask);
    }

    public ValueTask OnInitializeAsync(CancellationToken cancellationToken) =>
        trace.InitializeTarget?.Invoke(Context, cancellationToken) ?? ValueTask.CompletedTask;

    public void Configure()
    {
        Context.Handlers.AddActorPacket<TargetBehaviorWorkHandler, BehaviorActor>(
            nameof(BehaviorWork)
        );
        trace.ConfigureTarget?.Invoke(Context);
        Context.Handlers.AddActorPacket<SealStagePushHandler, BehaviorActor>(nameof(SealStageWork));
    }

    public ValueTask<ZLinkSpotCreateResponse> OnCreateAsync(
        ZLinkMessage request,
        CancellationToken cancellationToken
    ) => ValueTask.FromResult(ZLinkSpotCreateResponse.Accept());

    public async ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
        string actorId,
        ZLinkMessage request,
        CancellationToken cancellationToken
    )
    {
        if (trace.BeforeTargetAdmissionReply is { } beforeReply)
            await beforeReply();
        trace.Record("targetAdmissionReplied");
        return ZLinkSpotActorJoinResult.Accept(request);
    }

    public async ValueTask OnJoinedActorAsync(
        BehaviorActor actor,
        CancellationToken cancellationToken
    )
    {
        _ = Interlocked.Increment(ref trace.TargetLifecycleAttemptCount);
        trace.Record("targetMembershipJoinCallback");
        trace.Record("targetLifecycleStarted");
        await trace.ReleaseTargetLifecycle.Task.WaitAsync(cancellationToken);
        trace.Record("targetLifecycleCompleted");
        if (trace.OnTargetJoined is { } onTargetJoined)
            await onTargetJoined(actor);
        if (trace.SendTargetLifecyclePush)
            await actor
                .Context.BoundSession.Send(new BehaviorLifecyclePush("target-ready"))
                .Async();
    }

    public ValueTask OnDisconnectActorAsync(
        BehaviorActor actor,
        CancellationToken cancellationToken
    )
    {
        trace.Record("targetDisconnected");
        return ValueTask.CompletedTask;
    }

    public ValueTask OnLeaveActorAsync(BehaviorActor actor, CancellationToken cancellationToken)
    {
        trace.Record("targetMembershipLeaveCallback");
        return ValueTask.CompletedTask;
    }
}

internal sealed class BeginBehaviorJoinHandler(RelocationBehaviorTrace trace)
    : IZLinkEntrySpotActorRequestHandler<
        BehaviorEntrySpot,
        BehaviorActor,
        BeginBehaviorJoin,
        BehaviorAck
    >
{
    public async ValueTask<BehaviorAck> HandleAsync(
        BehaviorEntrySpot spot,
        BehaviorActor actor,
        IZLinkMessageContext context,
        BeginBehaviorJoin request,
        CancellationToken cancellationToken
    )
    {
        actor
            .Context.JoinSpot(request.TargetSpotId, request)
            .Timeout(request.JoinTimeout ?? TimeSpan.FromSeconds(15))
            .Defer();
        trace.Record("relocationRequested");
        await trace.ReleaseJoinHandler.Task.WaitAsync(cancellationToken);
        return new BehaviorAck("join");
    }
}

internal sealed class EntryBehaviorWorkHandler(RelocationBehaviorTrace trace, BehaviorNode node)
    : IZLinkEntrySpotActorRequestHandler<
        BehaviorEntrySpot,
        BehaviorActor,
        BehaviorWork,
        BehaviorAck
    >
{
    public async ValueTask<BehaviorAck> HandleAsync(
        BehaviorEntrySpot spot,
        BehaviorActor actor,
        IZLinkMessageContext context,
        BehaviorWork request,
        CancellationToken cancellationToken
    )
    {
        trace.RecordDelivery(request.Marker, node.Name);
        if (trace.BeforeTargetWorkReply is { } beforeReply)
            await beforeReply(cancellationToken);
        return new BehaviorAck(request.Marker);
    }
}

internal sealed class NextBehaviorJoinHandler(RelocationBehaviorTrace trace)
    : IZLinkSpotActorRequestHandler<
        BehaviorTargetSpot,
        BehaviorActor,
        NextBehaviorJoin,
        BehaviorAck
    >
{
    public ValueTask<BehaviorAck> HandleAsync(
        BehaviorTargetSpot spot,
        BehaviorActor actor,
        IZLinkMessageContext context,
        NextBehaviorJoin request,
        CancellationToken cancellationToken
    )
    {
        trace.Record("successorJoinHandlerStarted");
        actor.Context.JoinSpot(request.TargetSpotId, request).Timeout(request.Timeout).Defer();
        return ValueTask.FromResult(new BehaviorAck("join"));
    }
}

internal sealed class NextBehaviorJoinSendHandler
    : IZLinkSpotActorSendHandler<BehaviorTargetSpot, BehaviorActor, NextBehaviorJoinSend>
{
    public ValueTask HandleAsync(
        BehaviorTargetSpot spot,
        BehaviorActor actor,
        IZLinkMessageContext context,
        NextBehaviorJoinSend message,
        CancellationToken cancellationToken
    )
    {
        actor
            .Context.JoinSpot(message.Join.TargetSpotId, message.Join)
            .Timeout(message.Join.Timeout)
            .Defer();
        return ValueTask.CompletedTask;
    }
}

internal sealed class TargetBehaviorWorkHandler(RelocationBehaviorTrace trace, BehaviorNode node)
    : IZLinkSpotActorRequestHandler<BehaviorTargetSpot, BehaviorActor, BehaviorWork, BehaviorAck>
{
    public async ValueTask<BehaviorAck> HandleAsync(
        BehaviorTargetSpot spot,
        BehaviorActor actor,
        IZLinkMessageContext context,
        BehaviorWork request,
        CancellationToken cancellationToken
    )
    {
        trace.OnTargetWork?.Invoke(actor, request);
        trace.RecordDelivery(request.Marker, node.Name);
        if (trace.BeforeTargetWorkReply is { } beforeReply)
            await beforeReply(cancellationToken);
        return new BehaviorAck(request.Marker);
    }
}

internal sealed class CanonicalRelocationTransportProbe
{
    private readonly RelocationBehaviorTrace _trace;
    private readonly bool _holdTargetReady;
    private readonly bool _holdTargetAbortRegistration;
    private readonly bool _holdRetriedTargetRollbackDestroy;
    private int _failTargetReadyOnce;
    private IZLinkBackendCanonicalRelocation? _prepareTransport;
    private ICanonicalRelocationTarget? _target;
    private ICanonicalRelocationTarget? _gatedTarget;
    private RoutingId _prepareTargetNodeRid;
    private RoutingId _prepareSourceNodeRid;
    private ZLinkServiceWireCodec.RelocationPrepareRecord? _prepare;
    private ZLinkRelocationTransferPayload? _preparePayload;
    private TimeSpan _prepareTimeout;
    private IZLinkBackendCanonicalRelocation? _transport;
    private RoutingId _targetNodeRid;
    private ZLinkServiceWireCodec.RelocationCutoverRecord? _cutover;

    internal ZLinkServiceWireCodec.RelocationPrepareRecord CapturedPrepare =>
        _prepare ?? throw new InvalidOperationException("No canonical prepare was captured.");

    internal TaskCompletionSource PrepareCallStarted { get; } = Signal();
    internal CancellationToken PrepareCancellation { get; private set; }
    internal CancellationToken PrepareReplyStop { get; set; }
    internal TaskCompletionSource ReleasePrepareCall { get; } = Signal();
    internal ZLinkFrameworkException? PrepareRejection { get; init; }
    internal TaskCompletionSource ReadyReplyReceived { get; } = Signal();
    internal TaskCompletionSource<Exception> PrepareFailure { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    internal Func<ulong>? Command40DeadlineOverride { get; set; }

    // Saved work that the source of this test cannot capture itself.
    internal Func<
        ZLinkServiceWireCodec.RelocationPrepareRecord,
        IReadOnlyList<(ulong Participant, ZLinkServiceWireCodec.FrozenRecord Record)>
    >? AdditionalSavedWork { get; init; }
    internal TaskCompletionSource CutoverSendStarted { get; } = Signal();
    internal TaskCompletionSource ReleaseCutoverSend { get; } = Signal();
    internal TaskCompletionSource CutoverSendSubmitted { get; } = Signal();
    internal TaskCompletionSource TargetCutoverCompleted { get; } = Signal();
    internal TaskCompletionSource DuplicateTargetCutoverReturned { get; } = Signal();
    internal TaskCompletionSource<Exception?> TargetCutoverFailure { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    internal TaskCompletionSource SourceLeaveSubmitted { get; } = Signal();
    internal TaskCompletionSource RemoteSessionPushSubmitted { get; } = Signal();
    internal TaskCompletionSource TargetPreparedBeforeReadySend { get; } = Signal();
    internal TaskCompletionSource ReleaseTargetReadySend { get; } = Signal();
    internal TaskCompletionSource FailHeldTargetReadySend { get; } = Signal();
    internal TaskCompletionSource TargetReadyFailureInjected { get; } = Signal();
    internal TaskCompletionSource TargetAbortCallStarted { get; } = Signal();
    internal TaskCompletionSource DuplicateTargetPrepareRejected { get; } = Signal();
    internal TaskCompletionSource ReleaseTargetAbortRegistration { get; } = Signal();
    internal Task? BeforeRollbackDestroy { get; set; }
    internal TaskCompletionSource TargetRollbackDestroyStarted { get; } = Signal();
    internal TaskCompletionSource ReleaseTargetRollbackDestroy { get; } = Signal();
    internal TaskCompletionSource TargetRollbackDestroyCompleted { get; } = Signal();
    internal TaskCompletionSource TargetPrepareAborted { get; } = Signal();
    internal TaskCompletionSource RetriedTargetRollbackDestroyStarted { get; } = Signal();
    internal TaskCompletionSource ReleaseRetriedTargetRollbackDestroy { get; } = Signal();
    internal TaskCompletionSource RetriedTargetRollbackDestroyCompleted { get; } = Signal();
    internal TaskCompletionSource SessionRouteStarted { get; } = Signal();
    internal TaskCompletionSource SessionRouteCompleted { get; } = Signal();
    internal Action<RoutingId, Guid>? OnSessionRelocationCompleted { get; set; }
    internal Action? BeforePrepare { get; set; }
    internal Func<
        IZLinkBackendSessionRelocationBarrier,
        RoutingId,
        ZLinkServiceWireCodec.SessionRelocationRouteRecord,
        CancellationToken,
        ValueTask?
    >? OnRouteSessionRelocation { get; set; }
    internal long ReadyReplyTimestamp;
    internal Pb.BoundSessionSend? RemoteSessionPush;
    internal RoutingId RemoteSessionPushTarget;
    internal ZLinkServiceWireCodec.SessionRelocationRouteRecord? SessionRoute;
    internal int DataSendCount;
    internal Action? OnCanonicalActorJoinSubmitted { get; init; }
    internal Action<RoutingId, UserSpotCloseFence>? OnUserSpotClose { get; init; }
    internal int TargetAbortCallCount => Volatile.Read(ref _targetAbortCallCount);
    internal Guid RelocationId => DecodeCapturedEnvelope().AggregateId;

    private ZLinkRelocationEnvelope DecodeCapturedEnvelope()
    {
        var payload =
            _preparePayload
            ?? throw new InvalidOperationException("No canonical prepare payload was captured.");
        var manifest =
            _prepare ?? throw new InvalidOperationException("No canonical prepare was captured.");
        return ZLinkRelocationEnvelopeCodec.DecodeOwned(
            payload.Encoded,
            expectedStream: (manifest.PayloadTotalLength, manifest.PayloadChecksumCrc32c)
        );
    }

    private int _targetRollbackDestroyCount;
    private int _activeRollbackDestroyCallbacks;
    internal int ActiveRollbackDestroyCallbacks =>
        Volatile.Read(ref _activeRollbackDestroyCallbacks);
    private int _targetPrepareCallCount;
    internal int TargetPrepareCallCount => Volatile.Read(ref _targetPrepareCallCount);
    private int _targetAbortCallCount;

    internal CanonicalRelocationTransportProbe(
        RelocationBehaviorTrace trace,
        bool holdTargetReady = false,
        bool failTargetReadyOnce = false,
        bool holdTargetAbortRegistration = false,
        bool holdRetriedTargetRollbackDestroy = false
    )
    {
        _trace = trace;
        _holdTargetReady = holdTargetReady;
        _holdTargetAbortRegistration = holdTargetAbortRegistration;
        _holdRetriedTargetRollbackDestroy = holdRetriedTargetRollbackDestroy;
        _failTargetReadyOnce = failTargetReadyOnce ? 1 : 0;
        if (!holdTargetAbortRegistration)
            ReleaseTargetAbortRegistration.TrySetResult();
        if (!failTargetReadyOnce)
            ReleaseTargetRollbackDestroy.TrySetResult();
        if (!holdRetriedTargetRollbackDestroy)
            ReleaseRetriedTargetRollbackDestroy.TrySetResult();
        if (!holdTargetReady)
            ReleaseTargetReadySend.TrySetResult();
    }

    internal void FailNextTargetReadySend() =>
        ((ReadyGatedCanonicalRelocationTarget)_gatedTarget!).FailNextNativeReply();

    internal ICanonicalRelocationTarget WrapTarget(
        ICanonicalRelocationTarget target,
        ZLinkManagedMeshNode node
    )
    {
        _target = target;
        _gatedTarget = _holdTargetReady
            ? new ReadyGatedCanonicalRelocationTarget(target, this, node)
            : target;
        return _gatedTarget;
    }

    internal ValueTask<ZLinkServiceWireCodec.RelocationReadyRecord> RetryGatedTargetPrepareAsync(
        CancellationToken cancellationToken
    ) =>
        (
            _gatedTarget
            ?? throw new InvalidOperationException("No canonical relocation target was captured.")
        ).PrepareAsync(
            _prepare ?? throw new InvalidOperationException("No canonical prepare was captured."),
            DecodeCapturedEnvelope(),
            (
                _prepare
                ?? throw new InvalidOperationException("No canonical prepare was captured.")
            ).SourceNodeRid,
            new ZLinkCanonicalRelocationPreparationLease(),
            cancellationToken
        );

    internal ValueTask<ZLinkServiceWireCodec.RelocationReadyRecord> RetryTargetPrepareAsync(
        CancellationToken cancellationToken
    ) =>
        (
            _target
            ?? throw new InvalidOperationException("No canonical relocation target was captured.")
        ).PrepareAsync(
            _prepare ?? throw new InvalidOperationException("No canonical prepare was captured."),
            //  Direct transfer carries the schema relocation-envelope-v2
            //  logical stream. Decode it through the transfer payload codec
            //  so the probe follows the production wire boundary.
            DecodeCapturedEnvelope(),
            (
                _prepare
                ?? throw new InvalidOperationException("No canonical prepare was captured.")
            ).SourceNodeRid,
            new ZLinkCanonicalRelocationPreparationLease(),
            cancellationToken
        );

    internal ValueTask<ZLinkServiceWireCodec.RelocationReadyRecord> PrepareNextTargetAttemptAsync(
        CancellationToken cancellationToken,
        ulong attemptIncrement = 1
    ) =>
        (
            _target
            ?? throw new InvalidOperationException("No canonical relocation target was captured.")
        ).PrepareAsync(
            (
                _prepare
                ?? throw new InvalidOperationException("No canonical prepare was captured.")
            ) with
            {
                TargetAttemptGeneration = checked(
                    _prepare.TargetAttemptGeneration + attemptIncrement
                ),
            },
            DecodeCapturedEnvelope(),
            _prepareSourceNodeRid,
            new ZLinkCanonicalRelocationPreparationLease(),
            cancellationToken
        );

    internal ValueTask AbortRetriedTargetPrepareAsync() =>
        (
            _target
            ?? throw new InvalidOperationException("No canonical relocation target was captured.")
        ).AbortPreparedAsync(
            _prepare ?? throw new InvalidOperationException("No canonical prepare was captured."),
            _prepareSourceNodeRid
        );

    internal void SubmitRetriedTargetReady() =>
        (
            _target
            ?? throw new InvalidOperationException("No canonical relocation target was captured.")
        ).ReadySubmitted(
            _prepare ?? throw new InvalidOperationException("No canonical prepare was captured."),
            _prepareSourceNodeRid
        );

    internal async ValueTask<ZLinkServiceWireCodec.RelocationReadyRecord> PrepareAsync(
        IZLinkBackendCanonicalRelocation transport,
        RoutingId targetNodeRid,
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        ZLinkRelocationTransferPayload payload,
        TimeSpan timeout,
        CancellationToken cancellationToken,
        ZLinkRequestAdmission? requestAdmission = null
    )
    {
        if (Command40DeadlineOverride is { } deadline)
            prepare = prepare with { DeadlineUnixMs = deadline() };
        _prepareTransport = transport;
        _prepareTargetNodeRid = targetNodeRid;
        _prepare = prepare;
        _preparePayload = payload;
        _prepareTimeout = timeout;
        PrepareCancellation = cancellationToken;
        PrepareCallStarted.TrySetResult();
        await ReleasePrepareCall.Task.WaitAsync(cancellationToken);
        BeforePrepare?.Invoke();
        if (PrepareRejection is { } rejection)
            throw rejection;
        if (AdditionalSavedWork is { } additional)
        {
            payload = AppendSavedWork(payload, additional(prepare));
            prepare = prepare with
            {
                PayloadTotalLength = checked((ulong)payload.TotalLength),
                PayloadChunkCount = checked((uint)payload.ChunkCount),
                PayloadChecksumCrc32c = payload.ChecksumCrc32c,
            };
            _prepare = prepare;
            _preparePayload = payload;
        }
        ZLinkServiceWireCodec.RelocationReadyRecord ready;
        try
        {
            using var replyWait = PrepareReplyStop.CanBeCanceled
                ? CancellationTokenSource.CreateLinkedTokenSource(
                    PrepareReplyStop,
                    cancellationToken
                )
                : null;
            ready = await transport
                .PrepareCanonicalRelocationAsync(
                    targetNodeRid,
                    prepare,
                    payload,
                    timeout,
                    replyWait?.Token ?? cancellationToken,
                    requestAdmission
                )
                .ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            PrepareFailure.TrySetResult(exception);
            throw;
        }
        Volatile.Write(ref ReadyReplyTimestamp, Stopwatch.GetTimestamp());
        ReadyReplyReceived.TrySetResult();
        return ready;
    }

    // The logical stream keeps the saved work after the root and the application states.
    private static ZLinkRelocationTransferPayload AppendSavedWork(
        ZLinkRelocationTransferPayload payload,
        IReadOnlyList<(ulong Participant, ZLinkServiceWireCodec.FrozenRecord Record)> records
    )
    {
        using var source = new MemoryStream(payload.Encoded.ToArray(), writable: false);
        using var output = new MemoryStream();
        var written = false;
        while (source.Position < source.Length)
        {
            var header = Pb.RelocationRecordHeader.Parser.ParseDelimitedFrom(source);
            var bytes = new byte[checked((int)header.PayloadLength)];
            source.ReadExactly(bytes);
            if (header.Root is null && header.ApplicationState is null)
                WriteSavedWork();
            Assert.Null(header.SavedWork);
            ZLinkRelocationEnvelopeCodec.WriteStreamRecord(output, header, bytes);
        }
        WriteSavedWork();
        return ZLinkRelocationTransferPayload.Create(
            new ZLinkRelocationEnvelope(Guid.NewGuid(), 1, default, [])
            {
                CanonicalLogicalStream = new(output.ToArray()),
            },
            payload.ChunkBytes
        );

        void WriteSavedWork()
        {
            if (written)
                return;
            written = true;
            for (var index = 0; index < records.Count; index++)
                ZLinkRelocationEnvelopeCodec.WriteStreamSavedWork(
                    output,
                    records[index].Participant,
                    new(checked((ulong)index + 1), records[index].Record)
                );
        }
    }

    internal ValueTask<ZLinkServiceWireCodec.RelocationReadyRecord> RetryPrepareAsync(
        CancellationToken cancellationToken,
        TimeSpan? timeout = null
    ) =>
        _prepareTransport?.PrepareCanonicalRelocationAsync(
            _prepareTargetNodeRid,
            _prepare ?? throw new InvalidOperationException("No canonical prepare was captured."),
            _preparePayload
                ?? throw new InvalidOperationException(
                    "No canonical prepare payload was captured."
                ),
            timeout ?? _prepareTimeout,
            cancellationToken
        ) ?? throw new InvalidOperationException("No canonical prepare transport was captured.");

    internal async ValueTask SendDataAsync(
        IZLinkBackendCanonicalRelocation transport,
        RoutingId targetNodeRid,
        ZLinkServiceWireCodec.RelocationDataRecord data,
        CancellationToken cancellationToken
    )
    {
        await transport
            .SendCanonicalRelocationDataAsync(targetNodeRid, data, cancellationToken)
            .ConfigureAwait(false);
        lock (_sentData)
            _sentData.Add(data);
        Interlocked.Increment(ref DataSendCount);
    }

    private readonly List<ZLinkServiceWireCodec.RelocationDataRecord> _sentData = [];

    /// <summary>
    /// Sends the whole boundary batch a second time right before the cutover,
    /// as a source does after a lost connection (relocation flow §4.4).
    /// </summary>
    internal bool ResendBoundaryBatchBeforeCutover { get; init; }

    internal async ValueTask SendCutoverAsync(
        IZLinkBackendCanonicalRelocation transport,
        RoutingId targetNodeRid,
        ZLinkServiceWireCodec.RelocationCutoverRecord cutover,
        CancellationToken cancellationToken
    )
    {
        _transport = transport;
        _targetNodeRid = targetNodeRid;
        _cutover = cutover;
        CutoverSendStarted.TrySetResult();
        await ReleaseCutoverSend.Task.WaitAsync(cancellationToken);
        if (ResendBoundaryBatchBeforeCutover)
        {
            ZLinkServiceWireCodec.RelocationDataRecord[] batch;
            lock (_sentData)
                batch = [.. _sentData];
            foreach (var data in batch)
                await transport
                    .SendCanonicalRelocationDataAsync(targetNodeRid, data, cancellationToken)
                    .ConfigureAwait(false);
        }
        await transport
            .SendCanonicalRelocationCutoverAsync(targetNodeRid, _cutover, cancellationToken)
            .ConfigureAwait(false);
        CutoverSendSubmitted.TrySetResult();
    }

    internal async ValueTask SendBoundaryRecordBeforeCutoverAsync(
        params ZLinkServiceWireCodec.FrozenRecord[] frozen
    )
    {
        var transport =
            _transport ?? throw new InvalidOperationException("No cutover transport was captured.");
        var cutover = _cutover ?? throw new InvalidOperationException("No cutover was captured.");
        Assert.False(ReleaseCutoverSend.Task.IsCompleted);
        Assert.Equal(0UL, cutover.BoundaryRecordCount);
        var records = frozen
            .Select(record => new ZLinkServiceWireCodec.RelocationDataRecord(
                cutover.RelocationId,
                cutover.TargetAttemptGeneration,
                cutover.Coordinator,
                cutover.SenderRole,
                cutover.Object,
                record
            ))
            .ToArray();
        var checksum = ZLinkRelocationBoundaryBatch.EncodeAndComputeChecksum(records);
        foreach (var record in records)
            await SendDataAsync(transport, _targetNodeRid, record, CancellationToken.None);
        _cutover = cutover with
        {
            BoundaryRecordCount = checked((ulong)records.Length),
            BoundaryChecksumCrc32c = checksum,
        };
    }

    internal ValueTask ReplayCutoverAsync(CancellationToken cancellationToken) =>
        _transport?.SendCanonicalRelocationCutoverAsync(
            _targetNodeRid,
            _cutover ?? throw new InvalidOperationException("No canonical cutover was captured."),
            cancellationToken
        ) ?? throw new InvalidOperationException("No canonical cutover transport was captured.");

    internal ValueTask DeliverCapturedCutoverAsync(ulong attemptIncrement = 0)
    {
        var cutover = _cutover ?? throw new InvalidOperationException("No cutover was captured.");
        return (
            _target ?? throw new InvalidOperationException("No target was captured.")
        ).CutoverAsync(
            cutover with
            {
                TargetAttemptGeneration = checked(
                    cutover.TargetAttemptGeneration + attemptIncrement
                ),
            },
            cutover.Coordinator.NodeRid,
            CancellationToken.None
        );
    }

    internal Func<ZLinkManagedMeshNode, Task>? BeforeSourceLeaveSubmission { get; set; }
    internal bool DuplicateSourceLeave { get; init; }
    internal Action<Pb.ActorLeft>? InterceptSourceLeave { get; init; }

    internal async ValueTask SendSourceLeaveAsync(
        ZLinkBackendSpotNodeWrapper transport,
        RoutingId sourceNodeRid,
        Pb.ActorLeft command,
        CancellationToken cancellationToken
    )
    {
        if (InterceptSourceLeave is { } intercept)
        {
            intercept(command);
            RecordSourceLeaveSubmission();
            return;
        }
        if (BeforeSourceLeaveSubmission is { } beforeSubmission)
            await beforeSubmission(transport.NativeNode).ConfigureAwait(false);
        await transport
            .SendCanonicalActorLeftAsync(sourceNodeRid, command, cancellationToken)
            .ConfigureAwait(false);
        RecordSourceLeaveSubmission();
        if (DuplicateSourceLeave)
            await transport
                .SendCanonicalActorLeftAsync(sourceNodeRid, command, cancellationToken)
                .ConfigureAwait(false);
    }

    internal void RecordSourceLeaveSubmission()
    {
        _trace.Record("sourceLeaveOneWaySubmitted");
        //  Fixture vocabulary (relocation-behavior-v1.json): the
        //  "sourceMembershipLeaveSubmitted" behavior event is the one-way
        //  OnLeaveActor SUBMISSION (spec 15 §4.2 step 7 orders the submission before
        //  the Join completion callback; the cross-node execution of the
        //  source callback is unordered against target-local completion).
        _trace.Record("sourceMembershipLeaveSubmitted");
        SourceLeaveSubmitted.TrySetResult();
    }

    internal void RecordRemoteSessionPush(RoutingId target, Pb.BoundSessionSend record)
    {
        RemoteSessionPush = record;
        RemoteSessionPushTarget = target;
        RemoteSessionPushSubmitted.TrySetResult();
    }

    internal async ValueTask SendBoundSessionAsync(
        IZLinkBackendBoundSessionSend transport,
        RoutingId target,
        Pb.BoundSessionSend record,
        byte[] frame,
        CancellationToken cancellationToken,
        RoutingId sessionRid
    )
    {
        await transport
            .SendBoundSessionAsync(target, record, frame, cancellationToken, sessionRid)
            .ConfigureAwait(false);
        RecordRemoteSessionPush(target, record);
    }

    internal async ValueTask RouteSessionAsync(
        IZLinkBackendSessionRelocationBarrier transport,
        RoutingId targetNodeRid,
        ZLinkServiceWireCodec.SessionRelocationRouteRecord route,
        CancellationToken cancellationToken
    )
    {
        SessionRoute = route;
        SessionRouteStarted.TrySetResult();
        if (
            OnRouteSessionRelocation?.Invoke(transport, targetNodeRid, route, cancellationToken) is
            { } overridden
        )
        {
            await overridden.ConfigureAwait(false);
        }
        else
        {
            await transport
                .RouteSessionRelocationAsync(targetNodeRid, route, cancellationToken)
                .ConfigureAwait(false);
        }
        SessionRouteCompleted.TrySetResult();
    }

    internal async ValueTask DestroyActorAsync(
        IZLinkBackendSpotNode transport,
        ZLinkBackendActorRef actor,
        TimeSpan timeout,
        CancellationToken cancellationToken
    )
    {
        Interlocked.Increment(ref _activeRollbackDestroyCallbacks);
        try
        {
            var attempt = Interlocked.Increment(ref _targetRollbackDestroyCount);
            TargetRollbackDestroyStarted.TrySetResult();
            if (attempt == 1 && BeforeRollbackDestroy is { } held)
                await held;
            if (attempt == 2)
                RetriedTargetRollbackDestroyStarted.TrySetResult();
            await (
                attempt == 2 && _holdRetriedTargetRollbackDestroy
                    ? ReleaseRetriedTargetRollbackDestroy.Task
                    : ReleaseTargetRollbackDestroy.Task
            ).WaitAsync(cancellationToken);
            await transport
                .DestroyActorAsync(actor, timeout, cancellationToken)
                .ConfigureAwait(false);
            TargetRollbackDestroyCompleted.TrySetResult();
            if (attempt == 2)
                RetriedTargetRollbackDestroyCompleted.TrySetResult();
        }
        finally
        {
            Interlocked.Decrement(ref _activeRollbackDestroyCallbacks);
        }
    }

    private static TaskCompletionSource Signal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private sealed class ReadyGatedCanonicalRelocationTarget(
        ICanonicalRelocationTarget inner,
        CanonicalRelocationTransportProbe probe,
        ZLinkManagedMeshNode node
    ) : ICanonicalRelocationTarget
    {
        public void RetireSourceMembershipNotices(RoutingId sender, ulong senderGeneration) =>
            inner.RetireSourceMembershipNotices(sender, senderGeneration);

        public bool TrySubmitSourceMembershipLeave(
            RoutingId sender,
            ulong senderGeneration,
            Pb.ActorLeft command
        ) => inner.TrySubmitSourceMembershipLeave(sender, senderGeneration, command);

        public ValueTask<Func<ValueTask>?> ClaimJoinPreparationAsync(
            ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
            RoutingId authenticatedSourceNodeRid,
            Func<TimeProvider, TimeSpan> captureArrival
        ) => inner.ClaimJoinPreparationAsync(prepare, authenticatedSourceNodeRid, captureArrival);

        internal void FailNextNativeReply()
        {
            Interlocked.Exchange(ref probe._failTargetReadyOnce, 1);
            node.NativeTerminalReplySubmitOverride = (_, command) =>
            {
                if (
                    command != WireCommand.RelocationReady
                    || Interlocked.Exchange(ref probe._failTargetReadyOnce, 0) == 0
                )
                    return null;
                probe.TargetReadyFailureInjected.TrySetResult();
                return SubmitResult.Terminated;
            };
        }

        public async ValueTask<ZLinkServiceWireCodec.RelocationReadyRecord> PrepareAsync(
            ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
            ZLinkRelocationEnvelope envelope,
            RoutingId authenticatedSourceNodeRid,
            ZLinkCanonicalRelocationPreparationLease lease,
            CancellationToken cancellationToken
        )
        {
            var call = Interlocked.Increment(ref probe._targetPrepareCallCount);
            probe._prepareSourceNodeRid = authenticatedSourceNodeRid;
            ZLinkServiceWireCodec.RelocationReadyRecord ready;
            try
            {
                ready = await inner
                    .PrepareAsync(
                        prepare,
                        envelope,
                        authenticatedSourceNodeRid,
                        lease,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }
            catch (ZLinkFrameworkException exception)
                when (call > 1 && exception.Kind == ZLinkFrameworkErrorKind.Unavailable)
            {
                probe.DuplicateTargetPrepareRejected.TrySetResult();
                throw;
            }
            if (
                node.NativeTerminalReplySubmitOverride is null
                && Interlocked.Exchange(ref probe._failTargetReadyOnce, 0) != 0
            )
            {
                probe.TargetReadyFailureInjected.TrySetResult();
                throw new IOException("Injected READY terminal failure.");
            }
            probe.TargetPreparedBeforeReadySend.TrySetResult();
            var readyTerminal = await Task.WhenAny(
                    probe.ReleaseTargetReadySend.Task,
                    probe.FailHeldTargetReadySend.Task
                )
                .WaitAsync(cancellationToken);
            if (ReferenceEquals(readyTerminal, probe.FailHeldTargetReadySend.Task))
                throw new IOException("Injected held READY terminal failure.");
            return ready;
        }

        public void ReadySubmitted(
            ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
            RoutingId authenticatedSourceNodeRid
        ) => inner.ReadySubmitted(prepare, authenticatedSourceNodeRid);

        public void ReadySubmissionFailed(
            ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
            RoutingId authenticatedSourceNodeRid
        ) => inner.ReadySubmissionFailed(prepare, authenticatedSourceNodeRid);

        public ValueTask AbortPreparedAsync(
            ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
            RoutingId authenticatedSourceNodeRid
        ) => AbortAsync(prepare, authenticatedSourceNodeRid);

        private async ValueTask AbortAsync(
            ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
            RoutingId authenticatedSourceNodeRid
        )
        {
            var call = Interlocked.Increment(ref probe._targetAbortCallCount);
            if (call == 1)
                probe.TargetAbortCallStarted.TrySetResult();
            if (call == 1 && probe._holdTargetAbortRegistration)
                await probe.ReleaseTargetAbortRegistration.Task;
            await inner
                .AbortPreparedAsync(prepare, authenticatedSourceNodeRid)
                .ConfigureAwait(false);
            probe.TargetPrepareAborted.TrySetResult();
        }

        public ValueTask StageDataAsync(
            ZLinkServiceWireCodec.RelocationDataRecord data,
            RoutingId authenticatedSourceNodeRid,
            CancellationToken cancellationToken
        ) => inner.StageDataAsync(data, authenticatedSourceNodeRid, cancellationToken);

        public async ValueTask CutoverAsync(
            ZLinkServiceWireCodec.RelocationCutoverRecord cutover,
            RoutingId authenticatedSourceNodeRid,
            CancellationToken cancellationToken
        )
        {
            try
            {
                await inner.CutoverAsync(cutover, authenticatedSourceNodeRid, cancellationToken);
                probe.TargetCutoverFailure.TrySetResult(null);
                if (!probe.TargetCutoverCompleted.TrySetResult())
                    probe.DuplicateTargetCutoverReturned.TrySetResult();
            }
            catch (Exception failure)
            {
                probe.TargetCutoverFailure.TrySetResult(failure);
                throw;
            }
        }
    }
}

internal sealed class ProbedBackendAdapterFactory(
    IZLinkBackendAdapterFactory inner,
    CanonicalRelocationTransportProbe probe,
    RouteChangeProxy? routeProxy
) : IZLinkBackendAdapterFactory
{
    public IZLinkBackendRuntimeContext CreateRuntimeContext() =>
        new ProbedBackendRuntimeContext(inner.CreateRuntimeContext(), probe, routeProxy);

    public IZLinkMonitoringBackendAdapter CreateMonitoringAdapter() =>
        inner.CreateMonitoringAdapter();
}

internal sealed class ProbedBackendRuntimeContext(
    IZLinkBackendRuntimeContext inner,
    CanonicalRelocationTransportProbe probe,
    RouteChangeProxy? routeProxy
) : IZLinkBackendRuntimeContext
{
    private IZLinkBackendSpotNode? _innerSpotNode;
    private IZLinkBackendSpotNode? _probedSpotNode;

    public void ConfigureCoreHwm(
        AutoHwmProfile profile,
        ulong memoryLimitBytes,
        ulong budgetBytes
    ) => inner.ConfigureCoreHwm(profile, memoryLimitBytes, budgetBytes);

    public CoreHwmBudgetSnapshot GetCoreHwmBudgetSnapshot() => inner.GetCoreHwmBudgetSnapshot();

    public void ResetCoreHwmBudgetMetrics() => inner.ResetCoreHwmBudgetMetrics();

    public void ConfigureApplicationJobQueue(
        Zlink.Framework.Runtime.Dispatch.ZLinkApplicationJobQueue applicationJobQueue
    ) => inner.ConfigureApplicationJobQueue(applicationJobQueue);

    public IDealerSocket CreateDealerSocket() => inner.CreateDealerSocket();

    public IRouterSocket CreateRouterSocket() => inner.CreateRouterSocket();

    public void Shutdown() => inner.Shutdown();

    public IPubSocket CreatePublisherSocket() => inner.CreatePublisherSocket();

    public ISubSocket CreateSubscriberSocket() => inner.CreateSubscriberSocket();

    public IZLinkBackendSpotNode CreateSpotNode(string meshName)
    {
        _innerSpotNode = inner.CreateSpotNode(meshName);
        _probedSpotNode = ProbedBackendSpotNode.Create(_innerSpotNode, probe, routeProxy);
        return _probedSpotNode;
    }

    public IZLinkBackendStreamSocket CreateStreamSocket(
        string standaloneMeshName,
        IZLinkBackendSpotNode? actorDispatchNode = null
    ) =>
        inner.CreateStreamSocket(
            standaloneMeshName,
            ReferenceEquals(actorDispatchNode, _probedSpotNode) ? _innerSpotNode : actorDispatchNode
        );

    public ValueTask DisposeAsync() => inner.DisposeAsync();
}

internal interface IProbedBackendSpotNode
    : IZLinkBackendSpotNode,
        IZLinkBackendRelocationReplyRelay,
        IZLinkBackendCanonicalRelocation,
        IZLinkBackendSessionRelocationBarrier,
        IZLinkBackendAuthorityObserver,
        IZLinkBackendRequestSourceFenceObserver,
        IZLinkBackendLocalActorAuthorityReader,
        IZLinkBackendActorMessageFollowIngress,
        IZLinkBackendMessageFollowNotifications,
        IZLinkBackendBoundSessionReplacementNotifications,
        IZLinkBackendBoundSessionSend,
        IZLinkBackendBoundSessionBind;

internal interface IActorJoinProbedBackendSpotNode
    : IProbedBackendSpotNode,
        IZLinkBackendCanonicalActorJoin;

internal class ProbedBackendSpotNode : DispatchProxy
{
    private object _target = null!;
    private CanonicalRelocationTransportProbe _probe = null!;
    private RouteChangeProxy? _routeProxy;

    internal ZLinkManagedMeshNode NativeNode => ((ZLinkBackendSpotNodeWrapper)_target).NativeNode;
    internal ZLinkMeshDispatchPump Pump => ((ZLinkBackendSpotNodeWrapper)_target).Pump;

    internal static IZLinkBackendSpotNode Create(
        IZLinkBackendSpotNode target,
        CanonicalRelocationTransportProbe probe,
        RouteChangeProxy? routeProxy
    )
    {
        var proxy = probe.OnCanonicalActorJoinSubmitted is null
            ? Create<IProbedBackendSpotNode, ProbedBackendSpotNode>()
            : Create<IActorJoinProbedBackendSpotNode, ProbedBackendSpotNode>();
        var state = (ProbedBackendSpotNode)(object)proxy;
        state._target = target;
        state._probe = probe;
        state._routeProxy = routeProxy;
        return proxy;
    }

    protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
    {
        ArgumentNullException.ThrowIfNull(targetMethod);
        args ??= [];
        var canonical = (IZLinkBackendCanonicalRelocation)_target;
        if (
            targetMethod.Name
            == nameof(IZLinkBackendCanonicalRelocation.SetCanonicalRelocationTarget)
        )
        {
            canonical.SetCanonicalRelocationTarget(
                _probe.WrapTarget(
                    (ICanonicalRelocationTarget)args[0]!,
                    ((ZLinkBackendSpotNodeWrapper)_target).NativeNode
                )
            );
            return null;
        }
        if (
            targetMethod.Name
            == nameof(IZLinkBackendCanonicalRelocation.PrepareCanonicalRelocationAsync)
        )
            return _probe.PrepareAsync(
                canonical,
                (RoutingId)args[0]!,
                (ZLinkServiceWireCodec.RelocationPrepareRecord)args[1]!,
                (ZLinkRelocationTransferPayload)args[2]!,
                (TimeSpan)args[3]!,
                (CancellationToken)args[4]!,
                (ZLinkRequestAdmission?)args[5]
            );
        if (
            targetMethod.Name
            == nameof(IZLinkBackendCanonicalRelocation.SendCanonicalRelocationDataAsync)
        )
            return _probe.SendDataAsync(
                canonical,
                (RoutingId)args[0]!,
                (ZLinkServiceWireCodec.RelocationDataRecord)args[1]!,
                (CancellationToken)args[2]!
            );
        if (
            targetMethod.Name
            == nameof(IZLinkBackendCanonicalRelocation.SendCanonicalRelocationCutoverAsync)
        )
            return _probe.SendCutoverAsync(
                canonical,
                (RoutingId)args[0]!,
                (ZLinkServiceWireCodec.RelocationCutoverRecord)args[1]!,
                (CancellationToken)args[2]!
            );
        if (targetMethod.Name == nameof(IZLinkBackendBoundSessionSend.SendBoundSessionAsync))
            return _probe.SendBoundSessionAsync(
                (IZLinkBackendBoundSessionSend)_target,
                (RoutingId)args[0]!,
                (Pb.BoundSessionSend)args[1]!,
                (byte[])args[2]!,
                (CancellationToken)args[3]!,
                (RoutingId)args[4]!
            );
        if (
            targetMethod.Name
            == nameof(IZLinkBackendSessionRelocationBarrier.RouteSessionRelocationAsync)
        )
            return _probe.RouteSessionAsync(
                (IZLinkBackendSessionRelocationBarrier)_target,
                (RoutingId)args[0]!,
                (ZLinkServiceWireCodec.SessionRelocationRouteRecord)args[1]!,
                (CancellationToken)args[2]!
            );
        if (targetMethod.Name == nameof(IZLinkBackendSpotNode.DestroyActorAsync))
            return _probe.DestroyActorAsync(
                (IZLinkBackendSpotNode)_target,
                (ZLinkBackendActorRef)args[0]!,
                (TimeSpan)args[1]!,
                (CancellationToken)args[2]!
            );
        if (
            targetMethod.Name
            == nameof(IZLinkBackendSessionRelocationBarrier.CompleteSessionRelocation)
        )
            _probe.OnSessionRelocationCompleted?.Invoke(
                ((IZLinkBackendSpotNode)_target).RoutingId,
                (Guid)args[0]!
            );

        if (
            targetMethod.Name
            == nameof(IZLinkBackendCanonicalRelocation.SendCanonicalActorLeftAsync)
        )
            return _probe.SendSourceLeaveAsync(
                (ZLinkBackendSpotNodeWrapper)_target,
                (RoutingId)args[0]!,
                (Pb.ActorLeft)args[1]!,
                (CancellationToken)args[2]!
            );

        try
        {
            if (targetMethod.Name == nameof(IZLinkBackendSpotNode.CloseUserSpotAsync))
                _probe.OnUserSpotClose?.Invoke((RoutingId)args[0]!, (UserSpotCloseFence)args[1]!);
            var result = targetMethod.Invoke(_target, args);
            if (
                targetMethod.Name
                    == nameof(IZLinkBackendCanonicalActorJoin.RequestCanonicalActorJoin)
                && result is true
            )
                _probe.OnCanonicalActorJoinSubmitted?.Invoke();
            // Publish the real proxy endpoint before startup claims the descriptor.
            if (targetMethod.Name == nameof(IZLinkBackendSpotNode.Start) && _routeProxy is not null)
            {
                var node = (IZLinkBackendSpotNode)_target;
                _routeProxy.ForwardTo(node.MeshStatus().LocalEndpoint);
                node.SetRouterAdvertisedEndpoint(_routeProxy.Endpoint);
            }
            if (result is ZLinkSpotNodeStatus status && _routeProxy is not null)
                return status with { LocalEndpoint = _routeProxy.Endpoint };
            if (
                targetMethod.Name == nameof(IZLinkBackendBoundSessionSend.SendBoundSession)
                && result is SubmitResult.Ok
            )
                _probe.RecordRemoteSessionPush((RoutingId)args[0]!, (Pb.BoundSessionSend)args[1]!);
            return result;
        }
        catch (TargetInvocationException error) when (error.InnerException is { } inner)
        {
            ExceptionDispatchInfo.Capture(inner).Throw();
            throw;
        }
    }
}

internal sealed class RelocationBehaviorSessionHandlers : IZLinkSessionHandlerRegistry
{
    public void AddHandler<THandler>()
        where THandler : class { }

    public void AddHandler<THandler>(string packetName)
        where THandler : class { }

    public ValueTask<bool> TryHandleAsync(
        ZLinkSessionDispatchContext dispatch,
        ZLinkMessage payload,
        CancellationToken cancellationToken = default
    ) => ValueTask.FromResult(false);
}

internal sealed class RelocationBehaviorStream(RoutingId routingId) : IZLinkStream
{
    private int _writeCount;

    internal int WriteCount => Volatile.Read(ref _writeCount);

    internal TaskCompletionSource FirstWrite { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    public string SessionId { get; } = routingId.ToHex();

    public RoutingId? RoutingId { get; } = routingId;

    public string? LocalAddr => null;

    public string? RemoteAddr => null;

    public bool Write(ZLinkMessage payload, SendFlags flags = SendFlags.None)
    {
        var frame = payload.Decode<byte[]>();
        if (ZLinkStreamFrameCodec.TryDecode(frame, out var headerBytes, out _))
        {
            var header = ZLinkStreamProtocolDefaults.DecodeHeader(headerBytes.ToArray());
            if (header.Kind == ZlinkStreamMessageKind.Control)
                return true;
        }
        Interlocked.Increment(ref _writeCount);
        FirstWrite.TrySetResult();
        return true;
    }

    public ValueTask CloseAsync() => ValueTask.CompletedTask;
}

internal static class RelocationBehaviorListExtensions
{
    internal static int IndexOf(this IReadOnlyList<string> values, string value)
    {
        for (var index = 0; index < values.Count; index++)
            if (string.Equals(values[index], value, StringComparison.Ordinal))
                return index;
        return -1;
    }
}
