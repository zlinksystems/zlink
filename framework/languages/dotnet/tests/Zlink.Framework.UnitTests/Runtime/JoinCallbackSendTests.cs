using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Streams;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class JoinCallbackSendTests
{
    [Theory]
    [InlineData(ZLinkDiagnosticsLevel.Normal)]
    [InlineData(ZLinkDiagnosticsLevel.Off)]
    public async Task Committed_join_lifecycle_failure_reports_original_exception(
        ZLinkDiagnosticsLevel diagnosticsLevel
    )
    {
        var actorId = $"join-failure-{Guid.NewGuid():N}";
        var errors =
            new System.Collections.Concurrent.ConcurrentQueue<System.Diagnostics.Activity>();
        var reportedError = new TaskCompletionSource<System.Diagnostics.Activity>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var listener = new System.Diagnostics.ActivityListener
        {
            ShouldListenTo = source => source.Name == ZLinkTelemetry.ActivitySourceName,
            Sample = (
                ref System.Diagnostics.ActivityCreationOptions<System.Diagnostics.ActivityContext> _
            ) => System.Diagnostics.ActivitySamplingResult.AllData,
            ActivityStopped = activity =>
            {
                if (
                    activity.GetTagItem(ZLinkTraceFormat.ActorIdField)?.ToString() == actorId
                    && activity.GetTagItem(ZLinkTraceFormat.ErrorTypeField) is not null
                )
                {
                    errors.Enqueue(activity);
                    reportedError.TrySetResult(activity);
                }
            },
        };
        System.Diagnostics.ActivitySource.AddActivityListener(listener);
        var trace = new RelocationBehaviorTrace();
        trace.ReleaseJoinHandler.SetResult();
        trace.ReleaseSourceLeave.SetResult();
        trace.ReleaseTargetLifecycle.SetResult();
        trace.OnTargetJoined = _ =>
            throw new InvalidOperationException("target lifecycle sentinel");
        var store = new RecordingLocationStore(new ZLinkInMemoryLocationStore(), trace);
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            registerTargetSpot: false
        );
        source.Runtime.Registration.DispatchOptions.Diagnostics.SetLevel(
            ZLinkDiagnosticsLevel.Normal
        );
        _ = await source
            .Services.GetRequiredService<IZLinkActorManager>()
            .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Request(new BehaviorCreate(7))
            .Async();
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            registerTargetSpot: true
        );
        target.Runtime.Registration.DispatchOptions.Diagnostics.SetLevel(diagnosticsLevel);
        var spot = await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate($"failure-spot-{Guid.NewGuid():N}", RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Async();
        _ = await source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new BeginBehaviorJoin(spot.Spot.SpotId))
            .Async<BehaviorAck>();
        var publicJoinCompleted = trace.WaitAsync("publicJoinCompleted");
        if (diagnosticsLevel == ZLinkDiagnosticsLevel.Off)
        {
            await publicJoinCompleted;
            Assert.IsType<ZLinkActorJoinCompletion.Accepted>(
                Assert.Single(trace.JoinCompletions).Completion
            );
            global::Zlink.Framework.UnitTests.MessageFlowDeliveryTests.WaitForDelivery();
            Assert.Empty(errors);
            return;
        }
        await Task.WhenAll(publicJoinCompleted, reportedError.Task)
            .WaitAsync(TimeSpan.FromSeconds(15));
        Assert.IsType<ZLinkActorJoinCompletion.Accepted>(
            Assert.Single(trace.JoinCompletions).Completion
        );
        var error = await reportedError.Task;
        Assert.Equal(
            nameof(InvalidOperationException),
            error.GetTagItem(ZLinkTraceFormat.ErrorTypeField)?.ToString()
        );
        Assert.Equal(
            "target lifecycle sentinel",
            error.GetTagItem(ZLinkTraceFormat.ErrorMessageField)?.ToString()
        );
    }

    [Fact]
    public async Task Preserve_after_relay_readiness_releases_source_session_seal_without_completion()
    {
        using var flowListener = Environment.GetEnvironmentVariable(
            RelocationBehaviorHost.FlowPathEnvironmentVariable
        )
            is { } flowPath
            ? new TestHostMessageFlowListener(flowPath)
            : null;
        var trace = new RelocationBehaviorTrace();
        trace.ReleaseJoinHandler.SetResult();
        trace.ReleaseSourceLeave.SetResult();
        trace.ReleaseTargetLifecycle.SetResult();
        var transport = new CanonicalRelocationTransportProbe(trace);
        transport.ReleasePrepareCall.SetResult();
        // Both nodes also compare the Join deadline with the real UTC time.
        var clock = new ControllableTimeProvider(DateTimeOffset.UtcNow);
        var joinTimeout = TimeSpan.FromSeconds(15);
        var store = new RecordingLocationStore(new ZLinkInMemoryLocationStore(), trace);
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            registerTargetSpot: false,
            canonicalTransportProbe: transport,
            timeProvider: clock,
            locationTimeProvider: TimeProvider.System
        );
        var actorId = $"join-preserve-session-{Guid.NewGuid():N}";
        trace.ActorId = actorId;
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Async()
        );
        var session = new ZLinkSessionContext(
            source.Runtime,
            new RelocationBehaviorStream(RoutingId.From("preserved-session")),
            new RelocationBehaviorSessionHandlers(),
            static () => ValueTask.CompletedTask,
            static _ => ValueTask.CompletedTask
        );
        await session.Actors.BindAsync(created.Actor);
        Assert.True(source.Runtime.TryGetActorState(actorId, out var state));
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            registerTargetSpot: true,
            canonicalTransportProbe: transport,
            timeProvider: clock,
            locationTimeProvider: TimeProvider.System
        );
        var spot = await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate($"preserved-spot-{Guid.NewGuid():N}", RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Async();
        Assert.Equal(target.LocalNodeRid, spot.Spot.NodeRid);
        try
        {
            _ = await source
                .Services.GetRequiredService<IZLinkActorClient>()
                .RequestToActor(actorId, new BeginBehaviorJoin(spot.Spot.SpotId, joinTimeout))
                .Async<BehaviorAck>();
            await transport.CutoverSendStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var handoffId = transport.RelocationId.ToString("N");
            Assert.True(state.TryGetSourceSessionRelocation(handoffId, out _));
            // Keep CUTOVER pending until this Join's deadline makes the source
            // execute its own Preserve fence. A foreign Preserve is not its terminal.
            var barrier = state.ReserveHandoffRestoreBarrier();
            clock.Advance(joinTimeout);
            using var drained = await barrier
                .ClaimAsync()
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            var completion = Assert.Single(trace.JoinCompletions);
            Assert.Equal("source", completion.Node);
            var failed = Assert.IsType<ZLinkActorJoinCompletion.Failed>(completion.Completion);
            Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, failed.Kind);
            Assert.False(state.TryGetSourceSessionRelocation(handoffId, out _));
        }
        finally
        {
            transport.ReleaseCutoverSend.TrySetResult();
        }
    }

    [Fact]
    public async Task Source_settlement_after_target_commit_and_destroy_has_no_public_failure()
    {
        var actorId = $"join-deleted-target-{Guid.NewGuid():N}";
        var authorityKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
        var storeKey = ZLinkProviderLocationRepository.AuthorityMetaKey(authorityKey);
        var trace = new RelocationBehaviorTrace { ActorId = actorId };
        trace.ReleaseJoinHandler.SetResult();
        trace.ReleaseSourceLeave.SetResult();
        trace.ReleaseTargetLifecycle.SetResult();
        var transport = new CanonicalRelocationTransportProbe(trace);
        transport.ReleasePrepareCall.SetResult();
        transport.ReleaseCutoverSend.SetResult();
        var readAllowed = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var missingObserved = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var innerStore = new ZLinkInMemoryLocationStore();
        var sourceStore = new RecordingLocationStore(innerStore, trace)
        {
            BeforeReadAsync = (key, token) =>
                key == storeKey && transport.CutoverSendStarted.Task.IsCompleted
                    ? new ValueTask(readAllowed.Task.WaitAsync(token))
                    : ValueTask.CompletedTask,
        };
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            sourceStore,
            registerTargetSpot: false,
            pollingInterval: TimeSpan.FromSeconds(1),
            canonicalTransportProbe: transport
        );
        var sourceRepository = Assert.IsType<ZLinkProviderLocationRepository>(
            source.Runtime.Registration.Locations.ResolveStore()
        );
        sourceRepository.AuthorityObservedAsync = (key, version) =>
        {
            if (key == authorityKey && version is null && readAllowed.Task.IsCompleted)
                missingObserved.TrySetResult();
            return ValueTask.CompletedTask;
        };
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Async()
        );
        Assert.True(source.Runtime.TryGetActorState(actorId, out var sourceState));
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            innerStore,
            registerTargetSpot: true,
            canonicalTransportProbe: transport
        );
        var spot = await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(
                $"join-deleted-target-spot-{Guid.NewGuid():N}",
                RelocationBehaviorHost.SpotType
            )
            .InMesh(RelocationBehaviorHost.MeshName)
            .Async();
        Assert.NotEqual(created.Actor.NodeRid, spot.Spot.NodeRid);
        try
        {
            _ = await source
                .Services.GetRequiredService<IZLinkActorClient>()
                .RequestToActor(actorId, new BeginBehaviorJoin(spot.Spot.SpotId))
                .Async<BehaviorAck>();
            await transport.CutoverSendStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var settled = sourceState.Handoff.WaitForSourceCompletionAsync(CancellationToken.None);
            await trace.WaitAsync("publicJoinCompleted");
            await trace.WaitAsync("targetLifecycleCompleted");
            Assert.True(target.Runtime.TryGetActorState(actorId, out var targetState));
            await Task.WhenAll(
                    targetState.Handoff.WaitForTargetReplayCompletionAsync(CancellationToken.None),
                    targetState.Handoff.TargetActivation
                )
                .WaitAsync(TimeSpan.FromSeconds(5));
            _ = await target.Runtime.JoinActorEntrySpotAsync(
                Assert.IsType<BehaviorActor>(targetState.Actor),
                ZLinkMessage.Empty,
                operationId: null,
                CancellationToken.None
            );
            var manager = target.Services.GetRequiredService<IZLinkActorManager>();
            var current = Assert.NotNull(await manager.FindAsync(actorId));
            Assert.True(await manager.DestroyAsync(current));
            await ActorDestroyTerminal.WaitAsync(targetState);
            Assert.IsType<ZLinkAuthorityReadResult.Missing>(
                await target
                    .Runtime.Registration.Locations.ResolveStore()!
                    .ReadAuthorityAsync(authorityKey)
            );
            readAllowed.SetResult();
            await missingObserved.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await settled.WaitAsync(TimeSpan.FromSeconds(5));
            var completion = Assert.Single(trace.JoinCompletions);
            Assert.Equal("target", completion.Node);
            Assert.IsType<ZLinkActorJoinCompletion.Accepted>(completion.Completion);
        }
        finally
        {
            readAllowed.TrySetResult();
        }
    }

    [Theory]
    [InlineData("early", 1)]
    [InlineData("late", 1)]
    [InlineData("sender", 0)]
    [InlineData("lifecycle", 0)]
    [InlineData("actor", 0)]
    [InlineData("object", 0)]
    [InlineData("membership", 0)]
    [InlineData("owner", 0)]
    [InlineData("lost", 0)]
    [InlineData("uncommitted", 0)]
    public async Task Missing_authority_uses_the_relocation_source_leave_notice(
        string notice,
        int expectedLeaveCount
    )
    {
        var restoreTimeout = TimeSpan.FromSeconds(2);
        var clock = new ControllableTimeProvider();
        var actorId = $"join-missing-target-{Guid.NewGuid():N}";
        var authorityKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
        var storeKey = ZLinkProviderLocationRepository.AuthorityMetaKey(authorityKey);
        var trace = new RelocationBehaviorTrace { ActorId = actorId };
        trace.ReleaseJoinHandler.SetResult();
        trace.ReleaseSourceLeave.SetResult();
        trace.ReleaseTargetLifecycle.SetResult();

        var commandSent = new TaskCompletionSource<Pb.ActorLeft>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var transport = new CanonicalRelocationTransportProbe(trace)
        {
            InterceptSourceLeave = command => commandSent.TrySetResult(command),
            // The wire receiver uses UTC. Translate the remaining source budget to its clock.
            Command40DeadlineOverride = () =>
                checked(
                    (ulong)
                        (
                            DateTimeOffset.UtcNow + (restoreTimeout - clock.GetElapsedTime(0))
                        ).ToUnixTimeMilliseconds()
                ),
        };
        transport.ReleasePrepareCall.SetResult();
        var readAllowed = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var missingObserved = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var store = new ZLinkInMemoryLocationStore();
        var sourceStore = new RecordingLocationStore(store, trace)
        {
            BeforeReadAsync = (key, token) =>
                key == storeKey && transport.CutoverSendStarted.Task.IsCompleted
                    ? new ValueTask(readAllowed.Task.WaitAsync(token))
                    : ValueTask.CompletedTask,
        };
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            sourceStore,
            registerTargetSpot: false,
            canonicalTransportProbe: transport,
            timeProvider: clock,
            locationTimeProvider: TimeProvider.System
        );
        var sourceRepository = Assert.IsType<ZLinkProviderLocationRepository>(
            source.Runtime.Registration.Locations.ResolveStore()
        );
        sourceRepository.AuthorityObservedAsync = (key, version) =>
        {
            if (key == authorityKey && version is null && readAllowed.Task.IsCompleted)
                missingObserved.TrySetResult();
            return ValueTask.CompletedTask;
        };
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Async()
        );
        var original = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await sourceRepository.ReadAuthorityAsync(authorityKey)
        );
        Assert.True(source.Runtime.TryGetActorState(actorId, out var sourceState));
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            registerTargetSpot: true,
            canonicalTransportProbe: transport,
            timeProvider: clock,
            locationTimeProvider: TimeProvider.System
        );
        var spot = await target
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate($"join-missing-spot-{Guid.NewGuid():N}", RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Async();
        Assert.Equal(target.LocalNodeRid, spot.Spot.NodeRid);
        var targetRepository = target.Runtime.Registration.Locations.ResolveStore()!;
        var sessions = source.Runtime._actorSessionManager;
        var targetGeneration = target
            .Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
            .StartupState!.Descriptor.LifecycleGeneration;

        try
        {
            var sourceNode = source
                .Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
                .Node;
            using var routeDeadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            var route = sourceNode.ObservePeerRoute(target.LocalNodeRid, targetGeneration);
            while (route.ReadyGeneration == 0)
            {
                await route.Changed.WaitAsync(routeDeadline.Token);
                route = sourceNode.ObservePeerRoute(target.LocalNodeRid, targetGeneration);
            }

            _ = await source
                .Services.GetRequiredService<IZLinkActorClient>()
                .RequestToActor(actorId, new BeginBehaviorJoin(spot.Spot.SpotId, restoreTimeout))
                .Async<BehaviorAck>();
            var cutoverStarted = transport.CutoverSendStarted.Task;
            var joinCompleted = trace.ObserveAsync("publicJoinCompleted");
            var first = await Task.WhenAny(cutoverStarted, joinCompleted)
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(
                first == cutoverStarted,
                $"Join completed before cutover: {string.Join(", ", trace.JoinCompletions)}"
            );
            var settled = sourceState.Handoff.WaitForSourceCompletionAsync(CancellationToken.None);
            if (notice == "uncommitted")
            {
                // Leave the cutover unsent and delete the captured source row.
                var captured = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                    await targetRepository.ReadAuthorityAsync(authorityKey)
                );
                Assert.Equal(
                    original.Snapshot.AuthorityOwnerGeneration,
                    captured.Snapshot.AuthorityOwnerGeneration
                );
                Assert.IsType<ZLinkAuthorityCompareExchangeResult.Deleted>(
                    await targetRepository.CompareExchangeAuthorityAsync(
                        authorityKey,
                        captured.Snapshot.StoreVersion,
                        new ZLinkAuthorityMutation.Delete()
                    )
                );
            }
            else
            {
                var firstPoll = TimeSpan.FromMilliseconds(10);
                var pollScheduled = clock.WaitForNextTimerAsync(firstPoll);
                transport.ReleaseCutoverSend.SetResult();
                await pollScheduled.WaitAsync(TimeSpan.FromSeconds(5));
                clock.AdvanceMonotonic(firstPoll);
                await trace.WaitAsync("publicJoinCompleted");
                await trace.WaitAsync("targetLifecycleCompleted");
                Assert.True(target.Runtime.TryGetActorState(actorId, out var targetState));
                await Task.WhenAll(
                        targetState.Handoff.WaitForTargetReplayCompletionAsync(
                            CancellationToken.None
                        ),
                        targetState.Handoff.TargetActivation
                    )
                    .WaitAsync(TimeSpan.FromSeconds(5));
                var cleanupJoin = await target.Runtime.JoinActorEntrySpotAsync(
                    target.LocalNodeRid,
                    Assert.IsType<BehaviorActor>(targetState.Actor),
                    ZLinkMessage.Empty,
                    CancellationToken.None
                );
                Assert.IsType<ZLinkActorJoinResult.Accepted>(cleanupJoin);
                var manager = target.Services.GetRequiredService<IZLinkActorManager>();
                var current = Assert.NotNull(await manager.FindAsync(actorId));
                Assert.True(await manager.DestroyAsync(current));
                await ActorDestroyTerminal.WaitAsync(targetState);

                var command = await commandSent.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.True(
                    command.CurrentAuthorityOwnerGeneration
                        > original.Snapshot.AuthorityOwnerGeneration
                );
                if (notice == "late")
                {
                    var waitingForEvidence = clock.WaitForNextTimerAsync(
                        restoreTimeout - firstPoll
                    );
                    readAllowed.SetResult();
                    await missingObserved.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    await waitingForEvidence.WaitAsync(TimeSpan.FromSeconds(5));
                    clock.AdvanceMonotonic(TimeSpan.FromTicks(1));
                }
                var sender =
                    notice == "sender" ? RoutingId.From("unrelated-node") : target.LocalNodeRid;
                var generation = notice == "lifecycle" ? targetGeneration + 1 : targetGeneration;
                command = command.Clone();
                switch (notice)
                {
                    case "actor":
                        command.ActorId = "other";
                        break;
                    case "object":
                        command.ActorObjectGeneration++;
                        break;
                    case "membership":
                        command.PreviousMembershipSpotId = "other";
                        command.PreviousMembershipSpotObjectGeneration = 1;
                        break;
                    case "owner":
                        command.CurrentAuthorityOwnerGeneration = original
                            .Snapshot
                            .AuthorityOwnerGeneration;
                        break;
                }
                if (notice != "lost")
                {
                    await sessions.SubmitSourceMembershipLeaveAsync(sender, generation, command);
                    await sessions.SubmitSourceMembershipLeaveAsync(sender, generation, command);
                }
            }

            Assert.IsType<ZLinkAuthorityReadResult.Missing>(
                await targetRepository.ReadAuthorityAsync(authorityKey)
            );
            readAllowed.TrySetResult();
            clock.AdvanceMonotonic(restoreTimeout);
            await missingObserved.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await settled.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(sourceState.Handoff.CapturesSourceIngress);
            Assert.False(sourceState.Handoff.IsSourceMigrationInProgress);
            Assert.Equal(0, await sessions._actorSessions.CountSourceMembershipNoticesAsync());
            var sourceRef = new ZLinkBackendActorRef(
                created.Actor.NodeRid,
                actorId,
                original.Snapshot.ObjectGeneration
            );
            Assert.Null(sourceState.Handoff.RouteFrame(null, sourceRef).MessageFollowRoute);
            Assert.DoesNotContain(
                trace.JoinCompletions,
                completion => completion.Completion is ZLinkActorJoinCompletion.Failed
            );
            if (notice == "uncommitted")
            {
                // 04-relocation-flow.ko.md:266 requires cutover before target commit.
                // Cutover is still held at source settlement. After relay-ready acceptance,
                // any public completion belongs to the target (05-spot-actor-membership.ko.md:320-324).
                Assert.Empty(trace.JoinCompletions);
            }
            else
            {
                var completion = Assert.Single(trace.JoinCompletions);
                Assert.Equal("target", completion.Node);
                Assert.IsType<ZLinkActorJoinCompletion.Accepted>(completion.Completion);
            }
            await source
                .Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
                .EntrySpotActivation!.DispatchSubscriptionsAsync(CancellationToken.None)
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(
                expectedLeaveCount,
                trace.Events.Count(e => e == "sourceMembershipLeaveStarted")
            );
        }
        finally
        {
            readAllowed.TrySetResult();
            transport.ReleaseCutoverSend.TrySetResult();
        }
    }

    [Fact]
    public async Task Cross_node_join_tracks_committed_authority_before_target_lifecycle()
    {
        using var flowListener = Environment.GetEnvironmentVariable(
            RelocationBehaviorHost.FlowPathEnvironmentVariable
        )
            is { } flowPath
            ? new TestHostMessageFlowListener(flowPath)
            : null;
        var trace = new RelocationBehaviorTrace();
        trace.ReleaseJoinHandler.SetResult();
        trace.ReleaseSourceLeave.SetResult();
        trace.ReleaseTargetLifecycle.SetResult();
        var locationStore = new RecordingLocationStore(new ZLinkInMemoryLocationStore(), trace);
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            locationStore,
            registerTargetSpot: false
        );
        var actorId = $"join-owner-actor-{Guid.NewGuid():N}";
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Async()
        );
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            locationStore,
            registerTargetSpot: true
        );
        var ownershipUpdate = new TaskCompletionSource<Exception?>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var completionObserved = new TaskCompletionSource<Exception?>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        trace.OnPublicJoinCompleted = async actor =>
        {
            var failure = await Record.ExceptionAsync(async () =>
            {
                var authority = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                    await target
                        .Runtime.Registration.Locations.ResolveStore()!
                        .ReadAuthorityAsync(
                            ZLinkActorAuthorityPayloadCodec.AuthorityKey(actor.ActorId)
                        )
                );
                // Spec 03-spot-actor/05-spot-actor-membership §4.2 step 7: with no
                // accepted requests, steady normalization completes before Accepted.
                Assert.Null(authority.Snapshot.Relocation);
                Assert.False(
                    ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(authority.Snapshot, out _)
                );
                Assert.Equal(target.LocalNodeRid, authority.Snapshot.Allocation.Descriptor.Rid);
                Assert.True(target.Runtime.TryGetActorState(actor.ActorId, out var state));
                Assert.False(state.Handoff.TargetActivation.IsCompleted);
                Assert.Empty(trace.DeliveredMarkers);
            });
            completionObserved.SetResult(failure);
        };
        trace.OnTargetJoined = async actor =>
        {
            var failure = await Record.ExceptionAsync(async () =>
            {
                var authority = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                    await target
                        .Runtime.Registration.Locations.ResolveStore()!
                        .ReadAuthorityAsync(
                            ZLinkActorAuthorityPayloadCodec.AuthorityKey(actor.ActorId)
                        )
                );
                var publication = Assert.IsType<ZLinkAuthorityRelocation>(
                    authority.Snapshot.Relocation
                );
                Assert.Equal(Pb.RelocationPhase.Committed, publication.Phase);
                Assert.True(
                    ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(authority.Snapshot, out _)
                );
                Assert.Equal(target.LocalNodeRid, authority.Snapshot.Allocation.Descriptor.Rid);
                Assert.True(target.Runtime.TryGetActorState(actor.ActorId, out var state));
                var actorRef = Assert.IsType<ZLinkBackendActorRef>(state.NativeActorRef);
                await target.Runtime.LocationLifecycle!.ActorOwnership.PublishActorRefAsync(
                    state.RuntimeActorId,
                    actorRef.ToNative(RelocationBehaviorHost.MeshName)
                );
            });
            ownershipUpdate.SetResult(failure);
        };
        var spot = await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate($"join-owner-spot-{Guid.NewGuid():N}", RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Async();
        Assert.NotEqual(created.Actor.NodeRid, spot.Spot.NodeRid);
        _ = await source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new BeginBehaviorJoin(spot.Spot.SpotId))
            .Async<BehaviorAck>();
        await trace.WaitAsync("publicJoinCompleted");

        Assert.True(ownershipUpdate.Task.IsCompleted);
        Assert.Null(await ownershipUpdate.Task);
        Assert.Null(await completionObserved.Task.WaitAsync(TimeSpan.FromSeconds(5)));
        await locationStore.AssertNoAggregateInventoryAsync();
    }

    [Fact]
    public async Task Ordinary_local_send_is_accepted_and_delivered_without_join()
    {
        const int iterations = 1024;
        const int warmup = iterations;
        var trace = new RelocationBehaviorTrace
        {
            OrdinarySendBatchSize = iterations,
            ConfigureEntry = context =>
                context.Handlers.AddActorPacket<OrdinaryLocalSendHandler, BehaviorActor>(
                    nameof(OrdinaryLocalSend)
                ),
        };
        await using var host = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            new ZLinkInMemoryLocationStore(),
            registerTargetSpot: false
        );
        host.Runtime.Registration.DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Off);
        var actorId = $"ordinary-send-{Guid.NewGuid():N}";
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await host
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Timeout(TimeSpan.FromSeconds(10))
                .Async()
        );
        Assert.Equal(host.LocalNodeRid, created.Actor.NodeRid);
        var client = host.Services.GetRequiredService<IZLinkActorClient>();
        var message = new OrdinaryLocalSend();
        for (var index = 0; index < warmup; index++)
            await client.SendToActor(actorId, message).Async();
        await trace.WaitAsync($"{RelocationBehaviorTrace.OrdinarySendBatchEventPrefix}{warmup}");
        Assert.Equal(warmup, Volatile.Read(ref trace.OrdinarySendCount));

        var submitThread = Environment.CurrentManagedThreadId;
        var totalBefore = GC.GetTotalAllocatedBytes(precise: true);
        long submitBytes = 0;
        var incomplete = 0;
        var callerThreadHops = 0;
        for (var index = 0; index < iterations; index++)
        {
            var callerThread = Environment.CurrentManagedThreadId;
            var threadBefore = GC.GetAllocatedBytesForCurrentThread();
            var send = client.SendToActor(actorId, message).Async();
            submitBytes += GC.GetAllocatedBytesForCurrentThread() - threadBefore;
            if (!send.IsCompletedSuccessfully)
                incomplete++;
            await send;
            if (callerThread != Environment.CurrentManagedThreadId)
                callerThreadHops++;
        }
        var sameSubmitThread = submitThread == Environment.CurrentManagedThreadId;
        await trace.WaitAsync(
            $"{RelocationBehaviorTrace.OrdinarySendBatchEventPrefix}{warmup + iterations}"
        );
        var totalBytes = GC.GetTotalAllocatedBytes(precise: true) - totalBefore;
        Assert.Equal(warmup + iterations, Volatile.Read(ref trace.OrdinarySendCount));
        Assert.Empty(trace.Events.Where(value => value.Contains("Join", StringComparison.Ordinal)));
        if (Environment.GetEnvironmentVariable("ZLINK_LOCAL_SEND_METRICS_PATH") is { } path)
            await File.WriteAllTextAsync(
                path,
                $"iterations={iterations} submitBytesPerMessage={(double)submitBytes / iterations} totalBytesPerMessage={(double)totalBytes / iterations} incomplete={incomplete} callerThreadHops={callerThreadHops} sameSubmitThread={sameSubmitThread}\n"
            );
        if (Environment.GetEnvironmentVariable("ZLINK_LOCAL_SEND_SUBMIT_BASELINE") is { } baseline)
            Assert.True(
                (double)submitBytes / iterations
                    <= double.Parse(baseline, System.Globalization.CultureInfo.InvariantCulture),
                $"Submit allocated {(double)submitBytes / iterations} B/message; baseline {baseline}."
            );
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task OnJoinedActor_send_is_delivered_after_join_completion(bool crossNode)
    {
        using var taskLog = Environment.GetEnvironmentVariable(
            "ZLINK_RELOCATION_TEST_TASK_LOG_PATH"
        )
            is { } taskLogPath
            ? File.CreateText($"{taskLogPath}.{(crossNode ? "cross" : "local")}")
            : null;
        var originalError = Console.Error;
        try
        {
            if (taskLog is not null)
                Console.SetError(TextWriter.Synchronized(taskLog));
            using var flowListener = Environment.GetEnvironmentVariable(
                "ZLINK_RELOCATION_TEST_FLOW_PATH"
            )
                is { } flowPath
                ? new TestHostMessageFlowListener($"{flowPath}.{(crossNode ? "cross" : "local")}")
                : null;
            var trace = new RelocationBehaviorTrace
            {
                ConfigureTarget = context =>
                    context.Handlers.AddActorPacket<JoinCallbackSendHandler, BehaviorActor>(
                        nameof(JoinCallbackSend)
                    ),
            };
            trace.ReleaseJoinHandler.SetResult();
            trace.ReleaseSourceLeave.SetResult();
            trace.ReleaseTargetLifecycle.SetResult();
            var locationStore = new RecordingLocationStore(new ZLinkInMemoryLocationStore(), trace);
            await using var source = await RelocationBehaviorHost.StartAsync(
                "source",
                trace,
                locationStore,
                registerTargetSpot: !crossNode
            );
            var actorId = $"join-callback-actor-{Guid.NewGuid():N}";
            var created = Assert.IsType<ZLinkActorCreateResult.Created>(
                await source
                    .Services.GetRequiredService<IZLinkActorManager>()
                    .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                    .InMesh(RelocationBehaviorHost.MeshName)
                    .Request(new BehaviorCreate(7))
                    .Timeout(TimeSpan.FromSeconds(10))
                    .Async()
            );
            await using var remoteTarget = crossNode
                ? await RelocationBehaviorHost.StartAsync(
                    "target",
                    trace,
                    locationStore,
                    registerTargetSpot: true
                )
                : null;
            var target = remoteTarget ?? source;
            var targetClient = target.Services.GetRequiredService<IZLinkActorClient>();
            trace.OnTargetJoined = async actor =>
            {
                await targetClient.SendToActor(actor.ActorId, new JoinCallbackSend()).Async();
                trace.Record("joinedSendSubmitted");
            };
            var spot = await source
                .Services.GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate(
                    $"join-callback-spot-{Guid.NewGuid():N}",
                    RelocationBehaviorHost.SpotType
                )
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(ZLinkMessage.Empty)
                .Timeout(TimeSpan.FromSeconds(10))
                .Async();
            Assert.Equal(crossNode, created.Actor.NodeRid != spot.Spot.NodeRid);
            _ = await source
                .Services.GetRequiredService<IZLinkActorClient>()
                .RequestToActor(actorId, new BeginBehaviorJoin(spot.Spot.SpotId))
                .Timeout(TimeSpan.FromSeconds(15))
                .Async<BehaviorAck>();
            await trace.WaitAsync("joinedSendSubmitted");
            await trace.WaitAsync("publicJoinCompleted");
            await trace.WaitAsync("joinedSendDelivered");
        }
        finally
        {
            if (taskLog is not null)
            {
                Console.SetError(originalError);
                global::Zlink.Framework.UnitTests.MessageFlowDeliveryTests.WaitForDelivery();
            }
        }
    }
}

internal sealed record JoinCallbackSend;

internal sealed record OrdinaryLocalSend;

internal sealed class OrdinaryLocalSendHandler(RelocationBehaviorTrace trace)
    : IZLinkEntrySpotActorSendHandler<BehaviorEntrySpot, BehaviorActor, OrdinaryLocalSend>
{
    public ValueTask HandleAsync(
        BehaviorEntrySpot spot,
        BehaviorActor actor,
        IZLinkMessageContext context,
        OrdinaryLocalSend message,
        CancellationToken cancellationToken
    )
    {
        var count = Interlocked.Increment(ref trace.OrdinarySendCount);
        if (count % trace.OrdinarySendBatchSize == 0)
            trace.Record($"{RelocationBehaviorTrace.OrdinarySendBatchEventPrefix}{count}");
        return ValueTask.CompletedTask;
    }
}

internal sealed class JoinCallbackSendHandler(RelocationBehaviorTrace trace)
    : IZLinkSpotActorSendHandler<BehaviorTargetSpot, BehaviorActor, JoinCallbackSend>
{
    public ValueTask HandleAsync(
        BehaviorTargetSpot spot,
        BehaviorActor actor,
        IZLinkMessageContext context,
        JoinCallbackSend message,
        CancellationToken cancellationToken
    )
    {
        Assert.Contains("publicJoinCompleted", trace.Events);
        trace.Record("joinedSendDelivered");
        return ValueTask.CompletedTask;
    }
}
