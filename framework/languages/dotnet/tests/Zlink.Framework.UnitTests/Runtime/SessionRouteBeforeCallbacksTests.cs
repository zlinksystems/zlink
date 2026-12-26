using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Systems.Zlink;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Streams;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Streams;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class SessionRouteBeforeCallbacksTests
{
    [Fact]
    public async Task Direct_remote_join_sends_command44_before_callbacks_and_dispatch_opening()
    {
        var trace = new RelocationBehaviorTrace { ExpectedDeliveryNode = "target" };
        var routeGate = Signal();
        var releaseRoute = Signal();
        var eventsAtRouteSend = new List<string>();
        bool? dispatchOpenAtRouteSend = null;
        bool? prefixMergedAtRouteSend = null;
        bool? committedRoutePresentAtSend = null;
        var reportedFailures = new ConcurrentQueue<Exception>();

        var transport = new CanonicalRelocationTransportProbe(trace);
        var locationStore = new RecordingLocationStore(
            new ZLinkInMemoryProviderLocationStore(),
            trace
        );
        var relocationStore = new SynchronizedRelocationStore();
        var actorId = $"route-order-actor-{Guid.NewGuid():N}";
        var targetSpotId = $"route-order-spot-{Guid.NewGuid():N}";
        trace.ActorId = actorId;

        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            locationStore,
            relocationStore,
            registerTargetSpot: false
        );
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(11))
                .Async()
        );
        var (session, stream) = await BindSessionAsync(source, created.Actor);
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            locationStore,
            relocationStore,
            registerTargetSpot: true,
            canonicalTransportProbe: transport
        );
        target.Runtime.ErrorSink.UnhandledCallbackException += reportedFailures.Enqueue;

        transport.OnRouteSessionRelocation = (barrier, ownerRid, route, ct) =>
        {
            var handoffId = DecodeRelocationId(route.RelocationId).ToString("N");
            trace.Record("command44");
            eventsAtRouteSend.AddRange(trace.Events);
            if (target.Runtime.TryGetActorState(actorId, out var targetState))
            {
                prefixMergedAtRouteSend = targetState.Handoff.IsImportedReplayPrepared(handoffId);
                dispatchOpenAtRouteSend = targetState.Handoff.IsTargetDispatchOpen(handoffId);
                committedRoutePresentAtSend = targetState.TryGetCommittedRelocationSessionRoute(
                    handoffId,
                    out _
                );
            }
            routeGate.TrySetResult();
            return new ValueTask(ForwardAfterGateAsync());

            async Task ForwardAfterGateAsync()
            {
                await releaseRoute.Task.WaitAsync(ct);
                await barrier
                    .RouteSessionRelocationAsync(ownerRid, route, ct)
                    .ConfigureAwait(false);
            }
        };

        await WaitForPeersAsync(source, target);
        await CreateTargetSpotAsync(source, target, targetSpotId);

        var join = source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new BeginBehaviorJoin(targetSpotId))
            .Timeout(TimeSpan.FromSeconds(15))
            .Async<BehaviorAck>()
            .AsTask();
        Task<BehaviorAck>? queuedFollowUp = null;
        try
        {
            await trace.WaitAsync("relocationRequested");
            trace.ReleaseJoinHandler.TrySetResult();
            _ = await join.WaitAsync(TimeSpan.FromSeconds(15));

            await routeGate.Task.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.DoesNotContain("targetLifecycleStarted", eventsAtRouteSend);
            Assert.DoesNotContain("targetLifecycleCompleted", eventsAtRouteSend);
            Assert.DoesNotContain("sourceMembershipLeaveSubmitted", eventsAtRouteSend);
            Assert.DoesNotContain("publicJoinCompleted", eventsAtRouteSend);
            Assert.Equal(true, prefixMergedAtRouteSend);
            Assert.Equal(false, dispatchOpenAtRouteSend);
            Assert.Equal(true, committedRoutePresentAtSend);

            // Queue follow-up work before lifecycle callbacks finish and dispatch opens.
            queuedFollowUp = target
                .Services.GetRequiredService<IZLinkActorClient>()
                .RequestToActor(actorId, new BehaviorWork("direct"))
                .Timeout(TimeSpan.FromSeconds(15))
                .Async<BehaviorAck>()
                .AsTask();
            Assert.False(queuedFollowUp.IsCompleted);

            releaseRoute.TrySetResult();
            await trace.WaitAsync("targetLifecycleStarted");
            Assert.False(queuedFollowUp.IsCompleted);
            trace.ReleaseTargetLifecycle.TrySetResult();
            trace.ReleaseSourceLeave.TrySetResult();

            await trace.WaitAsync("publicJoinCompleted");
            var workReply = await queuedFollowUp.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal("direct", workReply.Marker);
            Assert.IsType<ZLinkActorJoinCompletion.Accepted>(
                Assert.Single(trace.JoinCompletions).Completion
            );

            var events = trace.Events.ToArray();
            AssertBefore(events, "command44", "targetLifecycleStarted");
            AssertBefore(events, "command44", "targetLifecycleCompleted");
            AssertBefore(events, "command44", "sourceMembershipLeaveSubmitted");
            AssertBefore(events, "command44", "publicJoinCompleted");
            AssertBefore(events, "command44", "directWorkAdmitted");

            await target.Runtime.WaitForAcceptedActorHandoffsAsync(CancellationToken.None);
            await WaitUntilAsync(() =>
                source.Runtime.TryGetSessionActorBinding(actorId, session, out var binding)
                && binding.AppliedCanonicalRelocationRoute is not null
            );
            Assert.Empty(reportedFailures);
            Assert.NotNull(stream);
        }
        finally
        {
            releaseRoute.TrySetResult();
            trace.ReleaseJoinHandler.TrySetResult();
            trace.ReleaseTargetLifecycle.TrySetResult();
            trace.ReleaseSourceLeave.TrySetResult();
            await join;
            if (queuedFollowUp is not null)
            {
                try
                {
                    _ = await queuedFollowUp;
                }
                catch
                {
                    // Cleanup only; the test body asserts the real outcome.
                }
            }
        }
    }

    [Theory]
    [InlineData("sync")]
    [InlineData("async")]
    [InlineData("invalid-operation")]
    public async Task Direct_remote_join_keeps_accepted_and_opens_dispatch_when_command44_fails(
        string failureKind
    )
    {
        Exception injected = failureKind switch
        {
            "sync" => new InvalidOperationException("sync command 44 failure"),
            "async" => new InvalidOperationException("async command 44 failure"),
            "invalid-operation" => new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                "session relocation owner peer is unavailable",
                ZLinkRetryAdvice.DoNotRetry
            ),
            _ => throw new ArgumentOutOfRangeException(nameof(failureKind)),
        };
        var faultAsynchronously = string.Equals(failureKind, "async", StringComparison.Ordinal);
        var reportedFailures = new ConcurrentQueue<Exception>();
        var trace = new RelocationBehaviorTrace { ExpectedDeliveryNode = "target" };
        trace.ReleaseJoinHandler.SetResult();
        trace.ReleaseTargetLifecycle.SetResult();
        trace.ReleaseSourceLeave.SetResult();

        var transport = new CanonicalRelocationTransportProbe(trace);
        var locationStore = new RecordingLocationStore(
            new ZLinkInMemoryProviderLocationStore(),
            trace
        );
        var relocationStore = new SynchronizedRelocationStore();
        var actorId = $"route-fail-actor-{Guid.NewGuid():N}";
        var targetSpotId = $"route-fail-spot-{Guid.NewGuid():N}";
        trace.ActorId = actorId;

        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            locationStore,
            relocationStore,
            registerTargetSpot: false
        );
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(17))
                .Async()
        );
        _ = await BindSessionAsync(source, created.Actor);
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            locationStore,
            relocationStore,
            registerTargetSpot: true,
            canonicalTransportProbe: transport
        );
        target.Runtime.ErrorSink.UnhandledCallbackException += reportedFailures.Enqueue;

        transport.OnRouteSessionRelocation = (_, _, _, _) =>
        {
            trace.Record("command44-attempt");
            if (!faultAsynchronously)
                throw injected;
            return FaultAsync();

            async ValueTask FaultAsync()
            {
                await Task.Yield();
                throw injected;
            }
        };

        await WaitForPeersAsync(source, target);
        await CreateTargetSpotAsync(source, target, targetSpotId);

        _ = await source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new BeginBehaviorJoin(targetSpotId))
            .Timeout(TimeSpan.FromSeconds(15))
            .Async<BehaviorAck>();

        await trace.WaitAsync("publicJoinCompleted");
        Assert.IsType<ZLinkActorJoinCompletion.Accepted>(
            Assert.Single(trace.JoinCompletions).Completion
        );
        Assert.Contains("command44-attempt", trace.Events);

        var reply = await target
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new BehaviorWork("direct"))
            .Timeout(TimeSpan.FromSeconds(10))
            .Async<BehaviorAck>();
        Assert.Equal("direct", reply.Marker);

        await target.Runtime.WaitForAcceptedActorHandoffsAsync(CancellationToken.None);
        Assert.Contains(injected, reportedFailures);

        var authority = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await new ZLinkProviderLocationRepository(locationStore).ReadAuthorityAsync(
                ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
            )
        );
        Assert.Equal(target.LocalNodeRid, authority.Snapshot.Allocation.Descriptor.Rid);
        Assert.False(
            ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(authority.Snapshot, out _)
        );
    }

    [Fact]
    public async Task Direct_remote_join_joined_callback_exception_is_reported_and_keeps_committed_join()
    {
        var trace = new RelocationBehaviorTrace { ExpectedDeliveryNode = "target" };
        trace.ReleaseJoinHandler.SetResult();
        trace.ReleaseSourceLeave.SetResult();
        var transport = new CanonicalRelocationTransportProbe(trace);
        var locationStore = new RecordingLocationStore(
            new ZLinkInMemoryProviderLocationStore(),
            trace
        );
        var relocationStore = new SynchronizedRelocationStore();
        var actorId = $"route-life-fail-{Guid.NewGuid():N}";
        var targetSpotId = $"route-life-spot-{Guid.NewGuid():N}";
        trace.ActorId = actorId;
        var reportedFailures = new ConcurrentQueue<Exception>();
        var injected = new InvalidOperationException("target joined callback failure");

        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            locationStore,
            relocationStore,
            registerTargetSpot: false
        );
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(23))
                .Async()
        );
        _ = await BindSessionAsync(source, created.Actor);
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            locationStore,
            relocationStore,
            registerTargetSpot: true,
            canonicalTransportProbe: transport
        );
        target.Runtime.ErrorSink.UnhandledCallbackException += reportedFailures.Enqueue;

        await WaitForPeersAsync(source, target);
        await CreateTargetSpotAsync(source, target, targetSpotId);

        _ = await source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new BeginBehaviorJoin(targetSpotId))
            .Timeout(TimeSpan.FromSeconds(15))
            .Async<BehaviorAck>();

        await trace.WaitAsync("targetLifecycleStarted");
        trace.ReleaseTargetLifecycle.TrySetException(injected);
        await trace.WaitAsync("publicJoinCompleted");

        Assert.IsType<ZLinkActorJoinCompletion.Accepted>(
            Assert.Single(trace.JoinCompletions).Completion
        );
        Assert.Contains(injected, reportedFailures);
    }

    [Fact]
    public async Task Direct_remote_join_submits_command44_once_when_send_fails_and_completion_reenters()
    {
        var trace = new RelocationBehaviorTrace { ExpectedDeliveryNode = "target" };
        trace.ReleaseJoinHandler.SetResult();
        trace.ReleaseTargetLifecycle.SetResult();
        trace.ReleaseSourceLeave.SetResult();
        var transport = new CanonicalRelocationTransportProbe(trace);
        var locationStore = new RecordingLocationStore(
            new ZLinkInMemoryProviderLocationStore(),
            trace
        );
        var relocationStore = new SynchronizedRelocationStore();
        var actorId = $"route-once-actor-{Guid.NewGuid():N}";
        var targetSpotId = $"route-once-spot-{Guid.NewGuid():N}";
        trace.ActorId = actorId;
        var reportedFailures = new ConcurrentQueue<Exception>();
        var routeAttempts = 0;
        var injected = new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.InvalidOperation,
            "missing session owner peer",
            ZLinkRetryAdvice.DoNotRetry
        );
        string? observedHandoffId = null;

        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            locationStore,
            relocationStore,
            registerTargetSpot: false
        );
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(29))
                .Async()
        );
        _ = await BindSessionAsync(source, created.Actor);
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            locationStore,
            relocationStore,
            registerTargetSpot: true,
            canonicalTransportProbe: transport
        );
        target.Runtime.ErrorSink.UnhandledCallbackException += reportedFailures.Enqueue;

        transport.OnRouteSessionRelocation = (_, _, route, _) =>
        {
            observedHandoffId = DecodeRelocationId(route.RelocationId).ToString("N");
            Interlocked.Increment(ref routeAttempts);
            throw injected;
        };

        await WaitForPeersAsync(source, target);
        await CreateTargetSpotAsync(source, target, targetSpotId);

        _ = await source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new BeginBehaviorJoin(targetSpotId))
            .Timeout(TimeSpan.FromSeconds(15))
            .Async<BehaviorAck>();

        await trace.WaitAsync("publicJoinCompleted");
        await target.Runtime.WaitForAcceptedActorHandoffsAsync(CancellationToken.None);
        Assert.NotNull(observedHandoffId);
        Assert.Equal(1, Volatile.Read(ref routeAttempts));
        Assert.Contains(injected, reportedFailures);

        // Re-enter the target route commit for the same handoff after failure:
        // command 44 must not be submitted a second time.
        Assert.True(target.Runtime.TryGetActorState(actorId, out var targetState));
        Assert.False(targetState.TryGetCommittedRelocationSessionRoute(observedHandoffId!, out _));
        Assert.False(
            targetState.TryBeginRelocationSessionRouteSubmission(observedHandoffId!, out _, out _)
        );
        Assert.Equal(1, Volatile.Read(ref routeAttempts));
    }

    [Fact]
    public async Task Direct_remote_join_recovery_after_activated_runs_lifecycle_exactly_once()
    {
        var trace = new RelocationBehaviorTrace { ExpectedDeliveryNode = "target" };
        trace.ReleaseJoinHandler.SetResult();
        trace.ReleaseSourceLeave.SetResult();
        var transport = new CanonicalRelocationTransportProbe(trace);
        var locationStore = new RecordingLocationStore(
            new ZLinkInMemoryProviderLocationStore(),
            trace
        );
        var relocationStore = new SynchronizedRelocationStore();
        var actorId = $"route-recover-actor-{Guid.NewGuid():N}";
        var targetSpotId = $"route-recover-spot-{Guid.NewGuid():N}";
        trace.ActorId = actorId;
        var reportedFailures = new ConcurrentQueue<Exception>();
        var routeCount = 0;

        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            locationStore,
            relocationStore,
            registerTargetSpot: false
        );
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(31))
                .Async()
        );
        _ = await BindSessionAsync(source, created.Actor);
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            locationStore,
            relocationStore,
            registerTargetSpot: true,
            canonicalTransportProbe: transport
        );
        target.Runtime.ErrorSink.UnhandledCallbackException += reportedFailures.Enqueue;
        transport.OnRouteSessionRelocation = (_, _, _, _) =>
        {
            trace.Record("command44");
            Interlocked.Increment(ref routeCount);
            return null;
        };

        await WaitForPeersAsync(source, target);
        await CreateTargetSpotAsync(source, target, targetSpotId);

        _ = await source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new BeginBehaviorJoin(targetSpotId))
            .Timeout(TimeSpan.FromSeconds(15))
            .Async<BehaviorAck>();

        // Wait until durable phase reaches Activated and the target callback runs.
        await trace.WaitAsync("targetLifecycleStarted");
        trace.ReleaseTargetLifecycle.TrySetResult();
        await trace.WaitAsync("publicJoinCompleted");
        await target.Runtime.WaitForAcceptedActorHandoffsAsync(CancellationToken.None);

        Assert.Equal(1, Volatile.Read(ref routeCount));
        Assert.Equal(1, trace.Events.Count(e => e == "targetLifecycleStarted"));
        Assert.Equal(1, trace.Events.Count(e => e == "sourceMembershipLeaveSubmitted"));
        Assert.IsType<ZLinkActorJoinCompletion.Accepted>(
            Assert.Single(trace.JoinCompletions).Completion
        );
        Assert.Empty(reportedFailures);
    }

    [Fact]
    public void Handoff_joined_notification_transitions_and_once_only_guards()
    {
        var state = new ZLinkActorHandoffState("handoff-guard-actor", TimeProvider.System);
        var handoffId = Guid.NewGuid().ToString("N");
        var reply = ZLinkRemoteActorJoinPackets.CreateJoinReply(
            true,
            new ZLinkBackendActorRef(RoutingId.From("target"), "handoff-guard-actor", 1)
        );
        var request = new ZLinkRemoteActorJoinRequest(
            "handoff-guard-actor",
            "probe",
            handoffId,
            null,
            null,
            ZLinkRemoteActorJoinPackets.RecreateRelocationContentType,
            ZLinkStandaloneActorRelocationPrecommitCoordinator.DirectTransferReference,
            0,
            Guid.ParseExact(handoffId, "N"),
            1,
            new byte[32],
            "application/json",
            [],
            [],
            "source-spot",
            RoutingId.From("source").ToBytes().ToArray(),
            1,
            1
        );

        // 1. CompleteJoinPreparation unblocks waiter without marking joined notification completed.
        var import = state.Import(request);
        Assert.True(import.OwnsImport);
        state.MarkAuthorityCommitted(handoffId, 1, 1);
        state.CompleteJoinPreparation(handoffId, reply);
        Assert.True(import.Preparation.IsCompletedSuccessfully);
        Assert.False(state.IsJoinedNotificationCompleted(handoffId));

        // 2. Retry after in-flight cancellation during Replaying allows restart and completes once.
        _ = state.PrepareImportedReplay([]);
        Assert.True(state.IsImportedReplayPrepared(handoffId));
        Assert.True(state.TryBeginJoinedNotification(handoffId));
        Assert.False(state.TryBeginJoinedNotification(handoffId));
        state.RetryJoinedNotification(handoffId);
        Assert.False(state.IsJoinedNotificationCompleted(handoffId));
        Assert.True(state.TryBeginJoinedNotification(handoffId));
        state.CompleteJoinedNotification(handoffId, reply);
        Assert.True(state.IsJoinedNotificationCompleted(handoffId));

        // 3. Duplicate completion throws.
        Assert.Throws<InvalidOperationException>(() =>
            state.CompleteJoinedNotification(handoffId, reply)
        );

        // 4. Source membership leave is claimed exactly once.
        Assert.True(state.TryBeginSourceMembershipLeave(handoffId));
        Assert.False(state.TryBeginSourceMembershipLeave(handoffId));

        // 5. Reset/Abort invalidates late completion.
        state.AbortRuntimeGeneration(new InvalidOperationException("shutdown"));
        Assert.Throws<InvalidOperationException>(() =>
            state.CompleteJoinedNotification(handoffId, reply)
        );

        // 6. Failure during Replaying transitions to Failed and duplicate failure is a no-op.
        var handoffId2 = Guid.NewGuid().ToString("N");
        var request2 = request with { HandoffId = handoffId2 };
        Assert.True(state.Import(request2).OwnsImport);
        state.MarkAuthorityCommitted(handoffId2, 1, 1);
        _ = state.PrepareImportedReplay([]);
        Assert.True(state.TryBeginJoinedNotification(handoffId2));
        Assert.True(state.FailJoinedNotification(handoffId2, reply));
        Assert.True(state.IsTargetFailed(handoffId2));
        Assert.False(state.FailJoinedNotification(handoffId2, reply));
        Assert.False(state.TryBeginJoinedNotification(handoffId2));
        Assert.False(state.TryBeginSourceMembershipLeave(handoffId2));
    }

    [Fact]
    public void Session_route_submission_is_consumed_once_per_handoff()
    {
        var relocationId = Guid.NewGuid();
        var handoffId = relocationId.ToString("N");
        var actorState = new ZLinkActorRuntimeState(
            ZLinkActorId.FromBoundary("route-once-state-actor", "actorId"),
            TimeProvider.System
        );
        var actorRef = new ZLinkBackendActorRef(
            RoutingId.From("target-node"),
            "route-once-state-actor",
            1
        );
        actorState.StageRelocationSessionRoute(
            handoffId,
            new ZLinkRemoteActorBoundSessionRoute(
                RoutingId.From("session-owner-node"),
                RoutingId.From("session-1"),
                "binding-token-1",
                BindingGeneration: 1,
                ObjectGeneration: 1,
                AuthorityOwnerGeneration: 1,
                MeshName: "mesh",
                TargetNodeGeneration: 1,
                OwnerLeaseGeneration: 1,
                SessionOwnerNodeGeneration: 1,
                AcceptedHighWater: 0,
                SessionOwnerId: "session-owner",
                SessionOwnerLeaseGeneration: 1
            ),
            ZLinkSessionRelocationContext.Create(
                relocationId,
                "source-owner",
                1,
                RoutingId.From("source-node"),
                1,
                "store-version"
            )
        );
        actorState.MarkRelocationSessionAuthorityCommitted(
            handoffId,
            actorRef,
            targetAuthorityOwnerGeneration: 2,
            ZLinkMeshName.FromBoundary("mesh", "meshName"),
            targetNodeGeneration: 2,
            targetOwnerLeaseGeneration: 2
        );

        Assert.True(
            actorState.TryBeginRelocationSessionRouteSubmission(handoffId, out _, out var command44)
        );
        Assert.Equal("route-once-state-actor", command44.Actor.ActorId);
        // Second attempt while in-flight must return false.
        Assert.False(actorState.TryBeginRelocationSessionRouteSubmission(handoffId, out _, out _));
        // In-flight committed route stays observable until completion clears it.
        Assert.True(actorState.TryGetCommittedRelocationSessionRoute(handoffId, out _));
        actorState.CompleteRelocationSessionRoute(handoffId);
        Assert.False(actorState.TryGetCommittedRelocationSessionRoute(handoffId, out _));
        Assert.False(actorState.TryBeginRelocationSessionRouteSubmission(handoffId, out _, out _));
    }

    private static async Task<(
        ZLinkSessionContext Session,
        RelocationBehaviorStream Stream
    )> BindSessionAsync(RelocationBehaviorHost source, ActorRef actor)
    {
        var stream = new RelocationBehaviorStream(
            RoutingId.From($"route-order-session-{Guid.NewGuid():N}")
        );
        var session = new ZLinkSessionContext(
            source.Runtime,
            stream,
            new RelocationBehaviorSessionHandlers(),
            static () => ValueTask.CompletedTask,
            static _ => ValueTask.CompletedTask
        );
        _ = await session.Actors.BindAsync(actor);
        return (session, stream);
    }

    private static async Task WaitForPeersAsync(
        RelocationBehaviorHost source,
        RelocationBehaviorHost target
    ) =>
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

    private static async Task WaitUntilAsync(Func<bool> predicate)
    {
        var deadline = Stopwatch.GetTimestamp() + Stopwatch.Frequency * 10;
        while (!predicate())
        {
            if (Stopwatch.GetTimestamp() >= deadline)
                throw new TimeoutException("The relocation test condition was not reached.");
            await Task.Delay(10);
        }
    }

    private static async Task CreateTargetSpotAsync(
        RelocationBehaviorHost source,
        RelocationBehaviorHost target,
        string targetSpotId
    )
    {
        var spot = await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(targetSpotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Request(ZLinkMessage.Empty)
            .Async();
        Assert.Equal(target.LocalNodeRid, spot.Spot.NodeRid);
    }

    private static Guid DecodeRelocationId(ZLinkServiceWireCodec.RelocationWireId id)
    {
        Span<byte> bytes = stackalloc byte[16];
        BinaryPrimitives.WriteUInt64BigEndian(bytes[..8], id.High);
        BinaryPrimitives.WriteUInt64BigEndian(bytes[8..], id.Low);
        return new Guid(bytes, bigEndian: true);
    }

    private static void AssertBefore(IReadOnlyList<string> events, string first, string second)
    {
        var firstIndex = IndexOf(events, first);
        var secondIndex = IndexOf(events, second);
        Assert.True(firstIndex >= 0, $"Missing event '{first}' in [{string.Join(", ", events)}].");
        Assert.True(
            secondIndex >= 0,
            $"Missing event '{second}' in [{string.Join(", ", events)}]."
        );
        Assert.True(
            firstIndex < secondIndex,
            $"Expected '{first}' (index {firstIndex}) before '{second}' (index {secondIndex}) in [{string.Join(", ", events)}]."
        );
    }

    private static int IndexOf(IReadOnlyList<string> events, string target)
    {
        for (var i = 0; i < events.Count; i++)
        {
            if (string.Equals(events[i], target, StringComparison.Ordinal))
                return i;
        }
        return -1;
    }

    private static TaskCompletionSource Signal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);
}
