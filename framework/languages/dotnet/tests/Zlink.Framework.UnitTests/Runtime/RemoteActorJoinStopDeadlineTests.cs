using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class RemoteActorJoinStopDeadlineTests
{
    private static readonly TimeSpan StopTimeout = TimeSpan.FromMilliseconds(400);

    [Fact]
    public async Task Source_shutdown_cancels_deferred_join_waiting_for_target_admission()
    {
        using var flowListener = Environment.GetEnvironmentVariable(
            RelocationBehaviorHost.FlowPathEnvironmentVariable
        )
            is { } flowPath
            ? new TestHostMessageFlowListener(flowPath)
            : null;
        var joinTimeout = TimeSpan.FromSeconds(5);
        // The source clock moves only when the test expires the stop deadline.
        var sourceTimers = new SourceJoinTimerProvider();
        var actorId = $"admission-stop-actor-{Guid.NewGuid():N}";
        var spotId = $"admission-stop-spot-{Guid.NewGuid():N}";
        var admissionEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseAdmission = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var trace = new RelocationBehaviorTrace { ActorId = actorId, ExpectedJoinAccepted = false };
        trace.BeforeTargetAdmissionReply = async () =>
        {
            trace.Record("targetAdmissionEntered");
            admissionEntered.SetResult();
            await releaseAdmission.Task;
        };
        trace.OnPublicJoinCompleted = _ =>
        {
            trace.Record("sourceJoinCompleted");
            return ValueTask.CompletedTask;
        };
        var store = new RecordingLocationStore(new ZLinkInMemoryLocationStore(), trace);
        var targetStore = new ActorAuthorityCallCounter(
            store,
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
        );
        var transport = new CanonicalRelocationTransportProbe(trace);
        // Keep the configured peer connected when shutdown stops auto-connect.
        var autoConnectGate = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        trace.ReleaseJoinHandler.SetResult();
        trace.ReleaseSourceLeave.SetResult();
        trace.ReleaseTargetLifecycle.SetResult();

        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            registerTargetSpot: false,
            timeProvider: sourceTimers,
            canonicalTransportProbe: transport,
            autoConnectGate: autoConnectGate.Task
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
            targetStore,
            registerTargetSpot: true,
            canonicalTransportProbe: transport,
            autoConnectGate: autoConnectGate.Task,
            manualPeer: (
                source.LocalNodeRid,
                source
                    .Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
                    .Node.MeshStatus()
                    .LocalEndpoint!
            )
        );
        trace.TargetNodeRid = target.LocalNodeRid;
        var spot = await target
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(spotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Async();
        Assert.Equal(target.LocalNodeRid, spot.Spot.NodeRid);
        await RelocationBehaviorConformanceTests.WaitForRelocationPeerPairAsync(source, target);

        // The Spot can be published before the configured connection admits the peer.
        using (var peerReadyDeadline = new CancellationTokenSource(joinTimeout))
        {
            await foreach (
                var observed in source
                    .Services.GetRequiredService<IZLinkRouteMeshRuntime>()
                    .ObserveAsync(RelocationBehaviorHost.MeshName, peerReadyDeadline.Token)
            )
                if (
                    observed.Status.Peers.Any(peer =>
                        peer.NodeRid == spot.Spot.NodeRid && peer.State == ZLinkPeerState.Ready
                    )
                )
                    break;
        }

        Task<ZLinkFrameworkTerminationResult>? shutdown = null;
        try
        {
            var ack = await source
                .Services.GetRequiredService<IZLinkActorClient>()
                .RequestToActor(actorId, new BeginBehaviorJoin(spotId, joinTimeout))
                .Async<BehaviorAck>();
            Assert.Equal("join", ack.Marker);
            await WaitForJoinPhaseAsync(
                admissionEntered.Task,
                "target admission",
                trace,
                joinTimeout
            );
            Assert.Empty(trace.JoinCompletions);
            var writesBeforeStop = targetStore.Writes;

            var beforeStop = await ReadNodeAsync(store, source.LocalNodeRid);
            shutdown = source
                .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                .ShutdownAsync(StopTimeout)
                .AsTask();
            await WaitForDrainPublicationAsync(store, beforeStop, shutdown);
            Assert.Empty(trace.JoinCompletions);
            await StopDeadlineExpiry.ExpireWhenStoreIsIdleAsync(
                source.Runtime.Registration.Locations,
                () => sourceTimers.FireStopDeadlineAsync(StopTimeout)
            );
            var stopped = await shutdown.WaitAsync(TestTimeouts.Hang);
            trace.Record("sourceShutdownReturned");
            Assert.Equal(ZLinkFrameworkTerminationOutcome.ForceStopped, stopped.Outcome);
            AssertNoStoreCallHandedOff(source);
            Assert.Equal(ZLinkFrameworkTerminationReason.DeadlineExceeded, stopped.Reason);
            var completion = Assert.Single(trace.JoinCompletions);
            Assert.Equal("source", completion.Node);
            var failed = Assert.IsType<ZLinkActorJoinCompletion.Failed>(completion.Completion);
            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, failed.Kind);
            Assert.Equal(
                new[] { "targetAdmissionEntered", "sourceJoinCompleted", "sourceShutdownReturned" },
                trace.Events.Where(name =>
                    name
                        is "targetAdmissionEntered"
                            or "sourceJoinCompleted"
                            or "sourceShutdownReturned"
                )
            );
            Assert.NotEqual(default, failed.OperationId);
            Assert.DoesNotContain("targetAdmissionReplied", trace.Events);

            releaseAdmission.SetResult();
            await trace.WaitAsync("targetAdmissionReplied").WaitAsync(joinTimeout);
            await target.StopAsync().WaitAsync(joinTimeout);

            var afterReply = Assert.Single(trace.JoinCompletions);
            Assert.Equal(
                failed.OperationId,
                Assert.IsType<ZLinkActorJoinCompletion.Failed>(afterReply.Completion).OperationId
            );
            Assert.Equal(writesBeforeStop, targetStore.Writes);
            Assert.False(trace.HasTargetAuthorityMutation);
            Assert.False(transport.PrepareCallStarted.Task.IsCompleted);
            Assert.DoesNotContain("sourceMembershipLeaveStarted", trace.Events);
            Assert.DoesNotContain("targetMembershipJoinCallback", trace.Events);
            Assert.DoesNotContain("targetMembershipLeaveCallback", trace.Events);
        }
        finally
        {
            releaseAdmission.TrySetResult();
            transport.ReleasePrepareCall.TrySetResult();
            transport.ReleaseCutoverSend.TrySetResult();
            if (shutdown is not null)
            {
                // After a failed wait, only the test can still expire the deadline.
                if (!shutdown.IsCompleted)
                    sourceTimers.AdvanceStopDeadline(StopTimeout);
                await shutdown.WaitAsync(joinTimeout);
            }
        }
    }

    [Fact]
    public async Task Target_shutdown_discards_precommit_join_without_changing_membership()
    {
        using var flowListener = Environment.GetEnvironmentVariable(
            RelocationBehaviorHost.FlowPathEnvironmentVariable
        )
            is { } flowPath
            ? new TestHostMessageFlowListener(flowPath)
            : null;
        var timeout = TimeSpan.FromSeconds(5);
        var actorId = $"target-stop-actor-{Guid.NewGuid():N}";
        var spotId = $"target-stop-spot-{Guid.NewGuid():N}";
        var trace = new RelocationBehaviorTrace { ActorId = actorId, ExpectedJoinAccepted = false };
        var transport = new CanonicalRelocationTransportProbe(trace);
        var store = new RecordingLocationStore(new ZLinkInMemoryLocationStore(), trace);
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
        var targetStore = new ActorAuthorityCallCounter(store, key);
        trace.ReleaseJoinHandler.SetResult();
        trace.ReleaseSourceLeave.SetResult();
        trace.ReleaseTargetLifecycle.SetResult();
        transport.ReleasePrepareCall.SetResult();

        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            registerTargetSpot: false,
            canonicalTransportProbe: transport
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
            targetStore,
            registerTargetSpot: true,
            canonicalTransportProbe: transport
        );
        trace.TargetNodeRid = target.LocalNodeRid;
        var admission = target
            .Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
            .ActivationAdmission;
        var spot = await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(spotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Async();
        Assert.Equal(target.LocalNodeRid, spot.Spot.NodeRid);
        await RelocationBehaviorConformanceTests.WaitForRelocationPeerPairAsync(source, target);

        try
        {
            await source
                .Services.GetRequiredService<IZLinkActorClient>()
                .RequestToActor(actorId, new BeginBehaviorJoin(spotId, timeout))
                .Async<BehaviorAck>();
            await WaitForJoinPhaseAsync(
                transport.CutoverSendStarted.Task,
                nameof(transport.CutoverSendStarted),
                trace,
                timeout
            );
            Assert.True(target.Runtime.TryGetActorState(actorId, out var staged));
            Assert.Equal(spotId, staged.LiveActivation?.SpotId);
            Assert.Equal(1, admission.Active);
            var writesBeforeStop = targetStore.Writes;

            var stopped = await target
                .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                .ShutdownAsync(timeout)
                .AsTask()
                .WaitAsync(timeout);
            Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, stopped.Outcome);
            Assert.Equal(ZLinkFrameworkTerminationReason.None, stopped.Reason);

            Assert.False(target.Runtime.TryGetActorState(actorId, out _));
            Assert.Null(staged.LiveActivation);
            Assert.Equal(0, admission.Active);
            Assert.Equal(writesBeforeStop + 1, targetStore.Writes);
            var discarded = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await new ZLinkProviderLocationRepository(store).ReadAuthorityAsync(key)
            );
            Assert.Equal(
                Zlink.Framework.Runtime.Protocol.ServiceWireV1.RelocationPhase.Aborted,
                discarded.Snapshot.Relocation!.Phase
            );
            Assert.Equal(source.LocalNodeRid, discarded.Snapshot.Allocation.Descriptor.Rid);
            Assert.False(trace.HasTargetAuthorityMutation);
            Assert.DoesNotContain("targetMembershipJoinCallback", trace.Events);
            Assert.DoesNotContain("targetMembershipLeaveCallback", trace.Events);
        }
        finally
        {
            transport.ReleaseCutoverSend.TrySetResult();
            // The stopped target never commits, so the source would settle until the deadline.
            await source.Runtime.ForceStopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task Stop_deadline_notifies_source_only_for_confirmed_preserve(
        bool usePublicShutdown,
        bool preserved
    )
    {
        var timeout = TimeSpan.FromSeconds(5);
        var sourceTimers = new SourceJoinTimerProvider();
        var actorId = $"stop-deadline-actor-{Guid.NewGuid():N}";
        using var diagnostics = new JoinDiagnostics(actorId);
        var spotId = $"stop-deadline-spot-{Guid.NewGuid():N}";
        var trace = new RelocationBehaviorTrace
        {
            ActorId = actorId,
            ExpectedJoinAccepted = false,
            ExpectedDeliveryNode = "source",
        };
        var transport = new CanonicalRelocationTransportProbe(trace, holdTargetReady: true);
        var store = new RecordingLocationStore(new ZLinkInMemoryLocationStore(), trace)
        {
            HoldSourcePreserve = !preserved,
            SourceAbortWriteFailure = new IOException("Store write did not return a result."),
        };
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
        var sourceStore = new ActorAuthorityCallCounter(store, key);

        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            sourceStore,
            registerTargetSpot: false,
            timeProvider: sourceTimers,
            beforeStart: JoinDiagnostics.Enable,
            canonicalTransportProbe: transport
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
            canonicalTransportProbe: transport
        );
        trace.TargetNodeRid = target.LocalNodeRid;
        var spot = await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(spotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Async();
        Assert.Equal(target.LocalNodeRid, spot.Spot.NodeRid);
        await RelocationBehaviorConformanceTests.WaitForRelocationPeerPairAsync(source, target);

        Assert.True(source.Runtime.TryGetActorState(actorId, out var sourceActor));
        var handoff = sourceActor.Handoff;
        var sourceState = await source.Runtime.EnsureStartedStateAsync(CancellationToken.None);
        Task<ZLinkFrameworkTerminationResult>? shutdown = null;
        try
        {
            trace.ReleaseJoinHandler.SetResult();
            await source
                .Services.GetRequiredService<IZLinkActorClient>()
                .RequestToActor(actorId, new BeginBehaviorJoin(spotId, timeout))
                .Async<BehaviorAck>();
            await WaitForJoinPhaseAsync(
                transport.PrepareCallStarted.Task,
                nameof(transport.PrepareCallStarted),
                trace,
                timeout
            );
            store.HeldSourceAbort = transport.RelocationId;
            transport.ReleaseTargetReadySend.SetResult();
            transport.ReleasePrepareCall.SetResult();

            // Holding cutover keeps Target from committing while the Restore deadline
            // brings Source to Preserve. Stop either its first write or the subsequent cleanup.
            await WaitForJoinPhaseAsync(
                transport.CutoverSendStarted.Task,
                nameof(transport.CutoverSendStarted),
                trace,
                timeout
            );
            sourceTimers.AdvanceTimers(timeout);
            await store.SourceAbortWriteStarted.Task.WaitAsync(timeout);
            Assert.Empty(trace.JoinCompletions);

            var backlogReply = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            using var backlog = CreateBacklogRequest(
                sourceActor.NativeActorRef!.Value,
                backlogReply,
                timeout
            );
            Assert.Equal(
                ZLinkActorHandoffCaptureResult.Captured,
                handoff.TryCapture(
                    backlog,
                    source.Runtime,
                    static (runtime, frame) =>
                        ZLinkActorInboundPipeline.EnsureRelocationReplyRoute(
                            runtime,
                            "entry",
                            frame
                        )
                )
            );
            var queued = Assert.Single(
                await handoff._lane.RunAsync(() => handoff._sourceHoldFrames.ToArray())
            );

            // Count only reads and writes of this Actor's authority metadata key.
            var callsBeforeStop = sourceStore.Calls;
            // The public stop holds the write until the deadline has handed it off: a write that
            // its own cancellation releases can end before the hand-off is decided.
            using var releasePreserve = usePublicShutdown
                ? default
                : store.SourceAbortWriteCancellation.Register(() =>
                    store.ReleaseSourceAbortWrite.TrySetResult()
                );
            if (usePublicShutdown)
            {
                shutdown = source
                    .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                    .ShutdownAsync(StopTimeout)
                    .AsTask();
                sourceTimers.AdvanceStopDeadline(StopTimeout);
                Assert.True(source.Runtime.Registration.Locations.HandedOffStoreCalls);
                store.ReleaseSourceAbortWrite.TrySetResult();
                var stopped = await shutdown.WaitAsync(timeout);
                Assert.Equal(ZLinkFrameworkTerminationOutcome.ForceStopped, stopped.Outcome);
                Assert.Equal(ZLinkFrameworkTerminationReason.TeardownFailed, stopped.Reason);
            }
            else
                sourceState.ForceStopTokenSource.Cancel();
            var operation = await diagnostics.First.Task.WaitAsync(timeout);
            Assert.Matches(@"^\d+:\d+$", operation);
            if (preserved)
            {
                await trace.WaitAsync("publicJoinCompleted");
                var completion = Assert.Single(trace.JoinCompletions);
                Assert.Equal("source", completion.Node);
                var failed = Assert.IsType<ZLinkActorJoinCompletion.Failed>(completion.Completion);
                Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, failed.Kind);
                Assert.Equal($"{failed.OperationId.High}:{failed.OperationId.Low}", operation);
            }
            else
                Assert.Empty(trace.JoinCompletions);
            Assert.Empty(trace.DeliveredMarkers);
            Assert.False(backlogReply.Task.IsCompleted);
            if (!usePublicShutdown)
                Assert.Same(
                    queued,
                    Assert.Single(
                        await handoff._lane.RunAsync(() => handoff._sourceHoldFrames.ToArray())
                    )
                );
            Assert.Equal(callsBeforeStop, sourceStore.Calls);
            var unsettled = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await new ZLinkProviderLocationRepository(store).ReadAuthorityAsync(key)
            );
            Assert.Equal(store.CapturedSourceAbort!.StoreVersion, unsettled.Snapshot.StoreVersion);
            Assert.Equal(
                preserved ? Pb.RelocationPhase.Aborted : Pb.RelocationPhase.Prepared,
                unsettled.Snapshot.Relocation?.Phase
            );
        }
        finally
        {
            transport.ReleasePrepareCall.TrySetResult();
            transport.ReleaseTargetReadySend.TrySetResult();
            transport.ReleaseCutoverSend.TrySetResult();
            store.ReleaseSourceAbortWrite.TrySetResult();
            trace.ReleaseSourceLeave.TrySetResult();
            trace.ReleaseTargetLifecycle.TrySetResult();
            if (shutdown is not null)
                await shutdown.WaitAsync(timeout);
        }
        if (!usePublicShutdown)
            await source.StopAsync().WaitAsync(timeout);
        MessageFlowDeliveryTests.WaitForDelivery();
        Assert.Equal(1, diagnostics.Count);
        Assert.Equal(preserved ? 1 : 0, trace.JoinCompletions.Count);
    }

    [Fact]
    public async Task Source_stop_diagnostic_matches_the_single_committed_target_join()
    {
        using var flowListener = Environment.GetEnvironmentVariable(
            RelocationBehaviorHost.FlowPathEnvironmentVariable
        )
            is { } flowPath
            ? new TestHostMessageFlowListener(flowPath)
            : null;
        var timeout = TimeSpan.FromSeconds(5);
        var sourceTimers = new SourceJoinTimerProvider();
        var actorId = $"committed-stop-actor-{Guid.NewGuid():N}";
        var spotId = $"committed-stop-spot-{Guid.NewGuid():N}";
        var trace = new RelocationBehaviorTrace { ActorId = actorId, ExpectedJoinAccepted = null };
        var transport = new CanonicalRelocationTransportProbe(trace);
        var store = new RecordingLocationStore(new ZLinkInMemoryLocationStore(), trace);
        var sourceStore = new SourceSettlementReadGate(store, actorId);
        var sourceCompleted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        trace.OnPublicJoinCompleted = _ =>
        {
            if (trace.JoinCompletions.Any(completion => completion.Node == "source"))
                sourceCompleted.TrySetResult();
            return ValueTask.CompletedTask;
        };
        using var diagnostics = new JoinDiagnostics(actorId);
        trace.ReleaseJoinHandler.SetResult();
        trace.ReleaseSourceLeave.SetResult();
        trace.ReleaseTargetLifecycle.SetResult();
        transport.ReleasePrepareCall.SetResult();

        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            sourceStore,
            registerTargetSpot: false,
            timeProvider: sourceTimers,
            beforeStart: JoinDiagnostics.Enable,
            canonicalTransportProbe: transport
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
            canonicalTransportProbe: transport
        );
        trace.TargetNodeRid = target.LocalNodeRid;
        var spot = await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(spotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Async();
        Assert.Equal(target.LocalNodeRid, spot.Spot.NodeRid);
        await RelocationBehaviorConformanceTests.WaitForRelocationPeerPairAsync(source, target);

        var sourceState = await source.Runtime.EnsureStartedStateAsync(CancellationToken.None);
        try
        {
            await source
                .Services.GetRequiredService<IZLinkActorClient>()
                .RequestToActor(actorId, new BeginBehaviorJoin(spotId, timeout))
                .Async<BehaviorAck>();
            await WaitForJoinPhaseAsync(
                transport.CutoverSendStarted.Task,
                nameof(transport.CutoverSendStarted),
                trace,
                timeout
            );
            sourceStore.HoldReads(sourceState.TaskRunner.ShutdownToken);
            // The source polls for the commit on the same clock as the Join deadline.
            var firstPoll = TimeSpan.FromMilliseconds(10);
            var scheduled = sourceTimers.WaitForNextTimerAsync(firstPoll);
            transport.ReleaseCutoverSend.SetResult();
            await scheduled.WaitAsync(timeout);
            sourceTimers.AdvanceTimers(firstPoll);

            await trace.WaitAsync("publicJoinCompleted");
            var targetCompletion = Assert.Single(trace.JoinCompletions);
            Assert.Equal("target", targetCompletion.Node);
            var accepted = Assert.IsType<ZLinkActorJoinCompletion.Accepted>(
                targetCompletion.Completion
            );
            Assert.True(trace.HasTargetAuthorityMutation);
            Assert.Contains("targetLifecycleCompleted", trace.Events);

            // First cancel the Restore read. The next read must remain pending
            // until Stop, even when the provider receives a linked token.
            await sourceStore.RestoreReadStarted.Task.WaitAsync(timeout);
            sourceTimers.AdvanceTimers(timeout);
            await sourceStore.RestoreReadCanceled.Task.WaitAsync(timeout);
            var stopRead = await sourceStore.StopDeadlineReadStarted.Task.WaitAsync(timeout);
            Assert.False(stopRead.IsCancellationRequested);
            sourceState.ForceStopTokenSource.Cancel();
            Assert.True(stopRead.IsCancellationRequested);
            Assert.Equal(
                $"{accepted.OperationId.High}:{accepted.OperationId.Low}",
                await diagnostics.First.Task.WaitAsync(timeout)
            );
            Assert.Equal(targetCompletion, Assert.Single(trace.JoinCompletions));
        }
        finally
        {
            transport.ReleaseCutoverSend.TrySetResult();
            sourceStore.ReleaseReads.TrySetResult();
        }
        await source.StopAsync().WaitAsync(timeout);
        MessageFlowDeliveryTests.WaitForDelivery();
        Assert.Equal(1, diagnostics.Count);
        Assert.Equal("target", Assert.Single(trace.JoinCompletions).Node);
    }

    private sealed class SourceJoinTimerProvider : TimeProvider
    {
        private readonly ControllableTimeProvider _timers = new();

        private long _utcOffsetTicks;

        public override long GetTimestamp() => _timers.GetTimestamp();

        public override long TimestampFrequency => _timers.TimestampFrequency;

        public override DateTimeOffset GetUtcNow() =>
            base.GetUtcNow().AddTicks(Volatile.Read(ref _utcOffsetTicks));

        internal void AdvanceStopDeadline(TimeSpan elapsed)
        {
            Interlocked.Add(ref _utcOffsetTicks, elapsed.Ticks);
            AdvanceTimers(elapsed);
        }

        // Fires only the stop deadline, so no other timer callback starts a Store call with it.
        internal Task FireStopDeadlineAsync(TimeSpan timeout)
        {
            Interlocked.Add(ref _utcOffsetTicks, timeout.Ticks);
            return _timers.AdvanceMonotonicAndFireTimerAsync(timeout, timeout);
        }

        internal Task WaitForNextTimerAsync(TimeSpan delay) => _timers.WaitForNextTimerAsync(delay);

        internal void AdvanceTimers(TimeSpan elapsed) => _timers.AdvanceMonotonic(elapsed);

        public override ITimer CreateTimer(
            TimerCallback callback,
            object? state,
            TimeSpan dueTime,
            TimeSpan period
        ) => _timers.CreateTimer(callback, state, dueTime, period);
    }

    private static void AssertNoStoreCallHandedOff(RelocationBehaviorHost host) =>
        Assert.False(
            host.Runtime.Registration.Locations.HandedOffStoreCalls,
            "A Store call was pending when the stop deadline expired."
        );

    private static async Task<ZLinkMeshNodeDescriptor?> ReadNodeAsync(
        IZLinkLocationStore store,
        RoutingId nodeRid
    )
    {
        var nodes = await new ZLinkProviderLocationRepository(store).ListMeshNodesAsync(
            RelocationBehaviorHost.MeshName,
            default
        );
        return nodes.Items.SingleOrDefault(node => node.Rid == nodeRid);
    }

    // Shutdown publishes the Draining state and then the serving weight, one descriptor revision
    // each, before it waits for accepted work. These hosts serve no Channel, so only the revision
    // shows the second one. A failed publication ends the stop early.
    private static async Task WaitForDrainPublicationAsync(
        IZLinkLocationStore store,
        ZLinkMeshNodeDescriptor? beforeStop,
        Task<ZLinkFrameworkTerminationResult> shutdown
    )
    {
        Assert.NotNull(beforeStop);
        var watch = Stopwatch.StartNew();
        while (watch.Elapsed < TestTimeouts.Hang)
        {
            if (shutdown.IsCompleted)
                Assert.Fail($"The stop ended before its deadline expired: {await shutdown}.");
            var node = await ReadNodeAsync(store, beforeStop.Rid);
            if (
                node?.State == ZLinkFrameworkRuntimeState.Draining
                && node.DescriptorRevision >= beforeStop.DescriptorRevision + 2
            )
                return;
            await Task.Delay(1);
        }
        Assert.Fail("The stopping node did not publish its Draining state and serving weight.");
    }

    private sealed class JoinDiagnostics : IDisposable
    {
        private readonly ActivityListener _listener;
        private int _count;
        internal int Count => Volatile.Read(ref _count);
        internal TaskCompletionSource<string?> First { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal static void Enable(IServiceProvider services) =>
            services
                .GetRequiredService<ZLinkFrameworkRuntime>()
                .Registration.DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);

        internal JoinDiagnostics(string actorId)
        {
            _listener = new ActivityListener
            {
                ShouldListenTo = source => source.Name == "Zlink.Framework",
                Sample = static (ref ActivityCreationOptions<ActivityContext> _) =>
                    ActivitySamplingResult.AllData,
                ActivityStopped = activity =>
                {
                    if (
                        activity.OperationName != ZLinkTraceFormat.DispatchErrorEventName
                        || !Equals(
                            activity.GetTagItem(ZLinkTraceFormat.PacketNameField),
                            "JoinSpot"
                        )
                        || !Equals(activity.GetTagItem(ZLinkTraceFormat.ActorIdField), actorId)
                    )
                        return;
                    Interlocked.Increment(ref _count);
                    First.TrySetResult(
                        activity.GetTagItem(ZLinkTraceFormat.CorrelationIdField) as string
                    );
                },
            };
            ActivitySource.AddActivityListener(_listener);
        }

        public void Dispose() => _listener.Dispose();
    }

    private static async Task WaitForJoinPhaseAsync(
        Task phase,
        string phaseName,
        RelocationBehaviorTrace trace,
        TimeSpan timeout
    )
    {
        var completion = trace.ObserveAsync("publicJoinCompleted");
        var first = await Task.WhenAny(phase, completion).WaitAsync(timeout);
        if (first == completion)
            Assert.Fail(
                $"Join completed before {phaseName}. {string.Join(", ", trace.JoinCompletions)}"
            );
        await phase;
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Shutdown_reports_force_stopped_when_the_stop_deadline_expires(
        bool expiresWithoutWaitingForDrain
    )
    {
        var timers = new SourceJoinTimerProvider();
        var store = new ZLinkInMemoryLocationStore();
        await using var host = await RelocationBehaviorHost.StartAsync(
            "source",
            new RelocationBehaviorTrace(),
            store,
            registerTargetSpot: false,
            timeProvider: timers
        );
        Assert.True(host.Runtime.DrainAdmission.TryEnterActorAdmission(out var admission));
        using (admission)
        {
            // The admitted work stays pending whether the deadline expires before or during drain.
            var beforeStop = await ReadNodeAsync(store, host.LocalNodeRid);
            var shutdown = host
                .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                .ShutdownAsync(StopTimeout)
                .AsTask();
            if (!expiresWithoutWaitingForDrain)
                await WaitForDrainPublicationAsync(store, beforeStop, shutdown);
            await StopDeadlineExpiry.ExpireWhenStoreIsIdleAsync(
                host.Runtime.Registration.Locations,
                () => timers.FireStopDeadlineAsync(StopTimeout)
            );
            var result = await shutdown.WaitAsync(TimeSpan.FromSeconds(5));

            Assert.Equal(ZLinkFrameworkTerminationOutcome.ForceStopped, result.Outcome);
            AssertNoStoreCallHandedOff(host);
            Assert.Equal(ZLinkFrameworkTerminationReason.DeadlineExceeded, result.Reason);
        }
    }

    private sealed class SourceSettlementReadGate(IZLinkLocationStore inner, string actorId)
        : IZLinkLocationStore
    {
        private readonly ZLinkStoreKey _authorityKey =
            ZLinkProviderLocationRepository.AuthorityMetaKey(
                ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
            );
        private readonly TaskCompletionSource<CancellationToken> _holdReads = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        internal TaskCompletionSource RestoreReadStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource RestoreReadCanceled { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource<CancellationToken> StopDeadlineReadStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource ReleaseReads { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal void HoldReads(CancellationToken sourceLeave) => _holdReads.SetResult(sourceLeave);

        public async ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        )
        {
            if (
                key == _authorityKey
                && _holdReads.Task.IsCompletedSuccessfully
                && cancellationToken != _holdReads.Task.Result
            )
            {
                var beforeRestore = RestoreReadStarted.TrySetResult();
                if (RestoreReadCanceled.Task.IsCompletedSuccessfully)
                    StopDeadlineReadStarted.TrySetResult(cancellationToken);
                try
                {
                    await ReleaseReads.Task.WaitAsync(cancellationToken);
                }
                catch (OperationCanceledException)
                    when (beforeRestore && cancellationToken.IsCancellationRequested)
                {
                    RestoreReadCanceled.TrySetResult();
                    throw;
                }
            }
            return await inner.ReadAsync(key, cancellationToken);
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

    private static ZLinkSpotActorFrame CreateBacklogRequest(
        ZLinkBackendActorRef actor,
        TaskCompletionSource reply,
        TimeSpan timeout
    )
    {
        const ulong requestId = 1;
        const ulong nodeGeneration = 1;
        const uint flags = ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind;
        return new ZLinkSpotActorFrame(
            ZLinkApplicationJobOrigin.Remote,
            actor,
            actor,
            actor.NodeRid,
            default,
            requestId,
            flags,
            new ZLinkBackendActorRouteContext(
                new MeshOperationId(1, requestId),
                MessageFollowHopCount: 0,
                TargetNodeGeneration: nodeGeneration,
                AuthorityOwnerGeneration: 1,
                OwnerLeaseGeneration: 1,
                ReplyRequestId: requestId,
                ReplyFlags: flags,
                DeadlineUnixMs: checked(
                    (ulong)(DateTimeOffset.UtcNow + timeout).ToUnixTimeMilliseconds()
                )
            ),
            new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Request,
                ZlinkStreamCodec.Json,
                ZlinkStreamHeaderFlags.HasRequestSeq,
                new ZlinkStreamRequestSeq(requestId),
                nameof(BehaviorWork),
                ZlinkStreamMetadata.Empty
            ),
            Message.From("""{"marker":"prefix"}"""),
            nodeGeneration,
            new ZLinkServiceWireCodec.RequestSourceFence(
                "source",
                1,
                actor.NodeRid,
                nodeGeneration
            ),
            directReply: _ =>
            {
                reply.SetResult();
                return SubmitResult.Ok;
            }
        );
    }

    private sealed class ActorAuthorityCallCounter(IZLinkLocationStore inner, ZLinkAuthorityKey key)
        : IZLinkLocationStore
    {
        private readonly ZLinkStoreKey _authorityKey =
            ZLinkProviderLocationRepository.AuthorityMetaKey(key);
        private int _calls;
        private int _writes;

        internal int Calls => Volatile.Read(ref _calls);
        internal int Writes => Volatile.Read(ref _writes);

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        )
        {
            if (key == _authorityKey)
                Interlocked.Increment(ref _calls);
            return inner.ReadAsync(key, cancellationToken);
        }

        public ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            if (
                request.Mutations.Any(mutation =>
                    mutation is ZLinkStoreMutation.Put put && put.Key == _authorityKey
                    || mutation is ZLinkStoreMutation.Delete delete && delete.Key == _authorityKey
                )
            )
            {
                Interlocked.Increment(ref _calls);
                Interlocked.Increment(ref _writes);
            }
            return inner.WriteAsync(request, cancellationToken);
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);
    }
}
