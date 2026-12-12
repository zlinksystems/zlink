using Microsoft.Extensions.DependencyInjection;
using Systems.Zlink.Framework.Runtime.Protocol;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.Contracts.Dispatch;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class RelocationBehaviorConformanceTests
{
    [Fact]
    public async Task ActorJoin_preparation_lifetime_starts_after_the_approval_callback()
    {
        await RunActorJoinPreparationExpiryAsync(expireBeforeRestore: false);
    }

    [Fact]
    public async Task ActorJoin_reports_unavailable_when_restore_arrives_after_preparation_expiry()
    {
        await RunActorJoinPreparationExpiryAsync(expireBeforeRestore: true);
    }

    [Fact]
    public async Task ActorJoin_keeps_preparation_when_restore_arrives_before_expiry()
    {
        await RunActorJoinPreparationExpiryAsync(
            expireBeforeRestore: false,
            expireDuringRestore: true
        );
    }

    [Fact]
    public async Task ActorJoin_keeps_preparation_when_owner_lease_read_is_in_flight_during_restore()
    {
        await RunActorJoinPreparationExpiryAsync(
            expireBeforeRestore: false,
            expireDuringRestore: true,
            holdOwnerLeaseRead: true
        );
    }

    [Fact]
    public async Task ActorJoin_rejects_restore_after_preparation_expiry_with_cleanup_pending()
    {
        await RunActorJoinPreparationExpiryAsync(
            expireBeforeRestore: true,
            deferExpiryTimers: true
        );
    }

#if DEBUG
    [Fact]
    public async Task ActorJoin_uses_prepare_receipt_time_while_admission_lane_is_busy()
    {
        await RunActorJoinPreparationExpiryAsync(
            expireBeforeRestore: false,
            holdAdmissionLane: true
        );
    }
#endif

    private static async Task RunActorJoinPreparationExpiryAsync(
        bool expireBeforeRestore,
        bool expireDuringRestore = false,
        bool deferExpiryTimers = false,
        bool holdAdmissionLane = false,
        bool holdOwnerLeaseRead = false
    )
    {
        var actorId = $"preparation-expiry-{Guid.NewGuid():N}";
        var flowPath = Environment.GetEnvironmentVariable(
            RelocationBehaviorHost.FlowPathEnvironmentVariable
        );
        if (deferExpiryTimers && flowPath is null)
            flowPath = Path.Combine(
                Common.FrameworkTestEnvironment.CreateTestLogDirectory("late-prepare"),
                $"{actorId}.flow"
            );
        using var flowListener = flowPath is null
            ? null
            : new TestHostMessageFlowListener(flowPath);
        var clock = new ControllableTimeProvider();
        var releaseCapture = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseRestore = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var trace = new RelocationBehaviorTrace
        {
            ActorId = actorId,
            SourceActorCaptureGate = releaseCapture.Task,
            TargetActorRestoreGate = expireDuringRestore ? releaseRestore.Task : Task.CompletedTask,
            ExpectedJoinAccepted = null,
        };
        if (expireDuringRestore)
            trace.ConfigureTarget = context =>
                context.Handlers.AddActorPacket<JoinCallbackSendHandler, BehaviorActor>(
                    nameof(JoinCallbackSend)
                );
        trace.ReleaseJoinHandler.SetResult();
        trace.ReleaseTargetLifecycle.SetResult();
        trace.ReleaseSourceLeave.SetResult();
        var store = new RecordingLocationStore(new ZLinkInMemoryProviderLocationStore(), trace);
        var leaseReadGate = new OwnerLeaseReadGateStore(store);
        var targetCommits = 0;
        if (expireDuringRestore || holdAdmissionLane)
            store.AfterActorAuthorityWriteAsync = (snapshot, _, _) =>
            {
                if (
                    snapshot.Relocation
                        is { Phase: Pb.RelocationPhase.Committed } commit
                    && RoutingId.FromHex(commit.Target.NodeRid) == trace.TargetNodeRid
                )
                    Interlocked.Increment(ref targetCommits);
                return ValueTask.CompletedTask;
            };
        var roots = new SynchronizedRelocationStore();
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            roots,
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
            holdOwnerLeaseRead ? leaseReadGate : store,
            roots,
            registerTargetSpot: true,
            timeProvider: clock,
            locationTimeProvider: TimeProvider.System
        );
        trace.TargetNodeRid = target.LocalNodeRid;
        if (deferExpiryTimers)
            target.Runtime.Registration.DispatchOptions.Diagnostics.SetLevel(
                ZLinkDiagnosticsLevel.Detailed
            );
        var preparationTimeout = target.Runtime.Registration.DefaultRequestTimeout;
        if (!expireBeforeRestore)
            trace.BeforeTargetAdmissionReply = () =>
            {
                clock.Advance(preparationTimeout * 0.75);
                return ValueTask.CompletedTask;
            };

        await WaitUntilAsync(() =>
            new[] { source, target }.All(host =>
                host.Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
                    .Node.Status()
                    .ActivePeerCount == 1
            )
        );
        var spot = await target
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate($"{actorId}-spot", RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Async();
        Assert.Equal(target.LocalNodeRid, spot.Spot.NodeRid);

        var expiryArmed =
            expireDuringRestore || holdAdmissionLane
                ? clock.WaitForNextTimerAsync(preparationTimeout, occurrences: 2)
                : Task.CompletedTask;
        var releaseAdmissionLane = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        ValueTask heldAdmissionLane = default;
        try
        {
            await source
                .Services.GetRequiredService<IZLinkActorClient>()
                .RequestToActor(actorId, new BeginBehaviorJoin(spot.Spot.SpotId))
                .Async<BehaviorAck>();
            // Source capture starts after the Accepted reply and precedes Restore submission.
            await trace.WaitAsync("sourceStateCapturing");
            Assert.Contains("targetAdmissionReplied", trace.Events);
            using var wait = new CancellationTokenSource(TimeSpan.FromSeconds(5));
#if DEBUG
            ZLinkStateLane? admissionLane = null;
            if (holdAdmissionLane)
                ZLinkStateLane.WorkObserver.Value = (_, lane) => admissionLane = lane;
#endif
            Task drained;
            try
            {
                drained = target.Runtime.WaitForAcceptedActorHandoffsAsync(wait.Token);
            }
            finally
            {
#if DEBUG
                if (holdAdmissionLane)
                    ZLinkStateLane.WorkObserver.Value = null;
#endif
            }
            Assert.False(drained.IsCompleted);

            if (expireBeforeRestore)
            {
                if (deferExpiryTimers)
                {
                    clock.AdvanceMonotonicWithoutTimers(preparationTimeout);
                    Assert.False(drained.IsCompleted);
                }
                else
                {
                    clock.AdvanceMonotonic(preparationTimeout);
                    // Wait for the timer to remove the admission before sending Restore.
                    await drained;
                }
            }
            else
            {
                await expiryArmed.WaitAsync(wait.Token);
                clock.AdvanceMonotonic(preparationTimeout * 0.5);
                if (expireDuringRestore)
                {
                    var actorRef = new ZLinkBackendActorRef(
                        target.LocalNodeRid,
                        actorId,
                        trace.SourceObjectGeneration
                    );
                    using var frame = new ZLinkSpotActorFrame(
                        ZLinkApplicationJobOrigin.Remote,
                        actorRef,
                        actorRef,
                        source.LocalNodeRid,
                        default,
                        0,
                        0,
                        default,
                        new ZlinkStreamHeader(
                            ZlinkStreamMessageKind.Send,
                            ZlinkStreamCodec.Json,
                            ZlinkStreamHeaderFlags.None,
                            null,
                            nameof(JoinCallbackSend),
                            ZlinkStreamMetadata.Empty
                        ),
                        Message.From("{}")
                    );
                    Assert.True(target.Runtime.TryParkActorJoinPrewarmIngress(frame));
                }
            }

#if DEBUG
            if (holdAdmissionLane)
            {
                Assert.NotNull(admissionLane);
                var laneEntered = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                heldAdmissionLane = admissionLane.RunAsync(async () =>
                {
                    laneEntered.SetResult();
                    await releaseAdmissionLane.Task;
                });
                await laneEntered.Task.WaitAsync(wait.Token);
                Assert.Equal(0, admissionLane.QueuedWorkCount);
                releaseCapture.SetResult();
                // PREPARE has submitted its claim, but the lane cannot execute it yet.
                await WaitUntilAsync(() => admissionLane.QueuedWorkCount == 1);
                clock.AdvanceMonotonic(preparationTimeout);
                // Expiry is queued behind PREPARE while both turns are still held.
                await WaitUntilAsync(() => admissionLane.QueuedWorkCount >= 2);
                releaseAdmissionLane.SetResult();
                await heldAdmissionLane;
            }
            else
#endif
                releaseCapture.SetResult();
            if (expireDuringRestore)
            {
                await trace.WaitAsync("targetStateRestoring");
                Assert.False(trace.HasTargetAuthorityMutation);
                if (holdOwnerLeaseRead)
                {
                    // Hold the target's read of the source owner lease in flight, as the
                    // auto-connect check does, while the clock moves past the lease lifetime.
                    var authority = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                        await new ZLinkProviderLocationRepository(store).ReadAuthorityAsync(
                            ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
                        )
                    );
                    leaseReadGate.Arm(
                        ZLinkProviderLocationRepository.OwnerKey(authority.Snapshot.OwnerId)
                    );
                    // Expire the cached lease snapshot so the next check reads the store.
                    clock.AdvanceMonotonic(TimeSpan.FromMilliseconds(50));
                    await leaseReadGate.Held.WaitAsync(wait.Token);
                }
                // Run the target timer callbacks while the Restore gate still holds the import.
                await Task.Run(() => clock.AdvanceMonotonic(preparationTimeout));
                leaseReadGate.Release();
                releaseRestore.SetResult();
            }
            await trace.WaitAsync("publicJoinCompleted");
            var completion = Assert.Single(trace.JoinCompletions);
            if (expireBeforeRestore)
            {
                Assert.Equal("source", completion.Node);
                var failed = Assert.IsType<ZLinkActorJoinCompletion.Failed>(completion.Completion);
                Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failed.Kind);
                Assert.DoesNotContain("targetStateRestoring", trace.Events);
                Assert.False(trace.HasTargetAuthorityMutation);
                if (deferExpiryTimers)
                {
                    Assert.NotNull(flowListener);
                    await WaitUntilAsync(() =>
                        flowListener.HasRelocationDetail(actorId, "target_prepare_failed")
                    );
                    Assert.False(
                        flowListener.HasRelocationDetail(actorId, "chunks_assembled"),
                        "An expired PREPARE must be rejected before assembling its payload."
                    );
                }
            }
            else
            {
                Assert.True(
                    completion.Completion is ZLinkActorJoinCompletion.Accepted,
                    $"Expected Accepted but the join completed on node '{completion.Node}' with "
                        + $"{(completion.Completion is ZLinkActorJoinCompletion.Failed f ? $"Failed(Kind={f.Kind})" : completion.Completion.ToString())}; "
                        + $"trace events: [{string.Join(", ", trace.Events)}]"
                );
                Assert.Equal("target", completion.Node);
                Assert.Contains("targetStateRestored", trace.Events);
                if (holdAdmissionLane)
                {
                    await drained;
                    Assert.Single(trace.Events, name => name == "targetStateRestored");
                    Assert.Equal(1, Volatile.Read(ref targetCommits));
                }
                if (expireDuringRestore)
                {
                    await trace.WaitAsync("joinedSendDelivered");
                    await drained;
                    Assert.Single(trace.Events, name => name == "joinedSendDelivered");
                    Assert.Single(trace.Events, name => name == "targetStateRestored");
                    Assert.Equal(1, Volatile.Read(ref targetCommits));
                }
            }
        }
        finally
        {
            releaseAdmissionLane.TrySetResult();
            await heldAdmissionLane;
            releaseCapture.TrySetResult();
            releaseRestore.TrySetResult();
            leaseReadGate.Release();
        }
    }
}
