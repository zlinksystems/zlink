using System.Buffers.Binary;
using Microsoft.Extensions.DependencyInjection;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime.Protocol;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Channels;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Configuration.Builders;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Streams;
using LegacyPhase = Systems.Zlink.Framework.Runtime.Protocol.ServiceWireCodec.RelocationPhase;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class StandaloneActorRelocationRuntimeTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task StandaloneCleanupSurvivesRelocationAdmissionUntilShutdown(bool shutdown)
    {
        var drain = new ZLinkDrainAdmissionGate();
        var first = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var terminal = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var attempts = 0;
        async ValueTask NormalizeAsync(CancellationToken token)
        {
            if (++attempts == 1)
            {
                await first.Task.WaitAsync(token);
                throw new IOException("Location Store cleanup unavailable.");
            }
        }

        var cleanup = ZLinkFrameworkRuntime
            .RetryPostCommitNormalizationAsync(
                null,
                null,
                drain,
                TimeSpan.FromMilliseconds(1),
                NormalizeAsync,
                terminal,
                CancellationToken.None,
                static error => Assert.IsType<IOException>(error)
            )
            .AsTask();
        var join = ZLinkActorRemoteJoiner
            .WaitForTargetCleanupAsync(
                terminal.Task,
                () => drain.IsShuttingDown,
                CancellationToken.None
            )
            .AsTask();
        var timeout = TimeSpan.FromSeconds(5);
        try
        {
            Assert.True(drain.TryBeginRelocationAdmission(out _));
            Assert.False(terminal.Task.IsCompleted);
            Assert.True(drain.TryReopenRelocationAdmission());
            Assert.False(join.IsCompleted);
            if (shutdown)
            {
                Assert.True(drain.BeginDrain(ZLinkDrainOwner.Shutdown));
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                    cleanup.WaitAsync(timeout)
                );
                var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                    join.WaitAsync(timeout)
                );
                Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, error.Kind);
                return;
            }
            first.SetResult();
            await cleanup.WaitAsync(timeout);
            Assert.Equal(2, attempts);
            terminal.SetResult();
            await join.WaitAsync(timeout);
        }
        finally
        {
            first.TrySetResult();
            terminal.TrySetResult();
        }
    }

    [Fact]
    public async Task DrainCanInvokeCapturedCallbackAfterNormalizationEnds()
    {
        var drain = new ZLinkDrainAdmissionGate();
        var store = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var timeout = TimeSpan.FromSeconds(5);
        using var release = new ManualResetEventSlim();
        // Drain snapshots both handlers before the first one lets normalization finish.
        drain.ShutdownDraining += () =>
        {
            store.SetResult();
            Assert.True(release.Wait(timeout));
        };
        var cleanup = ZLinkFrameworkRuntime
            .RetryPostCommitNormalizationAsync(
                null,
                null,
                drain,
                TimeSpan.FromSeconds(1),
                _ => new ValueTask(store.Task),
                null,
                CancellationToken.None,
                static error => Assert.Fail(error.Message)
            )
            .AsTask();
        var draining = Task.Run(() => drain.BeginDrain(ZLinkDrainOwner.Shutdown));
        try
        {
            await cleanup.WaitAsync(timeout);
        }
        finally
        {
            release.Set();
        }
        Assert.True(await draining.WaitAsync(timeout));
    }

    [Theory]
    [InlineData(false, ZLinkFrameworkErrorKind.Unavailable)]
    [InlineData(true, ZLinkFrameworkErrorKind.ShuttingDown)]
    public async Task PendingJoinEndsWhenStandaloneActorCleanupStops(
        bool draining,
        ZLinkFrameworkErrorKind expected
    )
    {
        await using var locations = new ZLinkLocationRuntime(
            new ZLinkLocationOptions(),
            new ZLinkInMemoryLocationStore()
        );
        Assert.True(await locations.RenewOwnerLeaseOnceAsync());
        var owner = locations.OwnerToken;
        var drain = new ZLinkDrainAdmissionGate();
        var terminal = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var store = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var timeout = TimeSpan.FromSeconds(5);
        CancellationToken storeToken = default;
        ValueTask NormalizeAsync(CancellationToken token)
        {
            storeToken = token;
            return new ValueTask(store.Task);
        }

        var cleanup = ZLinkFrameworkRuntime
            .RetryPostCommitNormalizationAsync(
                locations,
                owner,
                drain,
                TimeSpan.FromSeconds(1),
                NormalizeAsync,
                terminal,
                CancellationToken.None,
                static error => Assert.Fail(error.Message)
            )
            .AsTask();
        var join = ZLinkActorRemoteJoiner
            .WaitForTargetCleanupAsync(
                terminal.Task,
                () => drain.IsShuttingDown,
                CancellationToken.None
            )
            .AsTask();
        try
        {
            Assert.True(storeToken.CanBeCanceled);
            Assert.False(join.IsCompleted);
            if (draining)
                Assert.True(drain.BeginDrain(ZLinkDrainOwner.Shutdown));
            else
                locations.ExecutionRight.LeaseLost(owner);

            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                join.WaitAsync(timeout)
            );
            Assert.Equal(expected, failure.Kind);
            Assert.True(storeToken.IsCancellationRequested);
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                cleanup.WaitAsync(timeout)
            );
        }
        finally
        {
            store.TrySetResult();
        }
    }

    [Fact]
    public void Reconciliation_accepts_only_the_exact_normalized_target_authority()
    {
        var targetRid = RoutingId.From("normalized-target");
        var target = new ZLinkActorAuthorityPayload(
            ZLinkActorAuthorityState.Ready,
            "player",
            "actor-1",
            "entry-target",
            9,
            ZLinkSpotKind.Entry,
            "target-owner",
            7,
            "mesh",
            targetRid,
            9
        );
        var allocation = new ZLinkPlacementAllocation(
            ZLinkPlacementAllocationState.Active,
            ZLinkPlacementObjectKind.Actor,
            target.StableType,
            new ZLinkMeshNodeDescriptorKey(target.MeshName, targetRid),
            target.NodeGeneration,
            new ZLinkCapacityVector(1, 0, null)
        );
        var normalized = new ZLinkAuthoritySnapshot(
            "version-1",
            ZLinkActorAuthorityPayloadCodec.Encode(target),
            12,
            31,
            target.OwnerId,
            checked((long)target.OwnerLeaseGeneration),
            allocation,
            null,
            DateTimeOffset.UtcNow
        );

        Assert.True(
            ZLinkStandaloneActorRelocationRuntime.IsExactSteadyTarget(
                normalized,
                objectGeneration: 12,
                authorityOwnerGeneration: 31,
                target
            )
        );
        Assert.False(
            ZLinkStandaloneActorRelocationRuntime.IsExactSteadyTarget(
                normalized with
                {
                    AuthorityOwnerGeneration = 32,
                },
                objectGeneration: 12,
                authorityOwnerGeneration: 31,
                target
            )
        );
        Assert.False(
            ZLinkStandaloneActorRelocationRuntime.IsExactSteadyTarget(
                normalized with
                {
                    OwnerId = "stale-owner",
                },
                objectGeneration: 12,
                authorityOwnerGeneration: 31,
                target
            )
        );
        Assert.False(
            ZLinkStandaloneActorRelocationRuntime.IsExactSteadyTarget(
                normalized with
                {
                    Payload = ZLinkActorAuthorityPayloadCodec.Encode(
                        target with
                        {
                            NodeGeneration = 10,
                        }
                    ),
                },
                objectGeneration: 12,
                authorityOwnerGeneration: 31,
                target
            )
        );
    }

    [Fact]
    public void Canonical_target_import_is_idempotent_and_replays_fifo()
    {
        var handoff = new ZLinkActorHandoffState("actor-1", TimeProvider.System);
        var frames = new[] { AcceptedFrame(2), AcceptedFrame(1) };
        handoff.BeginCanonicalMaintenanceImport("handoff", frames);
        handoff.BeginCanonicalMaintenanceImport("handoff", frames);
        handoff.MarkAuthorityCommitted("handoff", 42, 42);
        var replay = handoff.PrepareCanonicalMaintenanceReplay("handoff");

        Assert.Equal(new ulong[] { 1, 2 }, replay.Select(static frame => frame.RequestId));
        handoff.AcknowledgeReplayedFrame();
        handoff.AcknowledgeReplayedFrame();
        handoff.Complete("handoff");
    }

    [Fact]
    public void Canonical_replay_acknowledgement_drains_the_first_sequence()
    {
        var handoff = new ZLinkActorHandoffState("actor-1", TimeProvider.System);
        handoff.BeginCanonicalMaintenanceImport("handoff", [AcceptedFrame(1)]);
        handoff.MarkAuthorityCommitted("handoff", 42, 42);
        _ = handoff.PrepareCanonicalMaintenanceReplay("handoff");

        handoff.AcknowledgeCanonicalReplayThrough(1);

        Assert.Empty(handoff.SnapshotFinalReplay());
        handoff.Complete("handoff");
    }

    [Fact]
    public void Canonical_replay_opens_live_admission_at_the_empty_boundary()
    {
        var handoff = new ZLinkActorHandoffState("actor-1", TimeProvider.System);
        handoff.BeginCanonicalMaintenanceImport("handoff", [AcceptedFrame(1)]);
        handoff.MarkAuthorityCommitted("handoff", 42, 42);
        _ = handoff.PrepareCanonicalMaintenanceReplay("handoff");

        handoff.AcknowledgeReplayedFrame();

        Assert.True(handoff.TryOpenCanonicalMaintenanceAdmission("handoff", 1));
        Assert.True(handoff.TryCompleteCanonicalMaintenanceReplay("handoff"));
        var requestSource = new ZLinkServiceWireCodec.RequestSourceFence(
            "source-owner",
            3,
            RoutingId.From("source"),
            7
        );
        using var restored = ZLinkActorHandoffFrames.Restore(
            new ZLinkBackendActorRef(RoutingId.From("target"), "actor-1", 42),
            [AcceptedFrame(2, requestSource)]
        );
        Assert.Equal(ZLinkActorHandoffCaptureResult.NotSealed, handoff.TryCapture(restored[0]));
        Assert.True(handoff.IsTargetDispatchOpen("handoff"));

        // The completion command performs idempotent cleanup after live
        // admission is already open.
        handoff.Complete("handoff");
    }

    [Fact]
    public void Canonical_replay_reserves_trailing_before_live_admission()
    {
        var handoff = new ZLinkActorHandoffState("actor-1", TimeProvider.System);
        handoff.BeginCanonicalMaintenanceImport("handoff", [AcceptedFrame(1)]);
        handoff.MarkAuthorityCommitted("handoff", 42, 42);
        _ = handoff.PrepareCanonicalMaintenanceReplay("handoff");
        handoff.AcknowledgeCanonicalReplayThrough(1);
        var requestSource = new ZLinkServiceWireCodec.RequestSourceFence(
            "source-owner",
            3,
            RoutingId.From("source"),
            7
        );
        using var captured = ZLinkActorHandoffFrames.Restore(
            new ZLinkBackendActorRef(RoutingId.From("target"), "actor-1", 42),
            [AcceptedFrame(2, requestSource)]
        );
        Assert.Equal(ZLinkActorHandoffCaptureResult.Captured, handoff.TryCapture(captured[0]));
        using var concurrent = ZLinkActorHandoffFrames.Restore(
            new ZLinkBackendActorRef(RoutingId.From("target"), "actor-1", 42),
            [AcceptedFrame(3, requestSource)]
        );

        ZLinkActorHandoffCaptureResult? concurrentCapture = null;
        var reserved = new List<long>();
        handoff.ReserveCanonicalMaintenanceTrailingAndOpenAdmission(
            "handoff",
            0,
            frame =>
            {
                reserved.Add(frame.ArrivalIndex);
                concurrentCapture = handoff.TryCapture(concurrent[0]);
            }
        );

        Assert.Single(reserved);
        Assert.Equal(ZLinkActorHandoffCaptureResult.NotSealed, concurrentCapture);
    }

    [Fact]
    public void Canonical_replay_keeps_capturing_until_final_admission_open()
    {
        var handoff = new ZLinkActorHandoffState("actor-1", TimeProvider.System);
        handoff.BeginCanonicalMaintenanceImport("handoff", [AcceptedFrame(1)]);
        handoff.MarkAuthorityCommitted("handoff", 42, 42);
        _ = handoff.PrepareCanonicalMaintenanceReplay("handoff");
        handoff.AcknowledgeCanonicalReplayThrough(1);
        var requestSource = new ZLinkServiceWireCodec.RequestSourceFence(
            "source-owner",
            3,
            RoutingId.From("source"),
            7
        );
        var actor = new ZLinkBackendActorRef(RoutingId.From("target"), "actor-1", 42);
        using var beforeNormalization = ZLinkActorHandoffFrames.Restore(
            actor,
            [AcceptedFrame(2, requestSource)]
        );
        using var duringNormalization = ZLinkActorHandoffFrames.Restore(
            actor,
            [AcceptedFrame(3, requestSource)]
        );
        using var afterAdmission = ZLinkActorHandoffFrames.Restore(
            actor,
            [AcceptedFrame(4, requestSource)]
        );

        Assert.Equal(
            ZLinkActorHandoffCaptureResult.Captured,
            handoff.TryCapture(beforeNormalization[0])
        );
        var prepared = new List<long>();
        handoff.ReserveCanonicalMaintenanceTrailing(
            "handoff",
            1,
            frame => prepared.Add(frame.ArrivalIndex)
        );
        Assert.Single(prepared);
        handoff.AcknowledgeReplayedFrame(prepared[0]);

        // Authority normalization may await storage while the Spot execution
        // seal remains closed. Actor ingress must still join the replay tail.
        Assert.Equal(
            ZLinkActorHandoffCaptureResult.Captured,
            handoff.TryCapture(duringNormalization[0])
        );

        var final = new List<long>();
        handoff.ReserveCanonicalMaintenanceTrailingAndOpenAdmission(
            "handoff",
            1,
            frame => final.Add(frame.ArrivalIndex)
        );
        Assert.Single(final);
        Assert.Equal(
            ZLinkActorHandoffCaptureResult.NotSealed,
            handoff.TryCapture(afterAdmission[0])
        );
    }

    [Fact]
    public void Canonical_cutover_reserves_message_follow_before_new_owner_ingress()
    {
        var handoff = new ZLinkActorHandoffState("actor-1", TimeProvider.System);
        handoff.BeginCanonicalMaintenanceImport("handoff", [AcceptedFrame(1)]);
        handoff.MarkAuthorityCommitted("handoff", 42, 42);
        _ = handoff.PrepareCanonicalMaintenanceReplay("handoff");
        handoff.AcknowledgeCanonicalReplayThrough(1);
        var source = new ZLinkServiceWireCodec.RequestSourceFence(
            "source-owner",
            3,
            RoutingId.From("source"),
            7
        );
        var actor = new ZLinkBackendActorRef(RoutingId.From("target"), "actor-1", 42);
        using var direct = ZLinkActorHandoffFrames.Restore(actor, [AcceptedFrame(2, source)]);
        using var followed = ZLinkActorHandoffFrames.Restore(
            actor,
            [AcceptedFrame(3, source, messageFollowHopCount: 1)]
        );

        Assert.Equal(ZLinkActorHandoffCaptureResult.Captured, handoff.TryCapture(direct[0]));
        Assert.Equal(ZLinkActorHandoffCaptureResult.Captured, handoff.TryCapture(followed[0]));

        var reserved = new List<ulong>();
        handoff.ReserveCanonicalMaintenanceTrailingAndOpenAdmission(
            "handoff",
            1,
            frame => reserved.Add(frame.RequestId)
        );

        Assert.Equal([3UL, 2UL], reserved);
    }

    [Fact]
    public void Direct_post_admission_ingress_orders_after_replayed_journal_and_held_ingress()
    {
        var handoff = new ZLinkActorHandoffState("actor-1", TimeProvider.System);
        handoff.BeginCanonicalMaintenanceImport("handoff", [AcceptedFrame(1)]);
        handoff.MarkAuthorityCommitted("handoff", 42, 42);
        _ = handoff.PrepareCanonicalMaintenanceReplay("handoff");
        // The staged journal replays and acknowledges before the
        // trailing-reserve-then-open primitive runs from the publish path.
        handoff.AcknowledgeCanonicalReplayThrough(1);
        var source = new ZLinkServiceWireCodec.RequestSourceFence(
            "source-owner",
            3,
            RoutingId.From("source"),
            7
        );
        var actor = new ZLinkBackendActorRef(RoutingId.From("target"), "actor-1", 42);
        using var held = ZLinkActorHandoffFrames.Restore(
            actor,
            [AcceptedFrame(2, source, messageFollowHopCount: 1)]
        );
        using var directBeforeOpen = ZLinkActorHandoffFrames.Restore(
            actor,
            [AcceptedFrame(3, source)]
        );

        Assert.Equal(ZLinkActorHandoffCaptureResult.Captured, handoff.TryCapture(held[0]));
        Assert.Equal(
            ZLinkActorHandoffCaptureResult.Captured,
            handoff.TryCapture(directBeforeOpen[0])
        );

        // Opening admission reserves the followed held ingress before direct
        // ingress captured while sealed, both behind the acknowledged
        // journal. A direct request arriving after admission cannot be
        // captured any more: it joins the queue strictly behind every
        // reserved frame.
        var reserved = new List<ulong>();
        handoff.ReserveCanonicalMaintenanceTrailingAndOpenAdmission(
            "handoff",
            1,
            frame => reserved.Add(frame.RequestId)
        );
        Assert.Equal([2UL, 3UL], reserved);

        using var directAfterOpen = ZLinkActorHandoffFrames.Restore(
            actor,
            [AcceptedFrame(4, source)]
        );
        Assert.Equal(
            ZLinkActorHandoffCaptureResult.NotSealed,
            handoff.TryCapture(directAfterOpen[0])
        );
    }

    [Fact]
    public void Canonical_trailing_replay_acknowledges_the_completed_frame()
    {
        var handoff = new ZLinkActorHandoffState("actor-1", TimeProvider.System);
        handoff.BeginCanonicalMaintenanceImport("handoff", [AcceptedFrame(1), AcceptedFrame(2)]);
        handoff.MarkAuthorityCommitted("handoff", 42, 42);
        _ = handoff.PrepareCanonicalMaintenanceReplay("handoff");
        handoff.ReserveCanonicalMaintenanceTrailingAndOpenAdmission("handoff", 0, static _ => { });

        handoff.AcknowledgeReplayedFrame(2);

        Assert.Equal(
            [1L],
            handoff.SnapshotFinalReplay().Select(static frame => frame.ArrivalIndex)
        );
        handoff.AcknowledgeCanonicalReplayThrough(1);
        Assert.True(handoff.TryCompleteCanonicalMaintenanceReplay("handoff"));
    }

    [Fact]
    public async Task Canonical_replay_retry_reuses_a_partially_reserved_frame()
    {
        var handoff = new ZLinkActorHandoffState("actor-1", TimeProvider.System);
        handoff.BeginCanonicalMaintenanceImport("handoff", [AcceptedFrame(1), AcceptedFrame(2)]);
        handoff.MarkAuthorityCommitted("handoff", 42, 42);
        _ = handoff.PrepareCanonicalMaintenanceReplay("handoff");
        var firstDrain = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var attempts = new Dictionary<long, int>();

        Task ReserveFirstAttempt(ZLinkActorHandoffFrame frame)
        {
            attempts[frame.ArrivalIndex] = attempts.GetValueOrDefault(frame.ArrivalIndex) + 1;
            if (frame.ArrivalIndex == 2)
                throw new InvalidOperationException("queue full");
            return firstDrain.Task;
        }

        Assert.Throws<InvalidOperationException>(() =>
            handoff.ReserveCanonicalMaintenanceTrailing("handoff", 0, ReserveFirstAttempt)
        );
        // Handler ACK can precede post-handler reconciliation. The retry must
        // still wait for the original dispatch task after the frame leaves
        // the replay inventory.
        handoff.AcknowledgeReplayedFrame(1);

        Task ReserveRetry(ZLinkActorHandoffFrame frame)
        {
            attempts[frame.ArrivalIndex] = attempts.GetValueOrDefault(frame.ArrivalIndex) + 1;
            return Task.CompletedTask;
        }

        var reservations = handoff.ReserveCanonicalMaintenanceTrailingAndOpenAdmission(
            "handoff",
            0,
            ReserveRetry
        );

        Assert.Equal(2, reservations.Count);
        Assert.Same(firstDrain.Task, reservations[0]);
        Assert.Equal(1, attempts[1]);
        Assert.Equal(2, attempts[2]);
        firstDrain.TrySetResult();
        await Task.WhenAll(reservations);
    }

    [Fact]
    public void Canonical_target_import_accepts_saved_relay_and_temporary_backlog_without_a_local_cap()
    {
        var handoff = new ZLinkActorHandoffState("actor-1", TimeProvider.System);

        // The saved journal plus relay/temporary tail is one durable aggregate;
        // the shared live-admission policy is applied only as each item runs.
        handoff.BeginCanonicalMaintenanceImport("handoff", [AcceptedFrame(1), AcceptedFrame(2)]);
        handoff.AppendCanonicalMaintenanceImport("handoff", [AcceptedFrame(3), AcceptedFrame(4)]);

        handoff.MarkAuthorityCommitted("handoff", 42, 42);
        _ = handoff.PrepareCanonicalMaintenanceReplay("handoff");
        Assert.Equal(
            new long[] { 1, 2, 3, 4 },
            handoff.SnapshotFinalReplay().Select(static frame => frame.ArrivalIndex)
        );
    }

    [Fact]
    public void Canonical_temporary_target_backlog_does_not_clone_live_capacity_policy()
    {
        var handoff = new ZLinkActorHandoffState("actor-1", TimeProvider.System);
        handoff.BeginCanonicalMaintenanceImport("handoff", [AcceptedFrame(1)]);
        handoff.MarkAuthorityCommitted("handoff", 42, 42);
        _ = handoff.PrepareCanonicalMaintenanceReplay("handoff");
        var source = new ZLinkServiceWireCodec.RequestSourceFence(
            "source-owner",
            3,
            RoutingId.From("source"),
            7
        );
        var actor = new ZLinkBackendActorRef(RoutingId.From("target"), "actor-1", 42);
        using var first = ZLinkActorHandoffFrames.Restore(actor, [AcceptedFrame(2, source)]);
        using var second = ZLinkActorHandoffFrames.Restore(actor, [AcceptedFrame(3, source)]);

        Assert.Equal(ZLinkActorHandoffCaptureResult.Captured, handoff.TryCapture(first[0]));
        Assert.Equal(ZLinkActorHandoffCaptureResult.Captured, handoff.TryCapture(second[0]));

        handoff.AcknowledgeCanonicalReplayThrough(1);
        handoff.AcknowledgeReplayedFrame(2);
        handoff.AcknowledgeReplayedFrame(3);
        Assert.True(handoff.TryOpenCanonicalMaintenanceAdmission("handoff", 3));
        Assert.True(handoff.TryCompleteCanonicalMaintenanceReplay("handoff"));
    }

    [Fact]
    public async Task Canonical_durable_backlog_queues_fifo_one_shared_permit_per_turn()
    {
        using var queue = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 1, 8, 1),
            jobMemoryLimitBytes: ApplicationJobQueueTestAccess.MemoryFor(1)
        );
        await using var mailbox = new ZLinkActorSerialExecutor();
        var started = Enumerable
            .Range(0, 3)
            .Select(_ => new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            ))
            .ToArray();
        var finish = Enumerable
            .Range(0, 3)
            .Select(_ => new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            ))
            .ToArray();
        var order = new System.Collections.Concurrent.ConcurrentQueue<int>();
        var owned = 0;
        var active = 0;
        var maxActive = 0;
        var records = Enumerable
            .Range(0, 3)
            .Select(index =>
            {
                ZLinkApplicationJobQueueLease? permit = null;
                return new ZLinkActorDurableRecord(
                    async _ =>
                    {
                        using var invocation = ZLinkApplicationJobQueueInvocation.Enter(permit!);
                        ZLinkApplicationJobQueueInvocation.ReleaseForHandlerStart();
                        maxActive = Math.Max(maxActive, Interlocked.Increment(ref active));
                        order.Enqueue(index + 1);
                        started[index].SetResult();
                        await finish[index].Task;
                        Interlocked.Decrement(ref active);
                    },
                    async ct =>
                    {
                        permit = await queue.AcquireAsync(ct, ZLinkApplicationJobOrigin.Remote);
                    },
                    () => Interlocked.Exchange(ref permit, null)?.Dispose(),
                    () => owned++
                );
            })
            .ToArray();
        var terminals = mailbox.AdmitDurablePrefix(records);
        Assert.Equal(3, owned);
        for (var index = 0; index < 3; index++)
        {
            await started[index].Task;
            Assert.Equal(Enumerable.Range(1, index + 1), order);
            Assert.Equal(0UL, queue.GetStatus().PermitsInUse);
            Assert.Equal(0UL, queue.GetStatus().CapacityWaiters);
            finish[index].SetResult();
        }
        await Task.WhenAll(terminals);
        Assert.Equal(1, maxActive);
        Assert.Equal(0UL, queue.GetStatus().PermitsInUse);
    }

    [Fact]
    public async Task Canonical_durable_backlog_failure_returns_the_shared_permit()
    {
        using var queue = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 1, 8, 1),
            jobMemoryLimitBytes: ApplicationJobQueueTestAccess.MemoryFor(1)
        );
        await using var mailbox = new ZLinkActorSerialExecutor();
        ZLinkApplicationJobQueueLease? permit = null;
        var terminals = mailbox.AdmitDurablePrefix(
            new[]
            {
                new ZLinkActorDurableRecord(
                    _ => throw new InvalidOperationException("dispatch failed"),
                    async ct =>
                    {
                        permit = await queue.AcquireAsync(ct, ZLinkApplicationJobOrigin.Remote);
                    },
                    () => Interlocked.Exchange(ref permit, null)?.Dispose()
                ),
            }
        );
        await Assert.ThrowsAsync<InvalidOperationException>(() => Task.WhenAll(terminals));
        Assert.Equal(0UL, queue.GetStatus().PermitsInUse);
        Assert.Equal(0UL, queue.GetStatus().QueuedApplicationJobs);
    }

    [Fact]
    public void Captured_target_payload_transfers_to_durable_bytes_and_returns_raw_owners_exactly_once()
    {
        using var services = new ServiceCollection().BuildServiceProvider();
        var registration = new ZLinkFrameworkRegistration
        {
            ImplicitHandlerAutoRegistrationEnabled = false,
        };
        registration.FreezeScannedHandlerCatalog();
        var runtime = new ZLinkFrameworkRuntime(
            services,
            null!,
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        var state = runtime.GetOrCreateActorState("actor-1");
        state.Handoff.BeginCapture();
        var actor = new ZLinkBackendActorRef(RoutingId.From("target"), "actor-1", 42);
        var source = new ZLinkServiceWireCodec.RequestSourceFence(
            "source-owner",
            3,
            RoutingId.From("source"),
            7
        );
        var route = new ZLinkBackendActorRouteContext(new MeshOperationId(1, 1), 0, 7, 11, 3);
        var header = Message.From(
            ZLinkStreamProtocolDefaults
                .EncodeHeader(
                    new ZlinkStreamHeader(
                        ZlinkStreamMessageKind.Send,
                        ZlinkStreamCodec.Raw,
                        ZlinkStreamHeaderFlags.None,
                        null,
                        "captured",
                        ZlinkStreamMetadata.Empty
                    )
                )
                .Span
        );
        var body = Message.From("retained");
        var payloadOwner = new DisposeProbe();
        var parts = new[]
        {
            new ZLinkBackendActorPart(
                actor,
                source.NodeRid,
                default,
                0,
                0,
                header,
                true,
                RouteContext: route,
                SourceNodeGeneration: source.NodeGeneration,
                RequestSource: source
            ),
            new ZLinkBackendActorPart(actor, source.NodeRid, default, 0, 0, body, false),
        };

        var batch = ZLinkActorHandoffIngress.CaptureMovingFrames(
            Zlink.Framework.Runtime.Dispatch.ZLinkApplicationJobOrigin.Remote,
            runtime,
            parts,
            payloadOwner
        );

        Assert.Equal(0, batch.Count);
        Assert.True(MessageTestAssertions.IsDisposed(header));
        Assert.True(MessageTestAssertions.IsDisposed(body));
        Assert.Equal(0, payloadOwner.DisposeCount);
        Assert.Equal(
            "retained",
            System.Text.Encoding.UTF8.GetString(Assert.Single(state.Handoff.SnapshotFrames()).Body)
        );

        batch.Dispose();
        batch.Dispose();
        Assert.Equal(1, payloadOwner.DisposeCount);

        var rejectedHeader = Message.From(
            ZLinkStreamProtocolDefaults
                .EncodeHeader(
                    new ZlinkStreamHeader(
                        ZlinkStreamMessageKind.Send,
                        ZlinkStreamCodec.Raw,
                        ZlinkStreamHeaderFlags.None,
                        null,
                        "rejected",
                        ZlinkStreamMetadata.Empty
                    )
                )
                .Span
        );
        var rejectedBody = Message.From("rejected-retained");
        var rejectedPayloadOwner = new DisposeProbe();
        var rejectedParts = new[]
        {
            new ZLinkBackendActorPart(
                actor,
                source.NodeRid,
                default,
                0,
                0,
                rejectedHeader,
                true,
                RouteContext: route,
                SourceNodeGeneration: source.NodeGeneration
            ),
            new ZLinkBackendActorPart(actor, source.NodeRid, default, 0, 0, rejectedBody, false),
        };

        Assert.Throws<ZLinkActorHandoffRejectedException>(() =>
            ZLinkActorHandoffIngress.CaptureMovingFrames(
                Zlink.Framework.Runtime.Dispatch.ZLinkApplicationJobOrigin.Remote,
                runtime,
                rejectedParts,
                rejectedPayloadOwner
            )
        );
        Assert.True(MessageTestAssertions.IsDisposed(rejectedHeader));
        Assert.True(MessageTestAssertions.IsDisposed(rejectedBody));
        Assert.Equal(1, rejectedPayloadOwner.DisposeCount);
        state.Handoff.Reset();
    }

    [Fact]
    public void Canonical_target_import_accepts_a_large_durable_backlog()
    {
        var handoff = new ZLinkActorHandoffState("actor-1", TimeProvider.System);
        var initial = Enumerable
            .Range(1, 1024)
            .Select(static value => AcceptedFrame(value))
            .ToArray();
        var delta = Enumerable
            .Range(1025, 1024)
            .Select(static value => AcceptedFrame(value))
            .ToArray();

        handoff.BeginCanonicalMaintenanceImport("handoff", initial);
        handoff.AppendCanonicalMaintenanceImport("handoff", delta);
        handoff.MarkAuthorityCommitted("handoff", 42, 42);
        _ = handoff.PrepareCanonicalMaintenanceReplay("handoff");

        Assert.Equal(2048, handoff.SnapshotFinalReplay().Count);
    }

    [Fact]
    public void Canonical_target_rejects_object_generation_change()
    {
        var handoff = new ZLinkActorHandoffState("actor-1", TimeProvider.System);
        handoff.BeginCanonicalMaintenanceImport("handoff", []);

        var error = Assert.Throws<ZLinkFrameworkException>(() =>
            handoff.MarkAuthorityCommitted("handoff", 42, 43)
        );

        Assert.Equal(ZLinkFrameworkErrorKind.InvalidOperation, error.Kind);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Immutable_root_preserves_generation_and_orders_accepted_queue(bool snapshot)
    {
        var source = SourceAuthority();
        var authority = SourceActorAuthority();
        var target = TargetDescriptor();
        var targetRid = target.Rid;
        var frames = new[] { AcceptedFrame(2), AcceptedFrame(1) };
        var acceptedRecords = frames
            .Select(static frame => new ZLinkActorAcceptedRecord(
                frame,
                new ZLinkServiceWireCodec.RequestSourceFence(
                    "source-owner",
                    3,
                    RoutingId.From("source"),
                    7
                )
            ))
            .ToArray();

        var root = ZLinkStandaloneActorRelocationRuntime.CreateImmutableRoot(
            source,
            authority,
            target,
            Guid.NewGuid(),
            snapshot ? new byte[] { 9, 8, 7 } : [],
            acceptedRecords,
            default
        );

        var participant = Assert.Single(root.Participants);
        Assert.Equal(42UL, participant.ObjectGeneration);
        Assert.Equal(11UL, participant.AuthorityOwnerGeneration);
        Assert.Equal(1UL, participant.CanonicalParticipantId);
        Assert.Equal(
            new ulong[] { 1, 2 },
            participant.AcceptedJobs.Select(static job => job.AcceptedSequence)
        );
        Assert.Equal(snapshot ? 3 : 0, participant.ApplicationState.Length);
        var recovery = ZLinkCanonicalParticipantRecoveryCodec.Decode(
            participant.RecoveryPayload.Span
        );
        Assert.Equal("v9", recovery.ExpectedStoreVersion);
        Assert.False(
            ZLinkActorRelocationAuthorityPayloadCodec.TryDecode(
                recovery.AuthorityPayload.Span,
                out _
            )
        );
        Assert.True(
            ZLinkActorAuthorityPayloadCodec.TryDecode(
                recovery.AuthorityPayload.Span,
                out var targetAuthority
            )
        );
        var legacyAuthorityPayload = ZLinkActorRelocationAuthorityPayloadCodec.Encode(
            new ZLinkActorRelocationAuthorityPayload(
                root.AggregateId,
                ZLinkActorRelocationAuthorityPhase.Activated,
                default,
                ZLinkActorAuthorityPayloadCodec.Encode(targetAuthority)
            )
        );
        Assert.True(
            ZLinkActorRelocationAuthorityPayloadCodec.TryDecodeTargetAuthority(
                legacyAuthorityPayload,
                root.AggregateId,
                out var legacyTargetAuthority
            )
        );
        Assert.Equal(targetAuthority, legacyTargetAuthority);
        Assert.Equal(42UL, recovery.ObjectGeneration);
        Assert.Equal(11UL, recovery.AuthorityOwnerGeneration);
        Assert.Equal(targetRid, targetAuthority.NodeRid);
        Assert.Equal("target-entry", targetAuthority.CurrentSpotId);
        Assert.Equal("target-owner", targetAuthority.OwnerId);
        Assert.Equal(4UL, targetAuthority.OwnerLeaseGeneration);
        var sourceFence = ZLinkActorRelocationSourceFenceCodec.Decode(
            recovery.MembershipMutation.Span
        );
        Assert.Equal("source-owner", sourceFence.OwnerId);
        Assert.Equal(3UL, sourceFence.OwnerLeaseGeneration);
        Assert.Equal(RoutingId.From("source"), sourceFence.NodeRid);
        Assert.Equal(7UL, sourceFence.NodeGeneration);
    }

    [Fact]
    public void Immutable_root_preserves_exact_per_actor_user_spot_destination()
    {
        var source = SourceAuthority();
        var authority = SourceActorAuthority();
        var destination = new ZLinkStandaloneActorRelocationDestination(
            "lobby-42",
            73,
            ZLinkSpotKind.User,
            RoutingId.From("target"),
            9,
            "actors",
            new ZLinkLocationOwnerToken("target-owner", 4)
        );

        var root = ZLinkStandaloneActorRelocationRuntime.CreateImmutableRoot(
            source,
            authority,
            destination,
            Guid.NewGuid(),
            ReadOnlyMemory<byte>.Empty,
            [],
            default
        );

        var participant = Assert.Single(root.Participants);
        var recovery = ZLinkCanonicalParticipantRecoveryCodec.Decode(
            participant.RecoveryPayload.Span
        );
        Assert.True(
            ZLinkActorRelocationAuthorityPayloadCodec.TryDecodeTargetAuthority(
                recovery.AuthorityPayload.Span,
                root.AggregateId,
                out var targetAuthority
            )
        );
        Assert.Equal("lobby-42", targetAuthority.CurrentSpotId);
        Assert.Equal(73UL, targetAuthority.CurrentSpotGeneration);
        Assert.Equal(ZLinkSpotKind.User, targetAuthority.CurrentSpotKind);
        Assert.Equal(RoutingId.From("target"), targetAuthority.NodeRid);
        Assert.Equal(9UL, targetAuthority.NodeGeneration);
        Assert.Equal("actors", targetAuthority.MeshName);
        Assert.Equal("target-owner", targetAuthority.OwnerId);
        Assert.Equal(4UL, targetAuthority.OwnerLeaseGeneration);
        Assert.Equal(42UL, participant.ObjectGeneration);
    }

    [Fact]
    public void Relocation_delivery_requires_exact_source_lease_expiry()
    {
        var now = DateTimeOffset.UtcNow;
        var source = new ZLinkActorRelocationSourceFence(
            "source-owner",
            3,
            RoutingId.From("source"),
            7
        );

        Assert.True(
            ZLinkFrameworkRuntime.IsExactSourceLeaseExpired(
                new ZLinkOwnerLeaseReadResult.Missing(),
                source.OwnerId,
                source.OwnerLeaseGeneration
            )
        );
        Assert.True(
            ZLinkFrameworkRuntime.IsExactSourceLeaseExpired(
                new ZLinkOwnerLeaseReadResult.Found(
                    new ZLinkLocationOwnerToken("source-owner", 4),
                    now.AddMinutes(1),
                    now
                ),
                source.OwnerId,
                source.OwnerLeaseGeneration
            )
        );
        Assert.True(
            ZLinkFrameworkRuntime.IsExactSourceLeaseExpired(
                new ZLinkOwnerLeaseReadResult.Found(
                    new ZLinkLocationOwnerToken("source-owner", 3),
                    now,
                    now
                ),
                source.OwnerId,
                source.OwnerLeaseGeneration
            )
        );
        Assert.False(
            ZLinkFrameworkRuntime.IsExactSourceLeaseExpired(
                new ZLinkOwnerLeaseReadResult.Found(
                    new ZLinkLocationOwnerToken("source-owner", 3),
                    now.AddMinutes(1),
                    now
                ),
                source.OwnerId,
                source.OwnerLeaseGeneration
            )
        );
    }

    [Fact]
    public void Replacement_target_preserves_root_and_fences_stale_attempt()
    {
        var relocationId = Guid.NewGuid();
        var id = new byte[16];
        relocationId.TryWriteBytes(id, bigEndian: true, out _);
        var root = ZLinkCanonicalActorRelocationWriter.CreateInitial(
            ZLinkStandaloneActorRelocationRuntime.CreateImmutableRoot(
                SourceAuthority(),
                SourceActorAuthority(),
                TargetDescriptor(),
                relocationId,
                ReadOnlyMemory<byte>.Empty,
                [],
                default
            ),
            applicationVersion: 7
        );
        var firstTarget = ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(
            ZLinkCanonicalParticipantRecoveryCodec
                .Decode(root.Participants[0].RecoveryPayload.Span)
                .AuthorityPayload.Span,
            out var decoded
        )
            ? decoded
            : throw new InvalidDataException();
        var initialState = new ZLinkCanonicalRelocationAuthorityState(
            BinaryPrimitives.ReadUInt64BigEndian(id),
            BinaryPrimitives.ReadUInt64BigEndian(id[8..]),
            1,
            RoutingId.From("source").ToHex(),
            7,
            "source-owner",
            3,
            firstTarget.NodeRid.ToHex(),
            firstTarget.NodeGeneration,
            firstTarget.OwnerId,
            firstTarget.OwnerLeaseGeneration,
            firstTarget.OwnerId,
            firstTarget.OwnerLeaseGeneration,
            firstTarget.NodeRid.ToHex(),
            firstTarget.NodeGeneration,
            4,
            "root-stable",
            17,
            7
        )
        {
            AggregateGeneration = root.AggregateGeneration,
        };
        var firstPayload = ZLinkCanonicalRelocationAuthorityStateCodec.ReplaceRelocationState(
            ZLinkActorAuthorityPayloadCodec.Encode(firstTarget),
            initialState,
            root
        );
        var firstSnapshot = PublishedSnapshot(firstPayload, firstTarget, 12);

        var replacementTarget = firstTarget with
        {
            CurrentSpotId = "replacement-entry",
            CurrentSpotGeneration = 9,
            OwnerId = "replacement-owner",
            OwnerLeaseGeneration = 5,
            NodeRid = RoutingId.From("replacement"),
            NodeGeneration = 9,
        };
        var replacementPayload = ZLinkCanonicalRelocationAuthorityStateCodec.ReplaceRelocationState(
            ZLinkActorAuthorityPayloadCodec.Encode(replacementTarget),
            initialState with
            {
                TargetAttemptGeneration = 2,
                TargetNodeRid = replacementTarget.NodeRid.ToHex(),
                TargetNodeGeneration = replacementTarget.NodeGeneration,
                TargetOwnerId = replacementTarget.OwnerId,
                TargetOwnerLeaseGeneration = replacementTarget.OwnerLeaseGeneration,
                CoordinatorOwnerId = replacementTarget.OwnerId,
                CoordinatorLeaseGeneration = replacementTarget.OwnerLeaseGeneration,
                CoordinatorNodeRid = replacementTarget.NodeRid.ToHex(),
                CoordinatorNodeGeneration = replacementTarget.NodeGeneration,
            },
            root
        );
        var replacementSnapshot = PublishedSnapshot(replacementPayload, replacementTarget, 13);

        Assert.True(
            ZLinkStandaloneActorRelocationTakeoverCoordinator.IsCurrentAttempt(
                firstSnapshot,
                relocationId,
                1,
                firstTarget
            )
        );
        Assert.False(
            ZLinkStandaloneActorRelocationTakeoverCoordinator.IsCurrentAttempt(
                replacementSnapshot,
                relocationId,
                1,
                firstTarget
            )
        );
        Assert.True(
            ZLinkStandaloneActorRelocationTakeoverCoordinator.IsCurrentAttempt(
                replacementSnapshot,
                relocationId,
                2,
                replacementTarget
            )
        );
        Assert.True(
            ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(
                replacementPayload,
                out var replacement
            )
        );
        Assert.Equal(initialState.RelocationHigh, replacement.RelocationHigh);
        Assert.Equal(initialState.RelocationLow, replacement.RelocationLow);
        Assert.Equal("root-stable", replacement.RelocationReference);
        Assert.Equal<uint>(17, replacement.RelocationChecksumCrc32c);
    }

    [Fact]
    public void Ingress_source_fence_survives_source_descriptor_restart()
    {
        var oldSource = new ZLinkServiceWireCodec.RequestSourceFence(
            "source-owner-old",
            3,
            RoutingId.From("source"),
            7
        );
        var restartedSource = new ZLinkServiceWireCodec.RequestSourceFence(
            "source-owner-new",
            9,
            RoutingId.From("source"),
            8
        );
        var frame = AcceptedFrame(1, oldSource);

        var accepted = Assert.Single(
            ZLinkStandaloneActorRelocationRuntime.CreateAcceptedRecords([frame])
        );

        Assert.Equal(oldSource, accepted.RequestSource);
        Assert.NotEqual(restartedSource, accepted.RequestSource);
    }

    [Fact]
    public void Direct_handoff_admission_rejects_a_missing_source_fence()
    {
        var handoff = new ZLinkActorHandoffState("actor-1", TimeProvider.System);
        handoff.BeginCapture();
        var frame = AcceptedFrame(1);
        using var restored = ZLinkActorHandoffFrames.Restore(
            new ZLinkBackendActorRef(RoutingId.From("source"), "actor-1", 42),
            [frame]
        );

        Assert.Throws<ZLinkActorHandoffRejectedException>(() => handoff.TryCapture(restored[0]));
    }

    [Fact]
    public void Canonical_root_preserves_saved_request_route()
    {
        var source = SourceAuthority();
        var sourceActor = new ZLinkBackendActorRef(RoutingId.From("source"), "actor-1", 42);
        var requestSource = new ZLinkServiceWireCodec.RequestSourceFence(
            "caller-owner",
            13,
            RoutingId.From("caller"),
            17
        );
        var accepted = new ZLinkActorAcceptedRecord(
            AcceptedRequestFrame(requestSource, replyRouteId: 91),
            requestSource
        );
        var inventory = ZLinkStandaloneActorRelocationRuntime.CreateImmutableRoot(
            source,
            SourceActorAuthority(),
            TargetDescriptor(),
            Guid.NewGuid(),
            ReadOnlyMemory<byte>.Empty,
            [accepted],
            default
        );

        var canonical = ZLinkCanonicalActorRelocationWriter.CreateInitial(
            inventory,
            applicationVersion: 7
        );
        var participant = Assert.Single(canonical.Participants);
        var request = Assert.Single(participant.AcceptedJobs).CanonicalRequest;
        var recovery = ZLinkCanonicalParticipantRecoveryCodec.Decode(
            participant.RecoveryPayload.Span
        );
        Assert.True(
            ZLinkActorRelocationAuthorityPayloadCodec.TryDecodeTargetAuthority(
                recovery.AuthorityPayload.Span,
                canonical.AggregateId,
                out _
            )
        );

        Assert.False(canonical.CanonicalLogicalStream.IsEmpty);
        Assert.Equal<ulong>(91, request!.ReplyRouteId);
        var obsoleteTerminalVector = ZLinkRelocationEnvelopeCodec
            .Encode(canonical)
            .Concat(new byte[sizeof(uint)])
            .ToArray();
        Assert.Throws<InvalidDataException>(() =>
            ZLinkRelocationEnvelopeCodec.DecodeOwned(
                obsoleteTerminalVector,
                expectedStream: (
                    (ulong)obsoleteTerminalVector.Length,
                    GeneratedRelocationCodecConformanceTests.ReferenceCrc32C(obsoleteTerminalVector)
                )
            )
        );
        Assert.Equal(
            sourceActor,
            ZLinkCanonicalActorAcceptedJournal
                .Decode(participant.AcceptedJobs[0].RequireFrozenRecord(), 1)
                .TargetActor
        );
    }

    [Fact]
    public void Canonical_replay_validates_source_target_then_rebinds_current_target()
    {
        var sourceActor = new ZLinkBackendActorRef(RoutingId.From("source"), "actor-1", 42);
        var targetActor = new ZLinkBackendActorRef(RoutingId.From("target"), "actor-1", 42);
        var requestSource = new ZLinkServiceWireCodec.RequestSourceFence(
            "caller-owner",
            13,
            RoutingId.From("caller"),
            17
        );
        var accepted = ZLinkCanonicalActorAcceptedJournal
            .Decode(
                ZLinkCanonicalActorAcceptedJournal.Encode(
                    new ZLinkActorAcceptedRecord(
                        AcceptedRequestFrame(requestSource, 91),
                        requestSource
                    ),
                    sourceActor
                ),
                1
            )
            .Accepted;

        using var rebound = ZLinkActorHandoffFrames.RestoreCanonical(
            targetActor,
            sourceActor,
            [accepted]
        );

        Assert.Equal(targetActor, rebound[0].Actor);
        Assert.Equal(sourceActor, accepted.FrozenTargetActor);
        Assert.Throws<ZLinkRelocationDataLostException>(() =>
            ZLinkActorHandoffFrames.RestoreCanonical(
                targetActor,
                sourceActor with
                {
                    NodeRid = RoutingId.From("wrong-source"),
                },
                [accepted]
            )
        );
    }

    [Fact]
    public void Live_reply_payload_preserves_reply_route()
    {
        // The persisted reply is a big-endian u64 route followed by the raw reply frame.
        byte[] expected = [0, 0, 0, 0, 0, 0, 0, 91, 3, 5, 8];
        Assert.Equal(expected, ZLinkFrameworkRuntime.EncodeDurableActorReply(91, [3, 5, 8]));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task StandaloneCleanupCompletesWhenAuthorityIsMissingOrReowned(bool missing)
    {
        var target = TargetDescriptor();
        var owner = new ZLinkLocationOwnerToken(target.OwnerId, target.LeaseGeneration);
        var relocationId = Guid.NewGuid();
        var identity = ZLinkCanonicalActorRelocationWriter.CreateInitial(
            ZLinkStandaloneActorRelocationRuntime.CreateImmutableRoot(
                SourceAuthority(),
                SourceActorAuthority(),
                target,
                relocationId,
                ReadOnlyMemory<byte>.Empty,
                [],
                default
            ),
            applicationVersion: 7
        );
        var key = Assert.Single(identity.Participants).AuthorityKey;
        var store = new ProgressAuthorityStore(
            missing ? new ZLinkAuthorityKey("another-actor") : key,
            SourceAuthority() with
            {
                StoreVersion = "9",
            }
        );
        var coordinator = new ZLinkStandaloneActorRelocationProgressCoordinator(
            store,
            new ZLinkStandaloneActorRelocationTargetFence(
                relocationId,
                1,
                target.Rid,
                target.LifecycleGeneration,
                owner
            )
        );

        var observed = await coordinator.ReadOrNormalizedAsync(
            identity,
            owner,
            CancellationToken.None
        );
        Assert.Null(observed.Progress);
        Assert.Null(observed.Normalized);
        var normalized = await coordinator.NormalizeSteadyAsync(
            identity,
            owner,
            CancellationToken.None
        );
        Assert.Null(normalized);
        await Assert.ThrowsAsync<ZLinkRelocationDataLostException>(() =>
            coordinator.ReadAsync(identity, owner, CancellationToken.None).AsTask()
        );
    }

    [Fact]
    public async Task Canonical_target_normalizes_from_activated_without_source_mutation()
    {
        var relocationId = Guid.NewGuid();
        var requestSource = new ZLinkServiceWireCodec.RequestSourceFence(
            "caller-owner",
            13,
            RoutingId.From("caller"),
            17
        );
        var identity = ZLinkCanonicalActorRelocationWriter.CreateInitial(
            ZLinkStandaloneActorRelocationRuntime.CreateImmutableRoot(
                SourceAuthority(),
                SourceActorAuthority(),
                TargetDescriptor(),
                relocationId,
                ReadOnlyMemory<byte>.Empty,
                [
                    new ZLinkActorAcceptedRecord(
                        AcceptedRequestFrame(requestSource, 91),
                        requestSource
                    ),
                ],
                default
            ),
            applicationVersion: 7
        );
        var participant = Assert.Single(identity.Participants);
        var target = TargetDescriptor();
        var targetAuthority = SourceActorAuthority() with
        {
            State = ZLinkActorAuthorityState.Ready,
            CurrentSpotId = target.EntrySpotId!,
            CurrentSpotGeneration = target.LifecycleGeneration,
            CurrentSpotKind = ZLinkSpotKind.Entry,
            OwnerId = target.OwnerId,
            OwnerLeaseGeneration = checked((ulong)target.LeaseGeneration),
            MeshName = target.MeshName,
            NodeRid = target.Rid,
            NodeGeneration = target.LifecycleGeneration,
        };
        var id = new byte[16];
        relocationId.TryWriteBytes(id, bigEndian: true, out _);
        var canonicalPayload = ZLinkCanonicalRelocationAuthorityStateCodec.ReplaceRelocationState(
            ZLinkActorAuthorityPayloadCodec.Encode(targetAuthority),
            new ZLinkCanonicalRelocationAuthorityState(
                BinaryPrimitives.ReadUInt64BigEndian(id),
                BinaryPrimitives.ReadUInt64BigEndian(id[8..]),
                1,
                RoutingId.From("source").ToHex(),
                7,
                "source-owner",
                3,
                target.Rid.ToHex(),
                target.LifecycleGeneration,
                target.OwnerId,
                checked((ulong)target.LeaseGeneration),
                target.OwnerId,
                checked((ulong)target.LeaseGeneration),
                target.Rid.ToHex(),
                target.LifecycleGeneration,
                4,
                ZLinkStandaloneActorRelocationPrecommitCoordinator.DirectTransferReference,
                0,
                7
            )
            {
                AggregateGeneration = identity.AggregateGeneration,
            },
            identity
        );
        var authorityStore = new ProgressAuthorityStore(
            participant.AuthorityKey,
            PublishedSnapshot(canonicalPayload, targetAuthority, 12)
        );
        ValueTask<ZLinkSourceSettlementResult> SettleSourceAsync() =>
            ZLinkStandaloneActorRelocationRuntime.SettleSourceAsync(
                authorityStore,
                participant.AuthorityKey,
                SourceAuthority(),
                relocationId,
                target,
                TimeSpan.MaxValue,
                static () => true,
                static _ =>
                    throw new InvalidOperationException("The target CAS is already committed."),
                TimeSpan.Zero,
                CancellationToken.None,
                static () =>
                    throw new InvalidOperationException(
                        "A committed authority needs no route observation."
                    )
            );
        // Location runtime §10 confirms the target CAS independently of activation progress.
        var committed = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await authorityStore.ReadAuthorityAsync(participant.AuthorityKey)
        );
        var beforeActivation = await SettleSourceAsync();
        Assert.Equal(ZLinkSourceSettlement.TargetCommitted, beforeActivation.Outcome);
        Assert.Equal(committed.Snapshot.StoreVersion, beforeActivation.Snapshot!.StoreVersion);
        var owner = new ZLinkLocationOwnerToken(target.OwnerId, target.LeaseGeneration);
        var coordinator = new ZLinkStandaloneActorRelocationProgressCoordinator(
            authorityStore,
            new ZLinkStandaloneActorRelocationTargetFence(
                relocationId,
                1,
                target.Rid,
                target.LifecycleGeneration,
                owner
            )
        );
        var activating = await coordinator.AdvanceCanonicalPhaseAsync(
            identity,
            Pb.RelocationPhase.Committed,
            Pb.RelocationPhase.Activating,
            owner,
            CancellationToken.None
        );
        Assert.Equal((byte)LegacyPhase.Activating, activating.Canonical!.Phase);
        coordinator = new ZLinkStandaloneActorRelocationProgressCoordinator(
            authorityStore,
            new ZLinkStandaloneActorRelocationTargetFence(
                relocationId,
                1,
                target.Rid,
                target.LifecycleGeneration,
                owner
            )
        );
        var activated = await coordinator.AdvanceCanonicalPhaseAsync(
            identity,
            Pb.RelocationPhase.Activating,
            Pb.RelocationPhase.Activated,
            owner,
            CancellationToken.None
        );
        Assert.Equal((byte)LegacyPhase.Activated, activated.Canonical!.Phase);
        var activatedAuthority = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await authorityStore.ReadAuthorityAsync(participant.AuthorityKey)
        );
        var observedVersion = activatedAuthority.Snapshot.StoreVersion;
        var afterActivation = await SettleSourceAsync();
        Assert.Equal(ZLinkSourceSettlement.TargetCommitted, afterActivation.Outcome);
        Assert.Equal(
            activatedAuthority.Snapshot.StoreVersion,
            afterActivation.Snapshot!.StoreVersion
        );
        Assert.Equal(
            observedVersion,
            Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await authorityStore.ReadAuthorityAsync(participant.AuthorityKey)
                )
                .Snapshot.StoreVersion
        );
        var staleFences = new[]
        {
            new ZLinkStandaloneActorRelocationTargetFence(
                relocationId,
                2,
                target.Rid,
                target.LifecycleGeneration,
                owner
            ),
            new ZLinkStandaloneActorRelocationTargetFence(
                relocationId,
                1,
                RoutingId.From("old-target"),
                target.LifecycleGeneration,
                owner
            ),
            new ZLinkStandaloneActorRelocationTargetFence(
                relocationId,
                1,
                target.Rid,
                target.LifecycleGeneration + 1,
                owner
            ),
            new ZLinkStandaloneActorRelocationTargetFence(
                relocationId,
                1,
                target.Rid,
                target.LifecycleGeneration,
                new ZLinkLocationOwnerToken("old-owner", owner.LeaseGeneration)
            ),
        };
        foreach (var staleFence in staleFences)
        {
            var version = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await authorityStore.ReadAuthorityAsync(participant.AuthorityKey)
                )
                .Snapshot.StoreVersion;
            var stale = new ZLinkStandaloneActorRelocationProgressCoordinator(
                authorityStore,
                staleFence
            );
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                stale.ReadAsync(identity, owner, CancellationToken.None).AsTask()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
            Assert.Equal(
                version,
                Assert
                    .IsType<ZLinkAuthorityReadResult.Found>(
                        await authorityStore.ReadAuthorityAsync(participant.AuthorityKey)
                    )
                    .Snapshot.StoreVersion
            );
        }
        coordinator = new ZLinkStandaloneActorRelocationProgressCoordinator(
            authorityStore,
            new ZLinkStandaloneActorRelocationTargetFence(
                relocationId,
                1,
                target.Rid,
                target.LifecycleGeneration,
                owner
            )
        );
        var deferredHandoff = new ZLinkActorHandoffState("actor-1", TimeProvider.System);
        deferredHandoff.BeginCanonicalMaintenanceImport("handoff", []);
        deferredHandoff.MarkAuthorityCommitted("handoff", 42, 42);
        _ = deferredHandoff.PrepareCanonicalMaintenanceReplay("handoff");
        deferredHandoff.OpenTransferredActorDispatch("handoff");
        var deferredJoin = Assert.IsAssignableFrom<Task>(
            deferredHandoff.BeginDeferredJoinCapture()
        );
        Assert.False(deferredJoin.IsCompleted);

        authorityStore.FailNextCompareExchange();
        var unavailable = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            coordinator.NormalizeSteadyAsync(identity, owner, CancellationToken.None).AsTask()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, unavailable.Kind);
        Assert.False(deferredJoin.IsCompleted);

        await coordinator.NormalizeSteadyAsync(identity, owner, CancellationToken.None);
        deferredHandoff.Complete("handoff");
        await deferredJoin.WaitAsync(TimeSpan.FromSeconds(1));
        var deferredJoinSource = new ZLinkServiceWireCodec.RequestSourceFence(
            "source-owner",
            3,
            RoutingId.From("source"),
            7
        );
        using var deferredFrame = ZLinkActorHandoffFrames.Restore(
            new ZLinkBackendActorRef(RoutingId.From("target"), "actor-1", 42),
            [AcceptedFrame(91, deferredJoinSource)]
        );
        Assert.Equal(
            ZLinkActorHandoffCaptureResult.Captured,
            deferredHandoff.TryCapture(deferredFrame[0])
        );

        var final = await authorityStore.ReadAuthorityAsync(
            participant.AuthorityKey,
            CancellationToken.None
        );
        var found = Assert.IsType<ZLinkAuthorityReadResult.Found>(final);
        Assert.False(
            ZLinkRelocationAuthorityPayloadCodec.TryDecode(found.Snapshot.Payload.Span, out _)
        );
        Assert.True(
            ZLinkActorAuthorityPayloadCodec.TryDecode(found.Snapshot.Payload.Span, out var steady)
        );
        Assert.Equal(targetAuthority.ActorId, steady.ActorId);
    }

    [Theory]
    [InlineData("reloc/legacy", 0u)]
    [InlineData(
        ZLinkStandaloneActorRelocationPrecommitCoordinator.DirectTransferReference,
        0x12345678u
    )]
    public async Task Canonical_progress_read_rejects_non_direct_transfer_reference(
        string reference,
        uint checksumCrc32c
    )
    {
        var relocationId = Guid.NewGuid();
        var requestSource = new ZLinkServiceWireCodec.RequestSourceFence(
            "caller-owner",
            13,
            RoutingId.From("caller"),
            17
        );
        var identity = ZLinkCanonicalActorRelocationWriter.CreateInitial(
            ZLinkStandaloneActorRelocationRuntime.CreateImmutableRoot(
                SourceAuthority(),
                SourceActorAuthority(),
                TargetDescriptor(),
                relocationId,
                ReadOnlyMemory<byte>.Empty,
                [
                    new ZLinkActorAcceptedRecord(
                        AcceptedRequestFrame(requestSource, 91),
                        requestSource
                    ),
                ],
                default
            ),
            applicationVersion: 7
        );
        var participant = Assert.Single(identity.Participants);
        var target = TargetDescriptor();
        var targetAuthority = SourceActorAuthority() with
        {
            State = ZLinkActorAuthorityState.Ready,
            CurrentSpotId = target.EntrySpotId!,
            CurrentSpotGeneration = target.LifecycleGeneration,
            CurrentSpotKind = ZLinkSpotKind.Entry,
            OwnerId = target.OwnerId,
            OwnerLeaseGeneration = checked((ulong)target.LeaseGeneration),
            MeshName = target.MeshName,
            NodeRid = target.Rid,
            NodeGeneration = target.LifecycleGeneration,
        };
        var id = new byte[16];
        relocationId.TryWriteBytes(id, bigEndian: true, out _);
        var canonicalPayload = ZLinkCanonicalRelocationAuthorityStateCodec.ReplaceRelocationState(
            ZLinkActorAuthorityPayloadCodec.Encode(targetAuthority),
            new ZLinkCanonicalRelocationAuthorityState(
                BinaryPrimitives.ReadUInt64BigEndian(id),
                BinaryPrimitives.ReadUInt64BigEndian(id[8..]),
                1,
                RoutingId.From("source").ToHex(),
                7,
                "source-owner",
                3,
                target.Rid.ToHex(),
                target.LifecycleGeneration,
                target.OwnerId,
                checked((ulong)target.LeaseGeneration),
                target.OwnerId,
                checked((ulong)target.LeaseGeneration),
                target.Rid.ToHex(),
                target.LifecycleGeneration,
                4,
                reference,
                checksumCrc32c,
                7
            )
            {
                AggregateGeneration = identity.AggregateGeneration,
            },
            identity
        );
        var initialSnapshot = PublishedSnapshot(canonicalPayload, targetAuthority, 12);
        var authorityStore = new ProgressAuthorityStore(participant.AuthorityKey, initialSnapshot);
        var owner = new ZLinkLocationOwnerToken(target.OwnerId, target.LeaseGeneration);
        var coordinator = new ZLinkStandaloneActorRelocationProgressCoordinator(
            authorityStore,
            new ZLinkStandaloneActorRelocationTargetFence(
                relocationId,
                1,
                target.Rid,
                target.LifecycleGeneration,
                owner
            )
        );

        await Assert.ThrowsAsync<ZLinkRelocationDataLostException>(() =>
            coordinator.ReadAsync(identity, owner, CancellationToken.None).AsTask()
        );

        var after = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await authorityStore.ReadAuthorityAsync(participant.AuthorityKey)
        );
        Assert.Equal(initialSnapshot.StoreVersion, after.Snapshot.StoreVersion);
        Assert.True(initialSnapshot.Payload.Span.SequenceEqual(after.Snapshot.Payload.Span));
    }

    private static ZLinkAuthoritySnapshot SourceAuthority()
    {
        var sourceRid = RoutingId.From("source");
        return new ZLinkAuthoritySnapshot(
            "v9",
            ReadOnlyMemory<byte>.Empty,
            42,
            11,
            "source-owner",
            3,
            new ZLinkPlacementAllocation(
                ZLinkPlacementAllocationState.Active,
                ZLinkPlacementObjectKind.Actor,
                "player",
                new ZLinkMeshNodeDescriptorKey("mesh", sourceRid),
                7,
                new ZLinkCapacityVector(1, 0, null)
            ),
            null,
            DateTimeOffset.UtcNow
        );
    }

    private static ZLinkActorAuthorityPayload SourceActorAuthority() =>
        new(
            ZLinkActorAuthorityState.Ready,
            "player",
            "actor-1",
            "source-entry",
            7,
            ZLinkSpotKind.Entry,
            "source-owner",
            3,
            "mesh",
            RoutingId.From("source"),
            7
        );

    private static ZLinkAuthoritySnapshot PublishedSnapshot(
        ReadOnlyMemory<byte> payload,
        ZLinkActorAuthorityPayload target,
        ulong authorityOwnerGeneration
    ) =>
        new(
            authorityOwnerGeneration.ToString(),
            payload,
            42,
            authorityOwnerGeneration,
            target.OwnerId,
            checked((long)target.OwnerLeaseGeneration),
            new ZLinkPlacementAllocation(
                ZLinkPlacementAllocationState.Active,
                ZLinkPlacementObjectKind.Actor,
                target.StableType,
                new ZLinkMeshNodeDescriptorKey(target.MeshName, target.NodeRid),
                target.NodeGeneration,
                new ZLinkCapacityVector(1, 0, null)
            ),
            null,
            DateTimeOffset.UtcNow
        );

    private static ZLinkMeshNodeDescriptor TargetDescriptor() =>
        new(
            "mesh",
            RoutingId.From("target"),
            8,
            1,
            "tcp://127.0.0.1:1",
            new Dictionary<string, int>(),
            "plain",
            "target-owner",
            4,
            DateTimeOffset.UtcNow
        )
        {
            EntrySpotId = "target-entry",
        };

    private static ZLinkActorHandoffFrame AcceptedFrame(
        long arrivalIndex,
        ZLinkServiceWireCodec.RequestSourceFence? requestSource = null,
        byte messageFollowHopCount = 0
    )
    {
        var header = ZLinkStreamProtocolDefaults.EncodeHeader(
            new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Send,
                ZlinkStreamCodec.Raw,
                ZlinkStreamHeaderFlags.None,
                default,
                "packet",
                ZlinkStreamMetadata.Empty
            )
        );
        return new ZLinkActorHandoffFrame(
            Zlink.Framework.Runtime.Dispatch.ZLinkApplicationJobOrigin.Remote,
            [],
            0,
            RoutingId.From("source").ToBytes().ToArray(),
            [],
            checked((ulong)arrivalIndex),
            0,
            header.ToArray(),
            [(byte)(arrivalIndex % byte.MaxValue)],
            arrivalIndex,
            new ZLinkBackendActorRouteContext(
                new MeshOperationId(1, checked((ulong)arrivalIndex)),
                messageFollowHopCount,
                7,
                11,
                3
            ),
            7,
            requestSource,
            CanonicalEncodedLength: 1
        );
    }

    private static ZLinkActorHandoffFrame AcceptedRequestFrame(
        ZLinkServiceWireCodec.RequestSourceFence source,
        ulong replyRouteId,
        int ordinal = 1
    )
    {
        var header = ZLinkStreamProtocolDefaults.EncodeHeader(
            new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Request,
                ZlinkStreamCodec.Raw,
                ZlinkStreamHeaderFlags.HasRequestSeq,
                new ZlinkStreamRequestSeq(checked((ulong)ordinal)),
                "request",
                ZlinkStreamMetadata.Empty
            )
        );
        return new ZLinkActorHandoffFrame(
            Zlink.Framework.Runtime.Dispatch.ZLinkApplicationJobOrigin.Remote,
            [],
            0,
            source.NodeRid.ToBytes().ToArray(),
            [],
            checked((ulong)(70 + ordinal)),
            1,
            header.ToArray(),
            [checked((byte)(8 + ordinal))],
            ordinal,
            new ZLinkBackendActorRouteContext(
                new MeshOperationId(81, checked((ulong)(81 + ordinal))),
                0,
                7,
                11,
                3,
                ReplyRequestId: replyRouteId
            ),
            source.NodeGeneration,
            source,
            replyRouteId
        );
    }

    private sealed class DisposeProbe : IDisposable
    {
        private int _disposeCount;

        internal int DisposeCount => Volatile.Read(ref _disposeCount);

        public void Dispose() => Interlocked.Increment(ref _disposeCount);
    }

    private sealed class ProgressAuthorityStore(
        ZLinkAuthorityKey key,
        ZLinkAuthoritySnapshot snapshot
    ) : global::Zlink.Framework.UnitTests.ZLinkLocationStoreTestDouble
    {
        private ZLinkAuthoritySnapshot _snapshot = snapshot;
        private int _version = int.Parse(snapshot.StoreVersion);
        private readonly object _gate = new();
        private int _failNextCompareExchange;

        internal void FailNextCompareExchange() =>
            Interlocked.Exchange(ref _failNextCompareExchange, 1);

        public override ValueTask<ZLinkAuthorityReadResult> ReadAuthorityAsync(
            ZLinkAuthorityKey requested,
            CancellationToken cancellationToken = default
        )
        {
            lock (_gate)
                return ValueTask.FromResult<ZLinkAuthorityReadResult>(
                    requested == key
                        ? new ZLinkAuthorityReadResult.Found(_snapshot)
                        : new ZLinkAuthorityReadResult.Missing(DateTimeOffset.UtcNow)
                );
        }

        public override ValueTask<ZLinkAuthorityCompareExchangeResult> CompareExchangeAuthorityAsync(
            ZLinkAuthorityKey requested,
            string expectedStoreVersion,
            ZLinkAuthorityMutation mutation,
            CancellationToken cancellationToken = default
        )
        {
            if (Interlocked.Exchange(ref _failNextCompareExchange, 0) != 0)
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    "Injected authority Store CAS unavailability."
                );
            ZLinkAuthorityCompareExchangeResult result;
            lock (_gate)
            {
                if (
                    requested != key
                    || expectedStoreVersion != _snapshot.StoreVersion
                    || mutation is not ZLinkAuthorityMutation.Put put
                )
                    result = new ZLinkAuthorityCompareExchangeResult.Conflict(
                        new ZLinkAuthorityReadResult.Found(_snapshot)
                    );
                else
                {
                    _snapshot = _snapshot with
                    {
                        StoreVersion = (++_version).ToString(),
                        Payload = put.Payload.ToArray(),
                    };
                    result = new ZLinkAuthorityCompareExchangeResult.Stored(_snapshot);
                }
            }
            return ValueTask.FromResult(result);
        }
    }

    private sealed class ProgressRelocationStore : IZLinkRelocationRepository, IZLinkRelocationStore
    {
        private int _next;
        internal System.Collections.Concurrent.ConcurrentDictionary<
            string,
            byte[]
        > Payloads { get; } = [];

        public ValueTask<ZLinkBlobPutResult> PutAsync(
            ZLinkBlobReference reference,
            ReadOnlyMemory<byte> payload,
            TimeSpan retention,
            CancellationToken cancellationToken = default
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            var now = DateTimeOffset.UtcNow;
            var expiresAt = now + retention;
            if (Payloads.TryGetValue(reference.Value, out var current))
            {
                return ValueTask.FromResult<ZLinkBlobPutResult>(
                    current.AsSpan().SequenceEqual(payload.Span)
                        ? new ZLinkBlobPutResult.AlreadyStored(expiresAt, now)
                        : new ZLinkBlobPutResult.Conflict(now)
                );
            }
            return ValueTask.FromResult<ZLinkBlobPutResult>(
                Payloads.TryAdd(reference.Value, payload.ToArray())
                    ? new ZLinkBlobPutResult.Stored(expiresAt, now)
                    : new ZLinkBlobPutResult.Conflict(now)
            );
        }

        public ValueTask<ZLinkBlobReadResult> ReadAsync(
            ZLinkBlobReference reference,
            CancellationToken cancellationToken = default
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            var now = DateTimeOffset.UtcNow;
            return ValueTask.FromResult<ZLinkBlobReadResult>(
                Payloads.TryGetValue(reference.Value, out var payload)
                    ? new ZLinkBlobReadResult.Found(payload, now + TimeSpan.FromHours(24), now)
                    : new ZLinkBlobReadResult.Missing(now)
            );
        }

        public ValueTask<ZLinkBlobRenewResult> RenewAsync(
            ZLinkBlobReference reference,
            TimeSpan retention,
            CancellationToken cancellationToken = default
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            var now = DateTimeOffset.UtcNow;
            return ValueTask.FromResult<ZLinkBlobRenewResult>(
                Payloads.ContainsKey(reference.Value)
                    ? new ZLinkBlobRenewResult.Renewed(now + retention, now)
                    : new ZLinkBlobRenewResult.Missing(now)
            );
        }

        public ValueTask DeleteAsync(
            ZLinkBlobReference reference,
            CancellationToken cancellationToken = default
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            Payloads.TryRemove(reference.Value, out _);
            return ValueTask.CompletedTask;
        }

        public ValueTask<ZLinkRelocationStored> PutRelocationAsync(
            ReadOnlyMemory<byte> payload,
            TimeSpan retention,
            CancellationToken cancellationToken = default
        )
        {
            var reference = $"root-{Interlocked.Increment(ref _next)}";
            Payloads[reference] = payload.ToArray();
            var now = DateTimeOffset.UtcNow;
            return ValueTask.FromResult(
                new ZLinkRelocationStored(
                    reference,
                    ZLinkCrc32C.Compute(payload.Span),
                    now + retention,
                    now
                )
            );
        }

        public ValueTask<ZLinkRelocationStored> PutRelocationAtAsync(
            string reference,
            ReadOnlyMemory<byte> payload,
            TimeSpan retention,
            CancellationToken cancellationToken = default
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            ArgumentException.ThrowIfNullOrWhiteSpace(reference);
            Payloads[reference] = payload.ToArray();
            var now = DateTimeOffset.UtcNow;
            return ValueTask.FromResult(
                new ZLinkRelocationStored(
                    reference,
                    ZLinkCrc32C.Compute(payload.Span),
                    now + retention,
                    now
                )
            );
        }

        public ValueTask<ZLinkRelocationReadResult> GetRelocationAsync(
            string reference,
            CancellationToken cancellationToken = default
        ) =>
            ValueTask.FromResult<ZLinkRelocationReadResult>(
                Payloads.TryGetValue(reference, out var payload)
                    ? new ZLinkRelocationReadResult.Found(payload)
                    : new ZLinkRelocationReadResult.Missing()
            );

        public ValueTask<ZLinkRelocationRenewResult> RenewRelocationAsync(
            string reference,
            TimeSpan retention,
            CancellationToken cancellationToken = default
        )
        {
            var now = DateTimeOffset.UtcNow;
            return ValueTask.FromResult<ZLinkRelocationRenewResult>(
                Payloads.ContainsKey(reference)
                    ? new ZLinkRelocationRenewResult.Renewed(now + retention, now)
                    : new ZLinkRelocationRenewResult.Missing()
            );
        }

        public ValueTask<ZLinkRelocationDeleteResult> DeleteRelocationAsync(
            string reference,
            CancellationToken cancellationToken = default
        ) =>
            ValueTask.FromResult(
                Payloads.TryRemove(reference, out _)
                    ? ZLinkRelocationDeleteResult.Deleted
                    : ZLinkRelocationDeleteResult.Missing
            );
    }

    private sealed class HostedRecoveryActor(string actorId, IZLinkActorContext context)
        : IZLinkActor
    {
        public string ActorId { get; } = actorId;
        public IZLinkActorContext Context { get; } = context;
    }

    private sealed class HostedRecoveryActorFactory : IZLinkActorFactory<HostedRecoveryActor>
    {
        private static int _created;

        internal static int CreatedCount => Volatile.Read(ref _created);

        internal static void Reset() => Volatile.Write(ref _created, 0);

        public ValueTask<HostedRecoveryActor> CreateAsync(
            IZLinkActorContext context,
            CancellationToken cancellationToken = default
        )
        {
            Interlocked.Increment(ref _created);
            return ValueTask.FromResult(new HostedRecoveryActor(context.ActorId, context));
        }
    }

    [Fact]
    public void PreserveStateWith_wires_the_plain_relocation_adapter_invoker()
    {
        var builder = new ZLinkActorFactoryBuilder<TestActor>();
        builder.PreserveStateWith<PlainRelocationAdapter>();

        Assert.IsType<ZLinkActorRelocationAdapterInvoker<TestActor>>(
            builder.Relocation.AdapterInvoker
        );
    }

    private sealed class PlainRelocationAdapter : IZLinkActorRelocationAdapter<TestActor>
    {
        public ValueTask<byte[]> CaptureAsync(
            TestActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(Array.Empty<byte>());

        public ValueTask RestoreAsync(
            TestActor actor,
            ReadOnlyMemory<byte> payload,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;
    }
}
