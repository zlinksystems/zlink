using System.Collections.Concurrent;
using System.Reflection;
using System.Runtime.ExceptionServices;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class RelocationBehaviorConformanceTests
{
    [Fact]
    public async Task Force_stop_retires_location_peers_before_transport_disposal()
    {
        using var flowListener = Environment.GetEnvironmentVariable(
            "ZLINK_RELOCATION_TEST_FLOW_PATH"
        )
            is { } flowPath
            ? new TestHostMessageFlowListener($"{flowPath}.force-stop")
            : null;
        var trace = new RelocationBehaviorTrace();
        var store = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            roots,
            true
        );
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            roots,
            true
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
        var sourceRid = source.LocalNodeRid;
        var repository = source.Runtime.Registration.Locations.ResolveStore()!;

        await source.Runtime.ForceStopAsync(CancellationToken.None);

        Assert.DoesNotContain(
            (await repository.ListMeshNodesAsync(RelocationBehaviorHost.MeshName, default)).Items,
            descriptor => descriptor.Rid == sourceRid
        );
    }

    // Host relocation flow 05 result table: a target whose Shutdown admission
    // seal is closed rejects the canonical PREPARE before any relay-ready reply.
    // That is an explicit Restore refusal (RelocationFailed), not a Store failure,
    // and the source workload is restored.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Source_relocate_to_shutdown_sealed_target_blocks_with_relocation_failed(
        bool spot
    ) => await RelocateToShutdownSealedTargetAsync(spot, holdSourceRead: false);

    [Fact]
    public async Task Shutdown_sealed_target_refusal_survives_deadline_during_source_authority_read() =>
        await RelocateToShutdownSealedTargetAsync(spot: false, holdSourceRead: true);

    private async Task RelocateToShutdownSealedTargetAsync(bool spot, bool holdSourceRead)
    {
        using var flowListener = Environment.GetEnvironmentVariable(
            RelocationBehaviorHost.FlowPathEnvironmentVariable
        )
            is { } flowPath
            ? new TestHostMessageFlowListener($"{flowPath}.sealed-target.{spot}")
            : null;
        using var debugCapture = new SealStageDebugCapture();
        var trace = new RelocationBehaviorTrace();
        trace.ReleaseJoinHandler.TrySetResult();
        trace.ReleaseTargetLifecycle.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();
        var probe = new CanonicalRelocationTransportProbe(trace);
        probe.ReleasePrepareCall.TrySetResult();
        probe.ReleaseCutoverSend.TrySetResult();
        var store = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        var objectId = $"sealed-{Guid.NewGuid():N}";
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            roots,
            spot,
            canonicalTransportProbe: probe,
            relocateSpots: spot
        );
        if (spot)
            _ = await source
                .Services.GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate(objectId, RelocationBehaviorHost.SpotType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(ZLinkMessage.Empty)
                .Timeout(TimeSpan.FromSeconds(10))
                .Async();
        else
            _ = await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(objectId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Timeout(TimeSpan.FromSeconds(10))
                .Async();
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            roots,
            spot,
            canonicalTransportProbe: probe,
            relocateSpots: spot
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
        target.Runtime.DrainAdmission.ClaimShutdown();
        var settlement = holdSourceRead
            ? ShutdownSettlementRepository.Install(
                source.Runtime.Registration.Locations,
                order: 0,
                holdReadAfter: probe.PrepareFailure.Task
            )
            : null;

        var relocation = source
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    // The held read waits for the whole deadline. The refusal comes far earlier.
                    Deadline = TimeSpan.FromSeconds(holdSourceRead ? 2 : 10),
                },
                CancellationToken.None
            )
            .AsTask();

        if (settlement is not null)
        {
            try
            {
                await Task.WhenAny(settlement.Blocked.Task, relocation);
                Assert.True(settlement.Blocked.Task.IsCompletedSuccessfully);
                var attemptExpired = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                using var registration = probe.PrepareCancellation.Register(() =>
                    attemptExpired.TrySetResult()
                );
                await Task.WhenAny(attemptExpired.Task, relocation);
                Assert.True(attemptExpired.Task.IsCompletedSuccessfully);
                Assert.False(settlement.SourceReadCancellation.IsCancellationRequested);
            }
            finally
            {
                settlement.Release.TrySetResult();
            }
        }

        var result = await relocation;
        Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, result.Outcome);
        Assert.Equal(ZLinkFrameworkRelocationReason.RelocationFailed, result.Reason);
        Assert.True(probe.PrepareCallStarted.Task.IsCompletedSuccessfully);
        Assert.True(probe.PrepareFailure.Task.IsCompletedSuccessfully);
        Assert.False(probe.ReadyReplyReceived.Task.IsCompleted);
        Assert.Equal(0, trace.TargetLifecycleAttemptCount);
    }

    // Common relocation §4.4 and Location runtime §10: the owner orders seal
    // against verification, including a successful CAS whose response is lost.
    [Theory]
    [InlineData(false, 0)]
    [InlineData(false, 1)]
    [InlineData(false, 2)]
    [InlineData(true, 0)]
    [InlineData(true, 1)]
    [InlineData(true, 2)]
    [InlineData(true, 3)]
    public async Task Target_shutdown_orders_seal_against_verified_cutover(bool spot, int order) =>
        await ShutdownTargetAsync(spot, order);

    [Theory]
    [InlineData("return")]
    [InlineData("throw")]
    [InlineData("expire")]
    public async Task Target_shutdown_waits_for_relocated_initialization_until_deadline(
        string completion
    ) => await ShutdownTargetAsync(true, 1, completion);

    [Fact]
    public async Task Host_relocation_14_cleanup_order() => await ShutdownTargetAsync(true, 4);

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task Actor_target_follows_host_relocation_section_fourteen(
        bool deadline,
        bool verified
    ) => await ShutdownTargetAsync(false, 0, holdAbort: deadline, verified: verified);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Actor_target_follows_location_runtime_section_ten(bool deadline) =>
        await ShutdownTargetAsync(false, 0, holdAbort: deadline, failRollback: true);

    [Fact]
    public async Task Actor_attempt_follows_location_runtime_section_ten() =>
        await ShutdownTargetAsync(false, 0, failRollback: true, replace: true);

    private async Task ShutdownTargetAsync(
        bool spot,
        int order,
        string? completion = null,
        bool holdAbort = false,
        bool verified = false,
        bool failRollback = false,
        bool replace = false
    )
    {
        using var flowListener = Environment.GetEnvironmentVariable(
            "ZLINK_RELOCATION_TEST_FLOW_PATH"
        )
            is { } flowPath
            ? new TestHostMessageFlowListener($"{flowPath}.{spot}.{order}.{completion}")
            : null;
        var observeWork = spot && order is 1 or 2;
        var expire = completion == "expire" || holdAbort;
        var failure = completion == "throw" ? new InvalidOperationException() : null;
        var diagnostics = new ConcurrentQueue<Exception>();
        var releaseInitialize = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var sourceSpot = new TaskCompletionSource<ZLinkUserSpotActivation>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var targetSpot = new TaskCompletionSource<ZLinkUserSpotActivation>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var trace = new RelocationBehaviorTrace();
        trace.HoldShutdownSaved = completion == "throw";
        trace.ReleaseJoinHandler.TrySetResult();
        if (order != 3)
            trace.ReleaseTargetLifecycle.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();
        var probe = new CanonicalRelocationTransportProbe(trace);
        probe.ReleasePrepareCall.TrySetResult();
        var store = new ZLinkInMemoryProviderLocationStore();
        ShutdownSettlementRepository? settlement = null;
        var roots = new SynchronizedRelocationStore();
        var objectId = $"shutdown-{Guid.NewGuid():N}";
        if (observeWork || order == 4)
            trace.InitializeTarget = (context, _) =>
            {
                sourceSpot.SetResult((ZLinkUserSpotActivation)context);
                return ValueTask.CompletedTask;
            };
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            roots,
            spot,
            canonicalTransportProbe: probe,
            relocateSpots: spot,
            configureServices: services => services.AddTransient<ShutdownWorkHandler>()
        );
        if (spot)
            _ = await source
                .Services.GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate(objectId, RelocationBehaviorHost.SpotType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(ZLinkMessage.Empty)
                .Timeout(TimeSpan.FromSeconds(10))
                .Async();
        else
            _ = await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(objectId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Timeout(TimeSpan.FromSeconds(10))
                .Async();
        if (observeWork)
        {
            trace.InitializeTarget = async (context, _) =>
            {
                trace.Record("initialize");
                targetSpot.TrySetResult((ZLinkUserSpotActivation)context);
                await releaseInitialize.Task;
                trace.Record("initialized");
                if (failure is not null)
                    throw failure;
            };
            trace.OnSpotClosing = (context, _) =>
            {
                if (context.Reason == ZLinkSpotCloseReason.HostShutdown)
                    trace.Record("closing");
                return ValueTask.CompletedTask;
            };
        }
        if (order == 4)
        {
            trace.InitializeTarget = (context, _) =>
            {
                targetSpot.TrySetResult((ZLinkUserSpotActivation)context);
                return ValueTask.CompletedTask;
            };
        }
        var sourceNode = source.Runtime.GetSpotNodeRuntime(RelocationBehaviorHost.MeshName);
        if (order == 4)
            source.Runtime.Registration.Locations.Options.MessageFollowDuration =
                TimeSpan.FromMilliseconds(100);
        var shutdownClock = completion == "expire" ? new ControllableTimeProvider() : null;
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            roots,
            spot,
            timeProvider: shutdownClock,
            canonicalTransportProbe: probe,
            relocateSpots: spot,
            configureServices: services => services.AddTransient<ShutdownWorkHandler>()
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
        using var relocationCancellation = new CancellationTokenSource();
        if (observeWork)
        {
            target.Runtime.ErrorSink.UnhandledCallbackException += diagnostics.Enqueue;
            var client = source.Services.GetRequiredService<IZLinkSpotClient>();
            await client.SendToSpot(objectId, new ShutdownWork("block")).Async();
            await trace.WaitAsync("blocked");
            await client.SendToSpot(objectId, new ShutdownWork("saved")).Async();
            await client.SendToSpot(objectId, new ShutdownWork("independent")).Async();
            var activation = await sourceSpot.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await WaitUntilAsync(() => activation._serial.PendingApplicationCount == 3);
        }
        var relocate = source
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    Deadline = TimeSpan.FromSeconds(10),
                },
                relocationCancellation.Token
            )
            .AsTask();
        try
        {
            if (observeWork)
            {
                await WaitUntilAsync(() => source.Runtime.DrainAdmission.IsSealed);
                var activation = await sourceSpot.Task;
                await WaitUntilAsync(() => activation._serial.HasRelocationBarrier);
                trace.Record("sourceSealed");
            }
            if (order == 3)
                await trace.WaitAsync("targetRestoreStarted");
            else
                await probe.CutoverSendStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            if (order == 4)
            {
                var activation = await sourceSpot.Task.WaitAsync(TimeSpan.FromSeconds(5));
                var queue = Assert.IsType<ZLinkSerialExecutionQueue>(
                    activation._serial.ActorIngressOwner
                );
                var claimed = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                // Resume the catalog inline before letting finalization dispose the state lane.
                var resumeClose = new TaskCompletionSource();
                var releaseDrain = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                trace.OnSpotClosing = (_, _) =>
                {
                    trace.Record("sourceClosing");
                    Assert.True(queue.TryPostNext(_ => new ValueTask(releaseDrain.Task), out _));
                    return ValueTask.CompletedTask;
                };
                sourceNode.Catalog.BeforeShutdownCloseForTest = owner =>
                {
                    Assert.Same(activation, owner);
                    claimed.TrySetResult();
                    return new ValueTask(resumeClose.Task);
                };
                var close = sourceNode
                    .Catalog.CloseLifecycleAsync(
                        ZLinkSpotClosingDeadline.After(TimeSpan.FromSeconds(5), TimeProvider.System)
                    )
                    .AsTask();
                try
                {
                    await claimed.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    probe.ReleaseCutoverSend.TrySetResult();
                    await relocate.WaitAsync(TimeSpan.FromSeconds(5));
                    await WaitUntilAsync(() => activation.IsDisposed);
                    using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
                    while (queue.TryPostNext(static _ => ValueTask.CompletedTask, out _))
                        await Task.Delay(1, timeout.Token);
                }
                finally
                {
                    resumeClose.TrySetResult();
                    releaseDrain.TrySetResult();
                }
                await close;
                Assert.Single(trace.Events, e => e == "sourceClosing");
                var published = await targetSpot.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.False(published.IsDisposed);
                Assert.Same(
                    published,
                    Assert.Single(
                        target.Runtime.GetSpotNodeRuntime(RelocationBehaviorHost.MeshName).Spots
                    )
                );
                var authority = Assert
                    .IsType<ZLinkAuthorityReadResult.Found>(
                        await target
                            .Runtime.Registration.Locations.ResolveStore()!
                            .ReadAuthorityAsync(
                                ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(objectId)
                            )
                    )
                    .Snapshot;
                Assert.Equal(target.LocalNodeRid, authority.Allocation.Descriptor.Rid);
                return;
            }
            settlement = ShutdownSettlementRepository.Install(
                target.Runtime.Registration.Locations,
                order
            );
            settlement.HoldAbort = holdAbort;
            var admission = target
                .Runtime.GetSpotNodeRuntime(RelocationBehaviorHost.MeshName, target.LocalNodeRid)
                .ActivationAdmission;
            if (verified || failRollback)
            {
                var standalone = target.Runtime.StandaloneActorRelocationRuntime;
                var slot = Assert.Single(standalone._targetAttempts.Values);
                var actor = slot.Stage!;
                Assert.Equal(1, admission.Active);
                if (failRollback)
                {
                    actor.ActorState.ClearAfterDestroy();
                    using var deadline = new CancellationTokenSource();
                    var closing = replace
                        ? standalone
                            .StageTargetAsync(
                                actor.Prepare with
                                {
                                    TargetAttemptGeneration = 2,
                                },
                                actor.Envelope,
                                actor.SourceNodeRid,
                                deadline.Token
                            )
                            .AsTask()
                        : standalone.SealAndDrainTargetAttemptsAsync(deadline.Token).AsTask();
                    var rollback = await Assert.ThrowsAsync<InvalidOperationException>(() =>
                        actor.Terminal.Task.WaitAsync(TimeSpan.FromSeconds(5))
                    );
                    if (holdAbort)
                    {
                        await settlement.Blocked.Task.WaitAsync(TimeSpan.FromSeconds(5));
                        Assert.False(closing.IsCompleted);
                        deadline.Cancel();
                    }
                    var drainFailure = await Record.ExceptionAsync(() =>
                        closing.WaitAsync(TimeSpan.FromSeconds(5))
                    );
                    Assert.Same(rollback, drainFailure);
                    if (replace)
                        await standalone.SealAndDrainTargetAttemptsAsync(deadline.Token);
                    Assert.Equal(1, settlement.AbortCount);
                    Assert.Equal(0, admission.Active);
                    if (holdAbort)
                        return;
                    var stored = Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
                        settlement.AbortResult
                    );
                    Assert.Equal(
                        Zlink.Framework.Runtime.Protocol.ServiceWireV1.RelocationPhase.Aborted,
                        stored.Snapshot.Relocation!.Phase
                    );
                    return;
                }
                await slot.RunAsync(() =>
                    actor.TakeVerifiedBoundary(
                        new ZLinkServiceWireCodec.RelocationCutoverRecord(
                            actor.Prepare.RelocationId,
                            actor.Prepare.TargetAttemptGeneration,
                            actor.Prepare.Coordinator,
                            ZLinkRelocationRole.Source,
                            actor.Prepare.Object,
                            0,
                            ZLinkRelocationBoundaryBatch.EncodeAndComputeChecksum([])
                        )
                    )
                );
            }
            Task? cutover = null;
            if (order is 1 or 2)
            {
                probe.ReleaseCutoverSend.TrySetResult();
                cutover = probe.CutoverSendSubmitted.Task;
                await settlement.Blocked.Task.WaitAsync(TimeSpan.FromSeconds(5));
            }
            var attempts = target.Services.GetRequiredService<ZLinkSpotRetireTargetRuntime>();
            if (completion is not null)
            {
                settlement.Release.TrySetResult();
                await trace.WaitAsync("initialize");
            }
            var stage = observeWork ? Assert.Single(attempts.ActiveStages) : null;
            if (failure is not null)
            {
                releaseInitialize.TrySetResult();
                await trace.ShutdownSavedStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            }
            ZLinkSpotActivation? targetShutdownActivation = null;
            if (failure is not null)
            {
                targetShutdownActivation = await targetSpot.Task.WaitAsync(TimeSpan.FromSeconds(5));
            }
            var stopTimeout = TimeSpan.FromSeconds(expire ? 1 : 3);
            var deadlineArmed = shutdownClock?.WaitForNextTimerAsync(stopTimeout);
            var shutdown = target
                .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                .ShutdownAsync(stopTimeout)
                .AsTask();
            await WaitUntilAsync(() => target.Runtime.DrainAdmission.IsSealedForShutdown);
            if (failure is not null)
                await WaitUntilAsync(() => targetShutdownActivation!._serial.HasClosingSeal);
            if (completion is not null && failure is null)
            {
                Assert.Equal(1, stage!.RelocationReadyDelivered);
                await WaitUntilAsync(() => stage.RelocatedInitialization is not null);
                Assert.False(stage.RelocatedInitialization!.IsCompleted);
                Assert.Equal(0, stage.Published);
                Assert.DoesNotContain("saved", trace.Events);
                Assert.Equal(0, stage.AdmissionOpened);
                Assert.False(shutdown.IsCompleted);
                if (expire)
                {
                    // Hold initialization across the deadline without handing off a Store call.
                    await deadlineArmed!.WaitAsync(TimeSpan.FromSeconds(5));
                    await StopDeadlineExpiry.ExpireWhenStoreIsIdleAsync(
                        target.Runtime.Registration.Locations,
                        () =>
                            shutdownClock!.AdvanceMonotonicAndFireTimerAsync(
                                stopTimeout,
                                stopTimeout
                            )
                    );
                    await WaitUntilAsync(() =>
                        target.Runtime.ForceStopToken.IsCancellationRequested
                    );
                    Assert.False(shutdown.IsCompleted);
                    Assert.DoesNotContain("initialized", trace.Events);
                    releaseInitialize.TrySetResult();
                    var forced = await shutdown.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.Equal(ZLinkFrameworkTerminationOutcome.ForceStopped, forced.Outcome);
                    Assert.False(target.Runtime.Registration.Locations.HandedOffStoreCalls);
                    Assert.Equal(ZLinkFrameworkTerminationReason.DeadlineExceeded, forced.Reason);
                    await trace.WaitAsync("initialized");
                    await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                        stage.RelocatedInitialization!.WaitAsync(TimeSpan.FromSeconds(5))
                    );
                    Assert.Equal(0, attempts.ActiveStageCount);
                    Assert.Equal(0, stage.Published);
                    Assert.Equal(0, stage.AdmissionOpened);
                    Assert.Equal(1, settlement.TargetCasCount);
                    Assert.DoesNotContain("saved", trace.Events);
                    Assert.DoesNotContain("independent", trace.Events);
                    Assert.Single(trace.Events, e => e == "initialize");
                    return;
                }
                releaseInitialize.TrySetResult();
                if (completion == "return")
                    await stage!.RelocatedInitialization!.WaitAsync(TimeSpan.FromSeconds(5));
            }
            if (failure is not null)
            {
                Assert.False(shutdown.IsCompleted);
                Assert.DoesNotContain("closing", trace.Events);
                trace.ReleaseShutdownSaved.TrySetResult();
                await trace.WaitAsync("independent").WaitAsync(TimeSpan.FromSeconds(5));
                await trace.WaitAsync("closing").WaitAsync(TimeSpan.FromSeconds(5));
            }
            if (order == 3)
            {
                Assert.False(shutdown.IsCompleted);
                Assert.True(
                    target.Runtime.DrainAdmission.SnapshotActorAdmissions().ActiveCount > 0
                );
                trace.ReleaseTargetLifecycle.TrySetResult();
            }
            if (holdAbort)
            {
                await settlement.Blocked.Task.WaitAsync(TimeSpan.FromSeconds(5));
                var forced = await shutdown.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(ZLinkFrameworkTerminationReason.DeadlineExceeded, forced.Reason);
                settlement.Release.TrySetResult();
                await settlement.Settled.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(1, settlement.AbortCount);
                Assert.Equal(0, admission.Active);
                return;
            }
            if (order is 0 or 3)
            {
                var stopped = await shutdown.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, stopped.Outcome);
                Assert.Equal(
                    0,
                    target
                        .Services.GetRequiredService<ZLinkSpotRetireTargetRuntime>()
                        .ActiveStageCount
                );
                Assert.Empty(
                    target.Runtime.StandaloneActorRelocationRuntime.SnapshotPendingAttemptNames()
                );
                if (order == 0)
                {
                    if (!spot)
                    {
                        Assert.Equal(1, settlement.AbortCount);
                        var stored = Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
                            settlement.AbortResult
                        );
                        Assert.Equal(
                            Zlink.Framework.Runtime.Protocol.ServiceWireV1.RelocationPhase.Aborted,
                            stored.Snapshot.Relocation!.Phase
                        );
                    }
                    await probe.DeliverCapturedCutoverAsync();
                    var sourceRid = source.LocalNodeRid;
                    var sourceState = await source.Runtime.EnsureStartedStateAsync(
                        CancellationToken.None
                    );
                    var sessionTerminal = new TaskCompletionSource<Guid>(
                        TaskCreationOptions.RunContinuationsAsynchronously
                    );
                    probe.OnSessionRelocationCompleted = (rid, relocationId) =>
                    {
                        if (rid == sourceRid)
                            sessionTerminal.TrySetResult(relocationId);
                    };
                    using var releaseCutover = sourceState.ForceStopTokenSource.Token.Register(() =>
                        probe.ReleaseCutoverSend.TrySetResult()
                    );
                    await source.Runtime.ForceStopAsync(CancellationToken.None);
                    _ = await relocate.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.Equal(
                        probe.RelocationId,
                        await sessionTerminal.Task.WaitAsync(TimeSpan.FromSeconds(5))
                    );
                }
                Assert.Equal(0, settlement.TargetCasCount);
            }
            else
            {
                if (completion is null)
                {
                    Assert.False(shutdown.IsCompleted);
                    if (spot)
                        Assert.Equal(
                            1,
                            target
                                .Services.GetRequiredService<ZLinkSpotRetireTargetRuntime>()
                                .ActiveStageCount
                        );
                    else
                        Assert.Single(
                            target.Runtime.StandaloneActorRelocationRuntime.SnapshotPendingAttemptNames()
                        );
                    if (spot && order == 1)
                    {
                        var targetRid = target.LocalNodeRid;
                        await WaitUntilAsync(async () =>
                            (
                                await target
                                    .Runtime.Registration.Locations.ResolveStore()!
                                    .ListMeshNodesAsync(RelocationBehaviorHost.MeshName, default)
                            ).Items.Any(descriptor =>
                                descriptor.Rid == targetRid
                                && descriptor.State == ZLinkFrameworkRuntimeState.Draining
                            )
                        );
                    }
                    settlement.Release.TrySetResult();
                    releaseInitialize.TrySetResult();
                }
                await cutover!.WaitAsync(TimeSpan.FromSeconds(5));
                await settlement.Settled.Task.WaitAsync(TimeSpan.FromSeconds(5));
                // Location runtime §9.1: the target owner lease and capacity
                // determine commit; a Draining descriptor does not invalidate it.
                // Response-loss tests apply the CAS before seal and confirm it with a read.
                if (spot && order == 1)
                    Assert.Equal(ZLinkAggregateCommitResult.Committed, settlement.CommitResult);
                else
                    Assert.True(
                        settlement.CommitResult
                            is ZLinkAuthorityCompareExchangeResult.Stored
                                or ZLinkAggregateCommitResult.Committed
                                or ZLinkAggregateCommitResult.AlreadyCommitted,
                        $"Target CAS result: {settlement.CommitResult}"
                    );
                Assert.Equal(1, settlement.TargetCasCount);
                var result = await shutdown.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, result.Outcome);
                Assert.Equal(ZLinkFrameworkTerminationReason.None, result.Reason);
                if (observeWork)
                {
                    Assert.Equal(1, stage!.RelocationReadyDelivered);
                    Assert.True(stage.RelocatedInitialization!.IsCompletedSuccessfully);
                    Assert.Equal(1, stage.Published);
                    Assert.Equal<string>(
                        ["initialize", "initialized", "saved", "independent", "closing"],
                        trace.Events.Where(e =>
                            e
                                is "initialize"
                                    or "initialized"
                                    or "saved"
                                    or "independent"
                                    or "closing"
                        )
                    );
                    if (failure is not null)
                        Assert.Single(diagnostics, error => ReferenceEquals(error, failure));
                }
            }
        }
        finally
        {
            if (observeWork)
                trace.Record("sourceSealed");
            releaseInitialize.TrySetResult();
            trace.ReleaseShutdownSaved.TrySetResult();
            if (failRollback && settlement is not null)
                settlement.HoldAbort = false;
            settlement?.Release.TrySetResult();
            trace.ReleaseTargetLifecycle.TrySetResult();
            if (holdAbort || failRollback)
            {
                // The source cannot publish the held cutover after this target has retired.
                var sourceState = await source.Runtime.EnsureStartedStateAsync(
                    CancellationToken.None
                );
                using var release = sourceState.ForceStopTokenSource.Token.Register(() =>
                    probe.ReleaseCutoverSend.TrySetResult()
                );
                await source.Runtime.ForceStopAsync(CancellationToken.None);
            }
            else
            {
                probe.ReleaseCutoverSend.TrySetResult();
                relocationCancellation.Cancel();
                await source.Runtime.ForceStopAsync(CancellationToken.None);
            }
            try
            {
                _ = await relocate;
            }
            catch (OperationCanceledException) when (relocationCancellation.IsCancellationRequested)
            { }
        }
    }
}

internal sealed record ShutdownWork(string Marker);

internal sealed class ShutdownWorkHandler(RelocationBehaviorTrace trace)
    : IZLinkSpotPacketHandler<BehaviorTargetSpot, ShutdownWork>
{
    public async ValueTask HandleAsync(
        BehaviorTargetSpot spot,
        IZLinkMessageContext context,
        ShutdownWork message,
        CancellationToken cancellationToken
    )
    {
        if (message.Marker == "block")
        {
            trace.Record("blocked");
            await trace.ObserveAsync("sourceSealed").WaitAsync(cancellationToken);
        }
        else if (message.Marker == "saved" && trace.HoldShutdownSaved)
        {
            trace.ShutdownSavedStarted.TrySetResult();
            await trace.ReleaseShutdownSaved.Task.WaitAsync(cancellationToken);
        }
        else
            trace.Record(message.Marker);
        if (message.Marker == "saved" && trace.HoldShutdownSaved)
            trace.Record(message.Marker);
    }
}

internal sealed class ShutdownBehaviorSpotAdapter(RelocationBehaviorTrace trace)
    : IZLinkSpotRelocationAdapter<BehaviorTargetSpot>
{
    public ValueTask<byte[]> CaptureAsync(BehaviorTargetSpot spot, CancellationToken token) =>
        ValueTask.FromResult(Array.Empty<byte>());

    public async ValueTask RestoreAsync(
        BehaviorTargetSpot spot,
        ReadOnlyMemory<byte> payload,
        CancellationToken token
    )
    {
        trace.Record("targetRestoreStarted");
        await trace.ReleaseTargetLifecycle.Task.WaitAsync(token);
    }
}

public class ShutdownSettlementRepository : DispatchProxy
{
    private IZLinkLocationRepository _inner = null!;
    private int _order;
    private bool _responseLost;
    private Task? _holdReadAfter;
    private bool _sourceReadHeld;
    internal CancellationToken SourceReadCancellation;
    internal bool HoldAbort;
    internal int AbortCount;
    internal object? AbortResult;
    internal int TargetCasCount;
    internal object? CommitResult;
    internal TaskCompletionSource Blocked { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    internal TaskCompletionSource Release { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    internal TaskCompletionSource Settled { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    internal static ShutdownSettlementRepository Install(
        ZLinkLocationRegistration registration,
        int order,
        Task? holdReadAfter = null
    )
    {
        var repository = Create<IZLinkLocationRepository, ShutdownSettlementRepository>();
        var proxy = (ShutdownSettlementRepository)repository;
        proxy._inner = registration.ResolveStore()!;
        proxy._order = order;
        proxy._holdReadAfter = holdReadAfter;
        registration._repository = repository;
        return proxy;
    }

    private async ValueTask<ZLinkAuthorityCompareExchangeResult> AbortAsync(object?[] args)
    {
        Interlocked.Increment(ref AbortCount);
        if (HoldAbort)
        {
            Blocked.TrySetResult();
            await Release.Task;
            Settled.TrySetResult();
            throw new IOException();
        }
        var result = await _inner.CompareExchangeAuthorityAsync(
            (ZLinkAuthorityKey)args[0]!,
            (string)args[1]!,
            (ZLinkAuthorityMutation)args[2]!,
            (CancellationToken)args[3]!
        );
        AbortResult = result;
        return result;
    }

    protected override object? Invoke(MethodInfo? method, object?[]? args)
    {
        if (
            method!.Name == nameof(IZLinkLocationRepository.CompareExchangeAuthorityAsync)
            && args![2]
                is ZLinkAuthorityMutation.Put
                {
                    Relocation.Phase: Zlink
                        .Framework
                        .Runtime
                        .Protocol
                        .ServiceWireV1
                        .RelocationPhase
                        .Aborted
                }
        )
            return AbortAsync(args);
        if (
            method.Name == nameof(IZLinkLocationRepository.CompareExchangeAuthorityAsync)
            && args![2]
                is ZLinkAuthorityMutation.Put
                {
                    GenerationTransition: ZLinkAuthorityGenerationTransition.NewOwner
                }
        )
            return CommitAsync(
                () =>
                    _inner.CompareExchangeAuthorityAsync(
                        (ZLinkAuthorityKey)args![0]!,
                        (string)args[1]!,
                        (ZLinkAuthorityMutation)args[2]!,
                        (CancellationToken)args[3]!
                    ),
                (CancellationToken)args![3]!
            );
        if (
            method.Name == nameof(IZLinkLocationRepository.CommitAggregateAsync)
            && args
                is [
                    ZLinkAggregateFence fence,
                    IReadOnlyList<ZLinkRelocationCompletionEntry> replies,
                    CancellationToken cancellationToken,
                    ZLinkAggregateCommitAttempt attempt,
                ]
        )
            return CommitAsync(
                () => _inner.CommitAggregateAsync(fence, replies, cancellationToken, attempt),
                cancellationToken
            );
        if (method.Name == nameof(IZLinkLocationRepository.ReadAuthorityAsync))
            return ReadAsync((ZLinkAuthorityKey)args![0]!, (CancellationToken)args[1]!);
        try
        {
            return method.Invoke(_inner, args);
        }
        catch (TargetInvocationException exception) when (exception.InnerException is not null)
        {
            ExceptionDispatchInfo.Throw(exception.InnerException);
            throw;
        }
    }

    private async ValueTask<T> CommitAsync<T>(Func<ValueTask<T>> commit, CancellationToken token)
    {
        Interlocked.Increment(ref TargetCasCount);
        if (_order == 1)
        {
            Blocked.TrySetResult();
            await Release.Task.WaitAsync(token);
        }
        var result = await commit();
        CommitResult = result;
        if (_order == 2)
        {
            _responseLost = true;
            throw new IOException("Injected loss of the applied target CAS response.");
        }
        Settled.TrySetResult();
        return result;
    }

    private async ValueTask<ZLinkAuthorityReadResult> ReadAsync(
        ZLinkAuthorityKey key,
        CancellationToken token
    )
    {
        if (!_sourceReadHeld && _holdReadAfter is { IsCompletedSuccessfully: true })
        {
            _sourceReadHeld = true;
            SourceReadCancellation = token;
            Blocked.TrySetResult();
            await Release.Task.WaitAsync(token);
        }
        if (_responseLost)
        {
            Blocked.TrySetResult();
            await Release.Task.WaitAsync(token);
        }
        var result = await _inner.ReadAuthorityAsync(key, token);
        if (_responseLost)
        {
            Assert.IsType<ZLinkAuthorityReadResult.Found>(result);
            Settled.TrySetResult();
        }
        return result;
    }
}
