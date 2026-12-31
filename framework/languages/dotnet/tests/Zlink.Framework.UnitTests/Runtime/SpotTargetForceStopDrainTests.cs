using System.Diagnostics;
using System.Reflection;
using System.Runtime.ExceptionServices;
using Microsoft.Extensions.DependencyInjection;
using Xunit.Abstractions;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;

namespace Zlink.Framework.UnitTests.Runtime
{
    public sealed class SpotTargetForceStopDrainTests(ITestOutputHelper output)
    {
        [Fact]
        public Task Spot_force_stop_observes_cooperative_replay_handler() =>
            RunForceStopAsync(SpotStopHold.Replay);

        [Fact]
        public Task Spot_force_stop_waits_for_uncooperative_replay_handler() =>
            RunForceStopAsync(SpotStopHold.UncooperativeReplay);

        [Fact]
        public Task Shutdown_completes_with_cooperative_spot_handler() =>
            RunShutdownAsync(SpotStopHold.Replay);

        [Fact]
        public Task Shutdown_waits_for_uncooperative_spot_handler() =>
            RunShutdownAsync(SpotStopHold.UncooperativeReplay);

        private async Task RunShutdownAsync(SpotStopHold hold)
        {
            var trace = new RelocationBehaviorTrace();
            var handler = new ForceStopReplayProbe(hold);
            trace.ConfigureTarget = context =>
                context.Handlers.AddPacket<ForceStopReplayHandler<BehaviorTargetSpot>>();
            var store = new CountingLocationStore();
            var clock = new ControllableTimeProvider();
            var spotId = $"shutdown-force-stop-spot-{Guid.NewGuid():N}";
            await using var host = await RelocationBehaviorHost.StartAsync(
                "shutdown-target",
                trace,
                store,
                registerTargetSpot: true,
                timeProvider: clock,
                configureServices: services => services.AddSingleton(handler)
            );
            Task<ZLinkFrameworkTerminationResult>? shutdown = null;
            try
            {
                _ = await host
                    .Services.GetRequiredService<IZLinkSpotManager>()
                    .GetOrCreate(spotId, RelocationBehaviorHost.SpotType)
                    .InMesh(RelocationBehaviorHost.MeshName)
                    .Request(ZLinkMessage.Empty)
                    .Timeout(TimeSpan.FromSeconds(10))
                    .Async();
                await host
                    .Services.GetRequiredService<IZLinkSpotClient>()
                    .SendToSpot(spotId, new ForceStopReplay())
                    .Async();
                await handler.Entered.Task.WaitAsync(ObservationLimit);

                var node = host.Runtime.GetSpotNodeRuntime(host.LocalNodeRid);
                var activation = Assert.Single(node.Spots, item => item.SpotId == spotId);
                store.Arm();
                using var countWritesAfterDeadline = host.Runtime.ForceStopToken.Register(
                    store.Arm
                );

                var shutdownTimeout = TimeSpan.FromSeconds(1);
                var deadlineArmed = clock.WaitForNextTimerAsync(shutdownTimeout);
                shutdown = host
                    .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                    .ShutdownAsync(shutdownTimeout)
                    .AsTask();
                await deadlineArmed.WaitAsync(ObservationLimit);
                await StopDeadlineExpiry.ExpireWhenStoreIsIdleAsync(
                    host.Runtime.Registration.Locations,
                    () => clock.AdvanceMonotonicAndFireTimerAsync(shutdownTimeout, shutdownTimeout)
                );
                var renewInterval = host
                    .Services.GetRequiredService<ZLinkLocationOptions>()
                    .OwnerLeaseRenewInterval;
                if (hold == SpotStopHold.UncooperativeReplay)
                {
                    await handler.Canceled.Task.WaitAsync(ObservationLimit);
                    Assert.False(shutdown.IsCompleted);
                    Assert.False(handler.Exited.Task.IsCompleted);
                    Assert.Contains(activation, node.Spots);
                    // Host relocation §14: owner-lease renewal continues while waiting for
                    // uncooperative application code, and is the only Store write permitted
                    // after the shutdown deadline.
                    var renewalObserved = store.WaitForNextOwnerLeaseRenewalAsync();
                    clock.Advance(renewInterval);
                    await renewalObserved.WaitAsync(ObservationLimit);
                }
                var renewalsBeforeCleanup = store.RenewalCallsAfterArmed;
                if (hold == SpotStopHold.UncooperativeReplay)
                    handler.Release.TrySetResult();
                var stopped = await shutdown.WaitAsync(ObservationLimit);
                Assert.True(host.Runtime.ForceStopToken.IsCancellationRequested);
                Assert.Equal(ZLinkFrameworkTerminationOutcome.ForceStopped, stopped.Outcome);
                Assert.Equal(ZLinkFrameworkTerminationReason.DeadlineExceeded, stopped.Reason);
                Assert.True(handler.Exited.Task.IsCompletedSuccessfully);
                if (hold == SpotStopHold.Replay)
                    Assert.False(handler.Release.Task.IsCompleted);
                Assert.DoesNotContain(activation, node.Spots);
                Assert.Null(
                    await host
                        .Services.GetRequiredService<ZLinkLocationLifecycle>()
                        .SpotLocations.GetTrackedGenerationAsync(
                            ZLinkSpotId.FromBoundary(spotId, RelocationBehaviorHost.SpotType)
                        )
                );
                Assert.True(
                    store.NonRenewalCallsAfterArmed == 0,
                    string.Join(" | ", store.NonRenewalRecordsAfterArmed)
                );
                // Host relocation §14: renewal stops once forced-stop cleanup starts, so no
                // renewal runs during cleanup and the renewal timer is disposed.
                Assert.Equal(renewalsBeforeCleanup, store.RenewalCallsAfterArmed);
                Assert.False(clock.HasTimerDueIn(renewInterval));
                store.Arm();
                clock.Advance(renewInterval);
                Assert.True(
                    store.CallsAfterArmed == 0,
                    string.Join(" | ", store.RecordsAfterArmed)
                );
            }
            finally
            {
                handler.Release.TrySetResult();
                if (handler.Entered.Task.IsCompletedSuccessfully)
                    await handler.Exited.Task.WaitAsync(ObservationLimit);
                if (shutdown is not null)
                    await shutdown.WaitAsync(ObservationLimit);
            }
        }

        [Fact]
        public Task Spot_force_stop_cancels_cutover_commit_under_publish_gate() =>
            RunForceStopAsync(SpotStopHold.Commit);

        [Fact]
        public async Task TryDrain_cancels_promptly_while_spot_handler_is_running()
        {
            var trace = new RelocationBehaviorTrace();
            var handler = new ForceStopReplayProbe(SpotStopHold.UncooperativeReplay);
            trace.ConfigureTarget = context =>
                context.Handlers.AddPacket<ForceStopReplayHandler<BehaviorTargetSpot>>();
            trace.ReleaseJoinHandler.TrySetResult();
            trace.ReleaseTargetLifecycle.TrySetResult();
            trace.ReleaseSourceLeave.TrySetResult();
            var store = new CountingLocationStore();
            var spotId = $"drain-cancel-spot-{Guid.NewGuid():N}";
            await using var host = await RelocationBehaviorHost.StartAsync(
                "drain-target",
                trace,
                store,
                registerTargetSpot: true,
                configureServices: services => services.AddSingleton(handler)
            );
            try
            {
                _ = await host
                    .Services.GetRequiredService<IZLinkSpotManager>()
                    .GetOrCreate(spotId, RelocationBehaviorHost.SpotType)
                    .InMesh(RelocationBehaviorHost.MeshName)
                    .Request(ZLinkMessage.Empty)
                    .Timeout(TimeSpan.FromSeconds(10))
                    .Async();
                await host
                    .Services.GetRequiredService<IZLinkSpotClient>()
                    .SendToSpot(spotId, new ForceStopReplay())
                    .Async();
                await handler.Entered.Task.WaitAsync(ObservationLimit);

                var node = host.Runtime.GetSpotNodeRuntime(host.LocalNodeRid);
                var activation = Assert.Single(node.Spots, item => item.SpotId == spotId);
                using var deadline = new CancellationTokenSource();
                var drain = host
                    .Runtime.TryDrainSpotsAsync(
                        relocate: false,
                        hostShutdown: true,
                        DateTimeOffset.UtcNow.AddMinutes(1),
                        deadline.Token
                    )
                    .AsTask();
                // Cancel only after the close has entered the quiescent wait, so
                // the deadline token is the only thing that can release it.
                var barrierWait = Stopwatch.StartNew();
                while (!activation.HasRelocationBarrier)
                {
                    Assert.True(
                        barrierWait.Elapsed < ObservationLimit,
                        "close barrier did not start"
                    );
                    await Task.Delay(5);
                }
                store.Arm();
                deadline.Cancel();

                await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                    drain.WaitAsync(ObservationLimit)
                );
                output.WriteLine(
                    $"storeCallsAfterArm={store.NonRenewalCallsAfterArmed}: "
                        + string.Join(" | ", store.NonRenewalRecordsAfterArmed)
                );
                Assert.True(
                    store.NonRenewalCallsAfterArmed == 0,
                    string.Join(" | ", store.NonRenewalRecordsAfterArmed)
                );
                Assert.False(handler.Release.Task.IsCompleted);
                // The cancelled host-shutdown close leaves the Spot tracked and
                // its location claimed, so forced-stop cleanup can close it.
                Assert.Contains(activation, node.Spots);
                Assert.NotNull(
                    await host
                        .Services.GetRequiredService<ZLinkLocationLifecycle>()
                        .SpotLocations.GetTrackedGenerationAsync(
                            ZLinkSpotId.FromBoundary(spotId, RelocationBehaviorHost.SpotType)
                        )
                );
            }
            finally
            {
                handler.Release.TrySetResult();
                if (handler.Entered.Task.IsCompletedSuccessfully)
                    await handler.Exited.Task.WaitAsync(ObservationLimit);
            }
        }

        private static readonly TimeSpan ObservationLimit = TimeSpan.FromSeconds(5);

        private async Task RunForceStopAsync(SpotStopHold hold)
        {
            using var flowListener = Environment.GetEnvironmentVariable(
                RelocationBehaviorHost.FlowPathEnvironmentVariable
            )
                is { } flowPath
                ? new TestHostMessageFlowListener($"{flowPath}.{hold}")
                : null;
            using var debugCapture = new SealStageDebugCapture();
            var trace = new RelocationBehaviorTrace();
            var handler = new ForceStopReplayProbe(hold);
            trace.ConfigureTarget = context =>
                context.Handlers.AddPacket<ForceStopReplayHandler<BehaviorTargetSpot>>();
            trace.ReleaseJoinHandler.TrySetResult();
            trace.ReleaseTargetLifecycle.TrySetResult();
            trace.ReleaseSourceLeave.TrySetResult();
            var probe = new CanonicalRelocationTransportProbe(trace);
            probe.ReleasePrepareCall.TrySetResult();
            var store = new ZLinkInMemoryProviderLocationStore();
            var spotId = $"force-stop-spot-{Guid.NewGuid():N}";
            // The target runs on a controllable clock so the Shutdown deadline expires at an
            // instant the test picks, not when a wall-clock timer happens to fire.
            var targetClock = new ControllableTimeProvider();
            var source = await StartHostAsync("source");
            RelocationBehaviorHost? target = null;
            SpotForceStopRepository? repository = null;
            Task? relocation = null;
            Task? shutdown = null;
            Exception? testFailure = null;
            Exception? cleanupFailure = null;
            try
            {
                _ = await source
                    .Services.GetRequiredService<IZLinkSpotManager>()
                    .GetOrCreate(spotId, RelocationBehaviorHost.SpotType)
                    .InMesh(RelocationBehaviorHost.MeshName)
                    .Request(ZLinkMessage.Empty)
                    .Timeout(TimeSpan.FromSeconds(10))
                    .Async();
                target = await StartHostAsync("target", targetClock);
                await RelocationBehaviorConformanceTests.WaitForRelocationPeerPairAsync(
                    source,
                    target
                );
                repository = SpotForceStopRepository.Install(
                    target.Runtime.Registration.Locations,
                    hold
                );
                var retire = target.Services.GetRequiredService<ZLinkSpotRetireTargetRuntime>();
                var admission = target
                    .Runtime.GetSpotNodeRuntime(target.LocalNodeRid)
                    .ActivationAdmission;
                relocation = source
                    .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                    .RelocateAsync(
                        new ZLinkFrameworkRelocationOptions
                        {
                            Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                            Deadline = TimeSpan.FromSeconds(10),
                        },
                        CancellationToken.None
                    )
                    .AsTask();

                await probe.CutoverSendStarted.Task.WaitAsync(ObservationLimit);
                var stage = Assert.Single(retire.ActiveStages);
                if (hold != SpotStopHold.Commit)
                {
                    await probe.SendBoundaryRecordBeforeCutoverAsync(
                        CreateAcceptedFrozenRecord(stage, spotId)
                    );
                    Assert.Equal(1, probe.DataSendCount);
                }
                probe.ReleaseCutoverSend.TrySetResult();
                await repository.Entered.Task.WaitAsync(ObservationLimit);
                if (hold == SpotStopHold.Commit)
                    Assert.Equal(0, stage.PublishGate.CurrentCount);
                else
                {
                    await handler.Entered.Task.WaitAsync(ObservationLimit);
                    Assert.False(
                        Assert.IsAssignableFrom<Task>(stage.AdmissionDrainTask).IsCompleted
                    );
                    // Progress removal must release the gate even while its Store write is held.
                    Assert.True(await stage.PublishGate.WaitAsync(ObservationLimit));
                    stage.PublishGate.Release();
                }
                Assert.Equal(1, retire.ActiveStageCount);
                Assert.False(target.Runtime.ForceStopToken.IsCancellationRequested);
                Assert.Equal(1, repository.ActiveCallbacks);

                var elapsed = Stopwatch.StartNew();
                var shutdownTimeout = TimeSpan.FromMilliseconds(100);
                var deadlineArmed = targetClock.WaitForNextTimerAsync(shutdownTimeout);
                var termination = target
                    .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                    .ShutdownAsync(shutdownTimeout)
                    .AsTask();
                shutdown = termination;
                await deadlineArmed.WaitAsync(ObservationLimit);
                await StopDeadlineExpiry.ExpireWhenStoreIsIdleAsync(
                    target.Runtime.Registration.Locations,
                    () =>
                        targetClock.AdvanceMonotonicAndFireTimerAsync(
                            shutdownTimeout,
                            shutdownTimeout
                        )
                );
                ZLinkFrameworkTerminationResult stopped;
                try
                {
                    if (hold == SpotStopHold.UncooperativeReplay)
                    {
                        await handler.Canceled.Task.WaitAsync(ObservationLimit);
                        Assert.False(termination.IsCompleted);
                        Assert.False(handler.Exited.Task.IsCompleted);
                        handler.Release.TrySetResult();
                    }
                    stopped = await termination.WaitAsync(ObservationLimit);
                }
                catch (TimeoutException)
                {
                    output.WriteLine(
                        $"{hold}: ShutdownAsync pending after {elapsed.ElapsedMilliseconds} ms. "
                            + $"Store canceled={repository.Canceled.Task.IsCompletedSuccessfully}, "
                            + $"handler canceled={handler.Canceled.Task.IsCompletedSuccessfully}"
                    );
                    throw;
                }
                output.WriteLine(
                    $"{hold}: {stopped.Outcome}/{stopped.Reason} after {elapsed.ElapsedMilliseconds} ms"
                );
                Assert.Equal(ZLinkFrameworkTerminationOutcome.ForceStopped, stopped.Outcome);
                Assert.Equal(ZLinkFrameworkTerminationReason.DeadlineExceeded, stopped.Reason);
                Assert.True(target.Runtime.ForceStopToken.IsCancellationRequested);
                Assert.True(repository.Canceled.Task.IsCompletedSuccessfully);
                Assert.Equal(0, repository.ActiveCallbacks);
                Assert.Equal(0, retire.ActiveStageCount);
                Assert.Equal(0, admission.Active);
                if (hold is SpotStopHold.Replay or SpotStopHold.UncooperativeReplay)
                    Assert.True(handler.Exited.Task.IsCompletedSuccessfully);
            }
            catch (Exception error)
            {
                testFailure = error;
                throw;
            }
            finally
            {
                handler.Release.TrySetResult();
                repository?.Release.TrySetResult();
                if (handler.Entered.Task.IsCompletedSuccessfully)
                    await ObserveCleanupAsync(() =>
                        handler.Exited.Task.WaitAsync(ObservationLimit)
                    );
                if (shutdown is not null)
                    await ObserveCleanupAsync(() => shutdown.WaitAsync(ObservationLimit));
                if (relocation is not null)
                {
                    await ObserveCleanupAsync(async () =>
                    {
                        if (probe.CutoverSendSubmitted.Task.IsCompletedSuccessfully)
                        {
                            await source
                                .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                                .ShutdownAsync(TimeSpan.FromMilliseconds(100));
                        }
                        else
                        {
                            await source.Runtime.ForceStopAsync(CancellationToken.None);
                        }
                    });
                }
                probe.ReleaseCutoverSend.TrySetResult();
                if (relocation is not null)
                    await ObserveCleanupAsync(() => relocation.WaitAsync(TimeSpan.FromSeconds(10)));
                if (target is not null)
                    await ObserveCleanupAsync(() => target.DisposeAsync().AsTask());
                await ObserveCleanupAsync(() => source.DisposeAsync().AsTask());
                if (testFailure is null && cleanupFailure is not null)
                    ExceptionDispatchInfo.Throw(cleanupFailure);
            }

            Task<RelocationBehaviorHost> StartHostAsync(
                string node,
                TimeProvider? timeProvider = null
            ) =>
                RelocationBehaviorHost.StartAsync(
                    node,
                    trace,
                    store,
                    timeProvider: timeProvider,
                    registerTargetSpot: true,
                    canonicalTransportProbe: probe,
                    relocateSpots: true,
                    configureServices: services => services.AddSingleton(handler)
                );

            async Task ObserveCleanupAsync(Func<Task> cleanup)
            {
                try
                {
                    await cleanup();
                }
                catch (Exception error)
                {
                    cleanupFailure ??= error;
                    output.WriteLine($"Spot relocation cleanup failed: {error}");
                }
            }
        }

        private static ZLinkServiceWireCodec.FrozenRecord CreateAcceptedFrozenRecord(
            TargetStage stage,
            string spotId
        )
        {
            var header = ZLinkEnvelopeCodec.EncodeHeader(
                new(
                    ZLinkMessageKind.Command,
                    stage.SourceMeshName,
                    "force-stop-replay",
                    "application/json",
                    null,
                    null,
                    null,
                    null,
                    null
                )
            );
            using var received = new ZLinkBackendRouteReceived(
                [header, Message.From("{}"u8.ToArray())],
                stage.SourceNodeRid,
                spotId,
                null,
                null,
                operationId: new MeshOperationId(1, 1),
                targetNodeGeneration: stage.TargetNodeLifecycleGeneration,
                authorityOwnerGeneration: stage.SpotParticipant.AuthorityOwnerGeneration,
                ownerLeaseGeneration: checked((ulong)stage.SourceOwner.LeaseGeneration),
                sourceNodeGeneration: stage.SourceNodeLifecycleGeneration,
                requestSource: new(
                    stage.SourceOwner.OwnerId,
                    checked((ulong)stage.SourceOwner.LeaseGeneration),
                    stage.SourceNodeRid,
                    stage.SourceNodeLifecycleGeneration
                )
            );
            var job = Assert.Single(
                ZLinkSpotRetireScheduler.ResolveFrozenAcceptedJobs([
                    new(1, ZLinkSpotAcceptedJournal.Encode(received)),
                ])
            );
            return ZLinkCanonicalSpotRelocationWriter.CreateAcceptedRecord(
                job,
                spotId,
                stage.SpotParticipant,
                stage.SourceNodeRid
            );
        }
    }

    internal enum SpotStopHold
    {
        Replay,
        UncooperativeReplay,
        Commit,
    }

    [ZLinkPacket("force-stop-replay")]
    internal sealed record ForceStopReplay;

    internal sealed class ForceStopReplayProbe(SpotStopHold hold)
    {
        internal TaskCompletionSource Entered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Canceled { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Exited { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal async ValueTask HandleAsync(CancellationToken cancellationToken)
        {
            using var registration = cancellationToken.Register(() => Canceled.TrySetResult());
            Entered.TrySetResult();
            try
            {
                await Release.Task.WaitAsync(
                    hold == SpotStopHold.UncooperativeReplay
                        ? CancellationToken.None
                        : cancellationToken
                );
            }
            finally
            {
                Exited.TrySetResult();
            }
        }
    }

    internal sealed class ForceStopReplayHandler<TSpot>(ForceStopReplayProbe probe)
        : IZLinkSpotPacketHandler<TSpot, ForceStopReplay>
        where TSpot : class
    {
        public ValueTask HandleAsync(
            TSpot spot,
            IZLinkMessageContext context,
            ForceStopReplay message,
            CancellationToken cancellationToken
        ) => probe.HandleAsync(cancellationToken);
    }

    // Counts Store writes after Arm(). Reads and scans also run on periodic
    // background loops, so only writes can show work started after a deadline.
    internal sealed class CountingLocationStore : IZLinkLocationStore
    {
        private readonly ZLinkInMemoryProviderLocationStore _inner = new();
        private readonly System.Collections.Concurrent.ConcurrentQueue<string> _records = new();
        private readonly System.Collections.Concurrent.ConcurrentQueue<string> _nonRenewalRecords =
            new();
        private int _callsAfterArmed;
        private int _nonRenewalCallsAfterArmed;
        private int _renewalCallsAfterArmed;
        private volatile bool _armed;
        private TaskCompletionSource? _nextRenewal;

        internal int CallsAfterArmed => Volatile.Read(ref _callsAfterArmed);

        internal string[] RecordsAfterArmed => _records.ToArray();

        internal int NonRenewalCallsAfterArmed => Volatile.Read(ref _nonRenewalCallsAfterArmed);

        internal int RenewalCallsAfterArmed => Volatile.Read(ref _renewalCallsAfterArmed);

        internal string[] NonRenewalRecordsAfterArmed => _nonRenewalRecords.ToArray();

        internal void Arm()
        {
            Volatile.Write(ref _callsAfterArmed, 0);
            Volatile.Write(ref _nonRenewalCallsAfterArmed, 0);
            Volatile.Write(ref _renewalCallsAfterArmed, 0);
            _records.Clear();
            _nonRenewalRecords.Clear();
            _armed = true;
        }

        internal Task WaitForNextOwnerLeaseRenewalAsync()
        {
            var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            Volatile.Write(ref _nextRenewal, tcs);
            return tcs.Task;
        }

        // This in-memory fixture does not write isolation confirmation records alongside lease
        // renewals, so an owner-lease renewal writes only the single owner-lease Put with
        // Retention and a matching Version condition.
        private static bool IsOwnerLeaseRenewal(ZLinkStoreWriteRequest request) =>
            request.Mutations.Count == 1
            && request.Mutations[0] is ZLinkStoreMutation.Put { Retention: not null } put
            && put.Key.Value.StartsWith("owner-lease\0", StringComparison.Ordinal)
            && request.Conditions.Any(condition =>
                condition is ZLinkStoreCondition.Version version && version.Key == put.Key
            );

        private void Count(string description, bool isOwnerLeaseRenewal)
        {
            if (!_armed)
                return;
            Interlocked.Increment(ref _callsAfterArmed);
            _records.Enqueue(description);
            if (isOwnerLeaseRenewal)
            {
                Interlocked.Increment(ref _renewalCallsAfterArmed);
            }
            else
            {
                Interlocked.Increment(ref _nonRenewalCallsAfterArmed);
                _nonRenewalRecords.Enqueue(description);
            }
        }

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => _inner.ReadAsync(key, cancellationToken);

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            var isRenewal = IsOwnerLeaseRenewal(request);
            Count(
                "write:"
                    + string.Join(
                        ",",
                        request.Mutations.Select(mutation =>
                            mutation switch
                            {
                                ZLinkStoreMutation.Put put => $"put:{put.Key.Value}",
                                ZLinkStoreMutation.Delete delete => $"delete:{delete.Key.Value}",
                                ZLinkStoreMutation.Add add => $"add:{add.Key.Value}",
                                _ => "?",
                            }
                        )
                    ),
                isRenewal
            );
            var result = await _inner.WriteAsync(request, cancellationToken).ConfigureAwait(false);
            if (isRenewal && result is ZLinkStoreWriteResult.Applied)
                Interlocked.Exchange(ref _nextRenewal, null)?.TrySetResult();
            return result;
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => _inner.ScanAsync(request, cancellationToken);
    }

    public class SpotForceStopRepository : DispatchProxy
    {
        private IZLinkLocationRepository _inner = null!;
        private SpotStopHold _hold;
        private int _held;
        private int _activeCallbacks;
        internal int ActiveCallbacks => Volatile.Read(ref _activeCallbacks);
        internal TaskCompletionSource Entered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Canceled { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal static SpotForceStopRepository Install(
            ZLinkLocationRegistration registration,
            SpotStopHold hold
        )
        {
            var repository = Create<IZLinkLocationRepository, SpotForceStopRepository>();
            var proxy = (SpotForceStopRepository)repository;
            proxy._inner = registration.ResolveStore()!;
            proxy._hold = hold;
            registration._repository = repository;
            return proxy;
        }

        protected override object? Invoke(MethodInfo? method, object?[]? args)
        {
            if (
                _hold == SpotStopHold.Commit
                && method!.Name == nameof(IZLinkLocationRepository.CommitAggregateAsync)
                && args
                    is [
                        ZLinkAggregateFence,
                        IReadOnlyList<ZLinkRelocationCompletionEntry>,
                        CancellationToken commitToken,
                        ZLinkAggregateCommitAttempt,
                    ]
                && Interlocked.Exchange(ref _held, 1) == 0
            )
                return HoldAsync<ZLinkAggregateCommitResult>(commitToken);
            if (
                _hold is SpotStopHold.Replay or SpotStopHold.UncooperativeReplay
                && method!.Name == nameof(IZLinkLocationRepository.CompareExchangeAuthorityAsync)
                && args
                    is [
                        ZLinkAuthorityKey,
                        string,
                        ZLinkAuthorityMutation.Put { ClearRelocation: true },
                        CancellationToken normalizeToken,
                    ]
                && Interlocked.Exchange(ref _held, 1) == 0
            )
                return HoldAsync<ZLinkAuthorityCompareExchangeResult>(normalizeToken);
            try
            {
                return method!.Invoke(_inner, args);
            }
            catch (TargetInvocationException error) when (error.InnerException is not null)
            {
                ExceptionDispatchInfo.Throw(error.InnerException);
                throw;
            }
        }

        private async ValueTask<T> HoldAsync<T>(CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _activeCallbacks);
            try
            {
                Entered.TrySetResult();
                await Release.Task.WaitAsync(cancellationToken);
                throw new IOException("The trial released the held Store write during cleanup.");
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                Canceled.TrySetResult();
                throw;
            }
            finally
            {
                Interlocked.Decrement(ref _activeCallbacks);
            }
        }
    }
}
