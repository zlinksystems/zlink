using System.Diagnostics;
using System.Reflection;
using System.Runtime.ExceptionServices;
using Microsoft.Extensions.DependencyInjection;
using Xunit.Abstractions;
using Zlink.Framework.Contracts.Messaging;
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
        public Task Spot_force_stop_is_bounded_with_uncooperative_replay_handler() =>
            RunForceStopAsync(SpotStopHold.UncooperativeReplay);

        [Fact]
        public Task Spot_force_stop_cancels_cutover_commit_under_publish_gate() =>
            RunForceStopAsync(SpotStopHold.Commit);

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
            var roots = new SynchronizedRelocationStore();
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
                if (hold != SpotStopHold.Commit)
                {
                    await handler.Entered.Task.WaitAsync(ObservationLimit);
                    Assert.False(
                        Assert.IsAssignableFrom<Task>(stage.AdmissionDrainTask).IsCompleted
                    );
                }
                Assert.Equal(0, stage.PublishGate.CurrentCount);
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
                // Spec 05 §14 hands a Store call that is still pending at expiry to its lifetime
                // owner and ends as TeardownFailed. This test checks the cooperative path, so it
                // expires the deadline at an instant with no pending Store call.
                await ExpireShutdownDeadlineWhenStoreIsIdleAsync(
                    targetClock,
                    target.Runtime.Registration.Locations,
                    shutdownTimeout
                );
                ZLinkFrameworkTerminationResult stopped;
                try
                {
                    // Only the uncooperative handler needs the bounded teardown to elapse.
                    var bounded = Stopwatch.StartNew();
                    while (
                        hold == SpotStopHold.UncooperativeReplay
                        && !termination.IsCompleted
                        && bounded.Elapsed < ObservationLimit
                    )
                    {
                        await Task.WhenAny(termination, Task.Delay(10));
                        targetClock.AdvanceMonotonic(shutdownTimeout);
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
                if (hold == SpotStopHold.UncooperativeReplay)
                {
                    // Under submit and completion §9, an already-running handler can outlive a canceled wait.
                    Assert.True(handler.Canceled.Task.IsCompletedSuccessfully);
                    Assert.False(handler.Release.Task.IsCompleted);
                    Assert.False(handler.Exited.Task.IsCompleted);
                }
                if (hold == SpotStopHold.Replay)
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
                    roots,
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

        private static async Task ExpireShutdownDeadlineWhenStoreIsIdleAsync(
            ControllableTimeProvider clock,
            ZLinkLocationRegistration registration,
            TimeSpan timeout
        )
        {
            const BindingFlags Private = BindingFlags.Instance | BindingFlags.NonPublic;
            var registrationType = typeof(ZLinkLocationRegistration);
            var storeGate = registrationType
                .GetField("_storeGate", Private)!
                .GetValue(registration)!;
            var lifetimes = (System.Collections.IDictionary)
                registrationType.GetField("_lifetimes", Private)!.GetValue(registration)!;
            var watch = Stopwatch.StartNew();
            while (watch.Elapsed < ObservationLimit)
            {
                Task? expired = null;
                // Holding every lifetime gate makes the idle check and the expiry one step: a Store
                // call submitted meanwhile waits and is refused after the expiry.
                lock (storeGate)
                {
                    var gates = new List<object>();
                    var idle = true;
                    foreach (var lifetime in lifetimes.Values)
                    {
                        var type = lifetime.GetType();
                        var gate = type.GetField("_gate", Private)!.GetValue(lifetime)!;
                        Monitor.Enter(gate);
                        gates.Add(gate);
                        var pending = type.GetField("_pending", Private)!.GetValue(lifetime)!;
                        idle &=
                            (int)pending.GetType().GetProperty("Count")!.GetValue(pending)! == 0;
                    }
                    try
                    {
                        if (idle)
                            expired = clock.AdvanceMonotonicAndFireTimerAsync(timeout, timeout);
                    }
                    finally
                    {
                        foreach (var gate in gates)
                            Monitor.Exit(gate);
                    }
                }
                if (expired is not null)
                {
                    await expired.WaitAsync(ObservationLimit);
                    return;
                }
                await Task.Delay(1);
            }
            throw new TimeoutException("The Store calls did not become idle before the expiry.");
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
