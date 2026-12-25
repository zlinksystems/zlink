using System.Collections.Concurrent;
using System.Diagnostics;
using System.Reflection;
using System.Runtime.ExceptionServices;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

/// <summary>
/// Location runtime §6.1 and §10 and relocation flow §4.4 for a Spot that moves between two hosts:
/// the authority row settles the relocation for the source and for the target.
/// </summary>
public sealed class SpotRelocationSettlementTests
{
    private const string Mesh = RelocationBehaviorHost.MeshName;
    private const string SpotType = "settlement";
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);

    public enum SpotKind
    {
        SpotWide,
        PerActor,
        Instance,
    }

    /// <summary>The Store write of the target that waits for the test.</summary>
    public enum TargetWrite
    {
        None,
        Prepare,
        Commit,
    }

    /// <summary>What the source Store does after the Restore deadline passed.</summary>
    public enum StoreAnswer
    {
        FailedReads,
        LostPreserveResponse,
        FailedReadsBeforeRestore,
        EndedAggregateMark,
        LostRaceBeforeSteady,
    }

    /// <summary>Where the source reads the authority row.</summary>
    public enum SourceRead
    {
        Settlement,
        BeforeRestore,
    }

    [Theory]
    [InlineData(SpotKind.SpotWide, TargetWrite.Prepare)]
    [InlineData(SpotKind.SpotWide, TargetWrite.Commit)]
    [InlineData(SpotKind.PerActor, TargetWrite.Prepare)]
    [InlineData(SpotKind.PerActor, TargetWrite.Commit)]
    [InlineData(SpotKind.Instance, TargetWrite.Prepare)]
    [InlineData(SpotKind.Instance, TargetWrite.Commit)]
    public async Task Source_preserves_its_Spot_at_the_Restore_deadline(
        SpotKind kind,
        TargetWrite write
    )
    {
        await using var move = new Move(kind, write);
        await move.StartAsync();
        await move.WaitForTargetWriteAsync();
        move.Clock.Advance(move.Deadline);

        await move.AssertSourceTookTheSpotBackAsync();
        // The target gets its Store answer after the source settled.
        move.ReleaseTargetWrite();
        await move.AssertTargetDiscardedAsync();
        await move.AssertSourceTookTheSpotBackAsync();
    }

    [Theory]
    [InlineData(SpotKind.SpotWide)]
    [InlineData(SpotKind.PerActor)]
    public async Task Source_runs_its_copy_of_what_it_relayed_when_it_keeps_its_Spot(SpotKind kind)
    {
        await using var move = new Move(kind, TargetWrite.Commit);
        await move.StartAsync();
        await move.WaitForTargetWriteAsync();
        await move.HoldAfterCutoverAsync("late");
        // A source that relays before it reads the commit names the owner it still has.
        var relayed = move.RelayRequestToTargetAsync();
        move.Clock.Advance(move.Deadline);

        await move.AssertSourceTookTheSpotBackAsync("source:held", "source:late");
        move.ReleaseTargetWrite();
        await move.AssertTargetDiscardedAsync();
        await move.PassTargetRepliesAsync();
        // An answer of the target would be the result of the request that the source still has.
        Assert.False(relayed.IsCompleted);
        await move.AssertSourceTookTheSpotBackAsync("source:held", "source:late");
    }

    [Fact]
    public async Task Source_preserves_its_Spot_when_the_deadline_really_elapses()
    {
        await using var move = new Move(SpotKind.SpotWide, TargetWrite.Prepare)
        {
            // Real time also runs while the test prepares the move.
            Deadline = TimeSpan.FromSeconds(12),
        };
        await move.StartAsync();
        await move.WaitForTargetWriteAsync();

        await move.AssertSourceTookTheSpotBackAsync();
        move.ReleaseTargetWrite();
        await move.AssertTargetDiscardedAsync();
    }

    [Theory]
    [InlineData(StoreAnswer.FailedReads)]
    [InlineData(StoreAnswer.LostPreserveResponse)]
    [InlineData(StoreAnswer.FailedReadsBeforeRestore)]
    [InlineData(StoreAnswer.EndedAggregateMark)]
    [InlineData(StoreAnswer.LostRaceBeforeSteady)]
    public async Task Source_settles_again_until_the_Store_answers(StoreAnswer answer)
    {
        await using var move = new Move(
            SpotKind.SpotWide,
            answer == StoreAnswer.EndedAggregateMark ? TargetWrite.Commit : TargetWrite.Prepare
        );
        await move.StartAsync();
        await move.WaitForTargetWriteAsync();
        var failures = answer is StoreAnswer.FailedReads or StoreAnswer.FailedReadsBeforeRestore
            ? 3
            : 1;
        if (answer == StoreAnswer.EndedAggregateMark)
        {
            failures = 0;
            await move.EndAggregateWithoutCleanupAsync();
        }
        var preserved = 0;
        move.SourceStore.Intercept = (call, invoke) =>
        {
            if (
                call.IsRead
                && failures > 0
                && (
                    answer == StoreAnswer.FailedReads
                    || answer == StoreAnswer.FailedReadsBeforeRestore
                        && Volatile.Read(ref preserved) != 0
                )
            )
            {
                Interlocked.Decrement(ref failures);
                return Fail<ZLinkAuthorityReadResult>();
            }
            if (call.Ends)
                return PreserveAsync(invoke);
            if (
                call.Clears
                && answer == StoreAnswer.LostRaceBeforeSteady
                && Interlocked.Decrement(ref failures) == 0
            )
                return move.ConflictAsync();
            return invoke();
        };
        move.Clock.Advance(move.Deadline);

        await move.AssertSourceTookTheSpotBackAsync();
        Assert.True(failures <= 0, $"{failures} Store failures were not used.");
        move.ReleaseTargetWrite();
        await move.AssertTargetDiscardedAsync();

        async ValueTask<ZLinkAuthorityCompareExchangeResult> PreserveAsync(Func<object?> invoke)
        {
            var result = await (ValueTask<ZLinkAuthorityCompareExchangeResult>)invoke()!;
            if (result is ZLinkAuthorityCompareExchangeResult.Stored)
                Volatile.Write(ref preserved, 1);
            if (
                answer == StoreAnswer.LostPreserveResponse
                && Interlocked.Decrement(ref failures) == 0
            )
                throw new IOException("The Store response was lost.");
            return result;
        }
    }

    [Fact]
    public async Task Source_adopts_a_target_commit_that_it_reads_after_the_deadline()
    {
        await using var move = new Move(SpotKind.SpotWide, TargetWrite.None);
        await move.StartAsync();
        var answers = 0;
        var refused = 0;
        var ended = 0;
        await move.RelayHeldWorkAsync();
        move.SourceStore.Intercept = (call, invoke) =>
        {
            if (call.Ends)
                Interlocked.Increment(ref ended);
            if (!call.IsRead || Volatile.Read(ref answers) != 0)
                return invoke();
            Interlocked.Increment(ref refused);
            return Fail<ZLinkAuthorityReadResult>();
        };
        move.Transport.ReleaseCutoverSend.SetResult();
        Assert.Null(await move.Transport.TargetCutoverFailure.Task.WaitAsync(Limit));
        move.Clock.Advance(move.Deadline);
        var before = Volatile.Read(ref refused);
        await WaitAsync(() => Volatile.Read(ref refused) >= before + 2);
        Volatile.Write(ref answers, 1);

        Assert.Equal(
            ZLinkFrameworkRelocationOutcome.Relocated,
            (await move.Relocation.WaitAsync(Limit)).Outcome
        );
        Assert.Equal("target", await move.AskAsync(move.Target));
        Assert.Equal(["target:held"], move.Steps.Values);
        Assert.Equal(0, ended);
    }

    [Theory]
    [InlineData(SourceRead.Settlement)]
    [InlineData(SourceRead.BeforeRestore)]
    public async Task Source_stays_closed_when_another_owner_has_the_row(SourceRead place)
    {
        await using var move = new Move(SpotKind.SpotWide, TargetWrite.Prepare);
        await move.StartAsync();
        await move.WaitForTargetWriteAsync();
        var foreign = place == SourceRead.Settlement ? 1 : 0;
        var foreignReads = 0;
        var ended = 0;
        var steady = 0;
        move.SourceStore.Intercept = (call, invoke) =>
        {
            if (call.Clears)
                Interlocked.Increment(ref steady);
            if (call.Ends)
            {
                Interlocked.Increment(ref ended);
                Volatile.Write(ref foreign, 1);
            }
            if (!call.IsRead || Volatile.Read(ref foreign) == 0)
                return invoke();
            Interlocked.Increment(ref foreignReads);
            return ForeignAsync((ValueTask<ZLinkAuthorityReadResult>)invoke()!);
        };
        // The source reads one after another, so an earlier read has no part in the settlement.
        if (place == SourceRead.Settlement)
            await WaitAsync(() => Volatile.Read(ref foreignReads) != 0);
        move.Clock.Advance(move.Deadline);

        await move.AssertSourceStaysClosedAsync();
        Assert.Equal(place == SourceRead.Settlement ? 0 : 1, ended);
        Assert.Equal(0, steady);

        static async ValueTask<ZLinkAuthorityReadResult> ForeignAsync(
            ValueTask<ZLinkAuthorityReadResult> read
        ) =>
            await read is ZLinkAuthorityReadResult.Found found
                ? new ZLinkAuthorityReadResult.Found(
                    found.Snapshot with
                    {
                        OwnerId = "another-owner",
                    }
                )
                : throw new InvalidOperationException("The authority row is missing.");
    }

    [Theory]
    [InlineData(SourceRead.Settlement, false)]
    [InlineData(SourceRead.Settlement, true)]
    [InlineData(SourceRead.BeforeRestore, false)]
    [InlineData(SourceRead.BeforeRestore, true)]
    public async Task Source_stops_settling_at_a_stop_or_at_the_end_of_its_lease(
        SourceRead place,
        bool lease
    )
    {
        await using var move = new Move(SpotKind.SpotWide, TargetWrite.Prepare)
        {
            LeaseClock = lease ? new() : null,
        };
        await move.StartAsync();
        await move.WaitForTargetWriteAsync();
        var unreadable = place == SourceRead.Settlement ? 1 : 0;
        var refused = 0;
        var ended = 0;
        move.SourceStore.Intercept = (call, invoke) =>
        {
            if (call.Ends)
            {
                Interlocked.Increment(ref ended);
                Volatile.Write(ref unreadable, 1);
            }
            if (!call.IsRead || Volatile.Read(ref unreadable) == 0)
                return invoke();
            Interlocked.Increment(ref refused);
            return Fail<ZLinkAuthorityReadResult>();
        };
        // The source reads one after another, so an earlier read has no part in the settlement.
        if (place == SourceRead.Settlement)
            await WaitAsync(() => Volatile.Read(ref refused) != 0);
        move.Clock.Advance(move.Deadline);
        var before = Volatile.Read(ref refused);
        await WaitAsync(() => Volatile.Read(ref refused) >= before + 3);
        Assert.Equal(place == SourceRead.Settlement ? 0 : 1, ended);
        Assert.False(move.Relocation.IsCompleted);

        if (lease)
        {
            move.EndSourceLease();
            await move.AssertSourceStaysClosedAsync();
            return;
        }
        await move
            .Source.Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .ShutdownAsync(TimeSpan.FromMilliseconds(200))
            .AsTask()
            .WaitAsync(Limit);
        await ((Task)move.Relocation.WaitAsync(Limit)).ConfigureAwait(
            ConfigureAwaitOptions.SuppressThrowing | ConfigureAwaitOptions.ContinueOnCapturedContext
        );
        Assert.True(move.Relocation.IsCompleted);
        Assert.Empty(move.Steps.Values);
    }

    internal static object Fail<T>() =>
        ValueTask.FromException<T>(new IOException("The Store gave no answer."));

    internal static async Task WaitAsync(Func<bool> reached)
    {
        var started = Stopwatch.StartNew();
        while (!reached())
        {
            Assert.True(started.Elapsed < Limit, "The expected state was not reached.");
            await Task.Delay(5);
        }
    }

    /// <summary>One relocation of one Spot. The source runs on a clock that the test advances.</summary>
    private sealed class Move(SpotKind kind, TargetWrite write) : IAsyncDisposable
    {
        private readonly string _spotId = $"settlement-{Guid.NewGuid():N}";
        private readonly RelocationBehaviorTrace _trace = new();
        private readonly ZLinkInMemoryProviderLocationStore _store = new();
        private readonly SynchronizedRelocationStore _roots = new();
        private readonly TaskCompletionSource _targetWriteEntered = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private readonly TaskCompletionSource _targetWriteReleased = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private RelocationBehaviorHost? _source;
        private RelocationBehaviorHost? _target;
        private RelocationBehaviorHost? _caller;
        private ZLinkAuthoritySnapshot? _initial;
        private ZLinkSpotActivation? _activation;

        internal TimeSpan Deadline { get; init; } = TimeSpan.FromSeconds(30);
        internal AdvancingClock Clock { get; } = new();

        /// <summary>The clock of the source owner lease, when the test ends that lease.</summary>
        internal ManualTimeProvider? LeaseClock { get; init; }
        internal StepLog Steps { get; } = new();
        internal CanonicalRelocationTransportProbe Transport { get; private set; } = null!;
        internal AuthorityStoreProxy SourceStore { get; } = AuthorityStoreProxy.Create();
        internal AuthorityStoreProxy TargetStore { get; } = AuthorityStoreProxy.Create();
        internal Task<ZLinkFrameworkRelocationResult> Relocation { get; private set; } = null!;
        internal RelocationBehaviorHost Source => _source!;
        internal RelocationBehaviorHost Target => _target!;

        private ZLinkAuthorityKey Key => ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(_spotId);

        internal async Task StartAsync()
        {
            Transport = new(_trace, holdTargetReady: true);
            Transport.ReleaseTargetReadySend.SetResult();
            LeaseClock?.AdvanceWallClockOnly(DateTimeOffset.UtcNow - LeaseClock.GetUtcNow());
            _source = await StartHostAsync("source", serves: true);
            if (kind != SpotKind.Instance)
                await Source
                    .Services.GetRequiredService<IZLinkSpotManager>()
                    .GetOrCreate(_spotId, SpotType)
                    .InMesh(Mesh)
                    .Request(ZLinkMessage.Empty)
                    .Timeout(Limit)
                    .Async();
            Assert.Equal("source", await AskAsync(Source));
            _initial = await ReadRowAsync();
            _activation = Assert.Single(Source.Runtime.GetSpotNodeRuntime(Mesh).Spots);
            _target = await StartHostAsync("target", serves: true);
            _caller = await StartHostAsync("caller", serves: false);
            foreach (
                var (one, other) in new[] { (Source, Target), (Source, _caller), (Target, _caller) }
            )
                await RelocationBehaviorConformanceTests.WaitForRelocationPeerPairAsync(one, other);
            TargetStore.Hold = write switch
            {
                TargetWrite.Prepare => nameof(IZLinkLocationRepository.PrepareAggregateAsync),
                TargetWrite.Commit => nameof(IZLinkLocationRepository.CommitAggregateAsync),
                _ => null,
            };
            TargetStore.HoldAsync = async () =>
            {
                _targetWriteEntered.TrySetResult();
                await _targetWriteReleased.Task;
            };
            Relocation = Source
                .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                .RelocateAsync(
                    new ZLinkFrameworkRelocationOptions
                    {
                        Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                        Deadline = Deadline,
                    }
                )
                .AsTask();
        }

        // The source holds one message, relays its copy before the cutover and keeps its own.
        internal async Task RelayHeldWorkAsync()
        {
            await Transport.PrepareCallStarted.Task.WaitAsync(Limit);
            if (kind != SpotKind.Instance)
            {
                await _caller!
                    .Services.GetRequiredService<IZLinkSpotClient>()
                    .SendToSpot(_spotId, new SettlementStep("held"))
                    .Async();
                await WaitAsync(() => _activation!._serial.PendingApplicationCount != 0);
            }
            Transport.ReleasePrepareCall.SetResult();
            await Transport.CutoverSendStarted.Task.WaitAsync(Limit);
            Assert.Equal(kind == SpotKind.Instance ? 0 : 1, Transport.DataSendCount);
        }

        internal async Task WaitForTargetWriteAsync()
        {
            await RelayHeldWorkAsync();
            Transport.ReleaseCutoverSend.SetResult();
            await _targetWriteEntered.Task.WaitAsync(Limit);
        }

        internal void ReleaseTargetWrite() => _targetWriteReleased.TrySetResult();

        internal void EndSourceLease() =>
            LeaseClock!.AdvanceMonotonicOnly(
                Source.Runtime.Registration.Locations.Options.OwnerLeaseTtl
            );

        internal async Task HoldAfterCutoverAsync(string value)
        {
            await _caller!
                .Services.GetRequiredService<IZLinkSpotClient>()
                .SendToSpot(_spotId, new SettlementStep(value))
                .Async();
            await WaitAsync(() => RelocationCommitIngressTests.PendingBytes(_activation!) != 0);
        }

        internal async Task RelayRequestToTargetAsync()
        {
            var source = RelocationCommitIngressTests.Node(Source.Runtime);
            var target = RelocationCommitIngressTests.Node(Target.Runtime);
            source.ObserveSpotAuthority(
                Target.LocalNodeRid,
                _spotId,
                _initial!.ObjectGeneration,
                target.Status().LifecycleGeneration,
                _initial.AuthorityOwnerGeneration,
                RelocationCommitIngressTests.OwnerLease(target)
            );
            var parts = RelocationCommitIngressTests.Parts(
                new SettlementQuery(),
                ZLinkMessageKind.Request
            );
            try
            {
                await source.RequestToSpotDirectAsync(
                    "caller",
                    Target.LocalNodeRid,
                    _spotId,
                    _initial.ObjectGeneration,
                    parts,
                    SendFlags.None,
                    null,
                    Limit,
                    CancellationToken.None
                );
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(parts);
            }
        }

        // The target answers this request after the records before it.
        internal async Task PassTargetRepliesAsync()
        {
            var target = RelocationCommitIngressTests.Node(Target.Runtime);
            await RelocationCommitIngressTests.RefuseAsync(
                Source.Runtime,
                Target.LocalNodeRid,
                "absent",
                1,
                target.Status().LifecycleGeneration,
                1,
                RelocationCommitIngressTests.OwnerLease(target),
                "absent"
            );
        }

        internal Task AssertSourceTookTheSpotBackAsync() =>
            AssertSourceTookTheSpotBackAsync("source:held");

        internal async Task AssertSourceTookTheSpotBackAsync(params string[] steps)
        {
            var result = await Relocation.WaitAsync(Limit);
            Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, result.Outcome);
            Assert.Equal(ZLinkFrameworkRelocationReason.RelocationFailed, result.Reason);
            Assert.Equal(ZLinkFrameworkRuntimeState.Serving, SourceState());
            var row = await ReadRowAsync();
            Assert.Equal(_initial!.OwnerId, row.OwnerId);
            Assert.Equal(_initial.AuthorityOwnerGeneration, row.AuthorityOwnerGeneration);
            Assert.Null(row.Relocation);
            Assert.Equal("source", await AskAsync(Source));
            Assert.Equal("source", await AskAsync(Target));
            if (kind == SpotKind.Instance)
                return;
            Assert.Equal(steps, Steps.Values);
            var ticks = Steps.SourceTicks;
            await WaitAsync(() => Steps.SourceTicks > ticks);
        }

        internal async Task AssertSourceStaysClosedAsync()
        {
            Assert.Equal(
                ZLinkFrameworkRelocationOutcome.Blocked,
                (await Relocation.WaitAsync(Limit)).Outcome
            );
            Assert.Equal(ZLinkFrameworkRuntimeState.Error, SourceState());
            Assert.Empty(Steps.Values);
            var ticks = Steps.SourceTicks;
            await Task.Delay(200);
            Assert.Equal(ticks, Steps.SourceTicks);
        }

        internal async Task AssertTargetDiscardedAsync()
        {
            var stages = Target.Services.GetRequiredService<ZLinkSpotRetireTargetRuntime>();
            await WaitAsync(() => stages.ActiveStageCount == 0);
            Assert.Equal(1, stages.TerminalTombstoneCount);
            Assert.Empty(Target.Runtime.GetSpotNodeRuntime(Mesh).Spots);
        }

        // The target ended its aggregate and stopped before it cleared the participants.
        internal async Task EndAggregateWithoutCleanupAsync()
        {
            var repository = new ZLinkProviderLocationRepository(new OneWriteStore(_store));
            await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                repository
                    .AbortAggregateAsync(
                        ZLinkAggregateInventory.RelocationFence(Transport.RelocationId)
                    )
                    .AsTask()
            );
        }

        internal async ValueTask<ZLinkAuthorityCompareExchangeResult> ConflictAsync() =>
            new ZLinkAuthorityCompareExchangeResult.Conflict(
                new ZLinkAuthorityReadResult.Found(await ReadRowAsync())
            );

        internal async Task<string> AskAsync(RelocationBehaviorHost host)
        {
            var call = host
                .Services.GetRequiredService<IZLinkSpotClient>()
                .RequestToSpot(_spotId, new SettlementQuery())
                .Timeout(Limit);
            return await (
                kind == SpotKind.Instance ? call.InstanceSpot(SpotType).InMesh(Mesh) : call
            ).Async<string>();
        }

        public async ValueTask DisposeAsync()
        {
            Transport?.ReleasePrepareCall.TrySetResult();
            Transport?.ReleaseCutoverSend.TrySetResult();
            if (Relocation is { IsCompleted: false })
                await Source
                    .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                    .ShutdownAsync(TimeSpan.FromMilliseconds(100));
            ReleaseTargetWrite();
            foreach (var host in new[] { _caller, _target, _source })
                if (host is not null)
                    await host.DisposeAsync();
        }

        private ZLinkFrameworkRuntimeState SourceState() =>
            Source.Services.GetRequiredService<IZLinkFrameworkRuntime>().Status.State;

        private async ValueTask<ZLinkAuthoritySnapshot> ReadRowAsync() =>
            Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await new ZLinkProviderLocationRepository(_store).ReadAuthorityAsync(Key)
                )
                .Snapshot;

        private Task<RelocationBehaviorHost> StartHostAsync(string node, bool serves) =>
            RelocationBehaviorHost.StartAsync(
                node,
                _trace,
                _store,
                _roots,
                registerTargetSpot: false,
                timeProvider: node == "source" ? Clock : null,
                locationTimeProvider: node == "source" ? LeaseClock ?? TimeProvider.System : null,
                canonicalTransportProbe: Transport,
                configureServices: services => services.AddSingleton(Steps),
                beforeStart: services =>
                {
                    if (serves)
                        (node == "source" ? SourceStore : TargetStore).Install(services, Key);
                },
                configureObjects: (_, objects) =>
                {
                    if (!serves)
                        return;
                    if (kind == SpotKind.Instance)
                        objects.AddInstanceSpotFactory<SettlementInstanceSpot>(
                            SpotType,
                            static factory => factory.RecreateOnRelocation()
                        );
                    else
                        objects.AddSpotFactory<SettlementSpot>(
                            SpotType,
                            factory =>
                                factory
                                    .ExecutionMode(
                                        kind == SpotKind.PerActor
                                            ? ZLinkUserSpotExecutionMode.PerActor
                                            : ZLinkUserSpotExecutionMode.SpotWide
                                    )
                                    .RecreateOnRelocation()
                        );
                }
            );
    }

    /// <summary>
    /// Runs with the system clock. An advance moves the time and the timers together, so a timer
    /// that a deadline owns fires at that deadline.
    /// </summary>
    internal sealed class AdvancingClock : TimeProvider
    {
        private readonly object _gate = new();
        private readonly HashSet<AdvancedTimer> _timers = [];
        private TimeSpan _advanced;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override DateTimeOffset GetUtcNow()
        {
            lock (_gate)
                return System.GetUtcNow() + _advanced;
        }

        public override long GetTimestamp()
        {
            lock (_gate)
                return (Stopwatch.GetElapsedTime(0) + _advanced).Ticks;
        }

        internal void Advance(TimeSpan delta)
        {
            lock (_gate)
            {
                _advanced += delta;
                foreach (var timer in _timers)
                    timer.Advance(delta);
            }
        }

        public override ITimer CreateTimer(
            TimerCallback callback,
            object? state,
            TimeSpan dueTime,
            TimeSpan period
        ) => new AdvancedTimer(this, callback, state, dueTime, period);

        private sealed class AdvancedTimer : ITimer
        {
            private readonly AdvancingClock _owner;
            private readonly ITimer _timer;
            private TimeSpan _dueAt;
            private TimeSpan _period;
            private bool _armed;

            internal AdvancedTimer(
                AdvancingClock owner,
                TimerCallback callback,
                object? state,
                TimeSpan dueTime,
                TimeSpan period
            )
            {
                _owner = owner;
                _timer = System.CreateTimer(
                    value =>
                    {
                        lock (_owner._gate)
                            Arm(_period);
                        callback(value);
                    },
                    state,
                    Timeout.InfiniteTimeSpan,
                    Timeout.InfiniteTimeSpan
                );
                lock (_owner._gate)
                    _owner._timers.Add(this);
                Change(dueTime, period);
            }

            public bool Change(TimeSpan dueTime, TimeSpan period)
            {
                lock (_owner._gate)
                {
                    _period = period;
                    Arm(dueTime);
                    return _timer.Change(dueTime, period);
                }
            }

            internal void Advance(TimeSpan delta)
            {
                if (!_armed)
                    return;
                _dueAt -= delta;
                var remaining = _dueAt - Stopwatch.GetElapsedTime(0);
                _timer.Change(remaining > TimeSpan.Zero ? remaining : TimeSpan.Zero, _period);
            }

            private void Arm(TimeSpan dueTime)
            {
                _armed = dueTime != Timeout.InfiniteTimeSpan && dueTime >= TimeSpan.Zero;
                _dueAt = Stopwatch.GetElapsedTime(0) + (_armed ? dueTime : TimeSpan.Zero);
            }

            public void Dispose()
            {
                lock (_owner._gate)
                    _owner._timers.Remove(this);
                _timer.Dispose();
            }

            public ValueTask DisposeAsync()
            {
                Dispose();
                return ValueTask.CompletedTask;
            }
        }
    }

    /// <summary>Lets one Store write through. The next one fails.</summary>
    private sealed class OneWriteStore(IZLinkLocationStore inner) : IZLinkLocationStore
    {
        private int _writes;

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAsync(key, cancellationToken);

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);

        public ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        ) =>
            Interlocked.Increment(ref _writes) == 1
                ? inner.WriteAsync(request, cancellationToken)
                : ValueTask.FromException<ZLinkStoreWriteResult>(
                    new IOException("The Store gave no answer.")
                );
    }

    /// <summary>One call to the Location repository that concerns the moving Spot.</summary>
    internal readonly record struct AuthorityCall(string Name, object?[] Args, bool OfTheSpot)
    {
        internal bool IsRead =>
            OfTheSpot && Name == nameof(IZLinkLocationRepository.ReadAuthorityAsync);

        /// <summary>The Preserve write that ends the relocation.</summary>
        internal bool Ends =>
            Write is { ClearRelocation: false, Relocation.Phase: Pb.RelocationPhase.Aborted };

        /// <summary>The write that removes the ended relocation from the row.</summary>
        internal bool Clears => Write is { ClearRelocation: true };

        private ZLinkAuthorityMutation.Put? Write =>
            OfTheSpot && Name == nameof(IZLinkLocationRepository.CompareExchangeAuthorityAsync)
                ? Args[2] as ZLinkAuthorityMutation.Put
                : null;
    }

    public class AuthorityStoreProxy : DispatchProxy
    {
        private IZLinkLocationRepository _inner = null!;
        private ZLinkAuthorityKey _key;

        internal Func<AuthorityCall, Func<object?>, object?>? Intercept { get; set; }
        internal string? Hold { get; set; }
        internal Func<Task> HoldAsync { get; set; } = static () => Task.CompletedTask;

        internal static AuthorityStoreProxy Create() =>
            (AuthorityStoreProxy)Create<IZLinkLocationRepository, AuthorityStoreProxy>();

        /// <summary>
        /// Puts this proxy under the Spots of a host that is not started yet. The Location runtime
        /// keeps the repository itself.
        /// </summary>
        internal void Install(IServiceProvider services, ZLinkAuthorityKey key)
        {
            _ = services.GetRequiredService<ZLinkLocationRuntime>();
            var locations = services.GetRequiredService<ZLinkFrameworkRegistration>().Locations;
            _inner = locations.ResolveStore()!;
            _key = key;
            locations._repository = (IZLinkLocationRepository)(object)this;
        }

        protected override object? Invoke(MethodInfo? method, object?[]? args)
        {
            var call = new AuthorityCall(
                method!.Name,
                args ?? [],
                args is [ZLinkAuthorityKey key, ..] && key == _key
            );
            if (method.Name == Hold)
                return method.Name == nameof(IZLinkLocationRepository.PrepareAggregateAsync)
                    ? HeldAsync<ZLinkAggregatePrepareResult>()
                    : HeldAsync<ZLinkAggregateCommitResult>();
            return Intercept is { } intercept ? intercept(call, CallInner) : CallInner();

            object? CallInner()
            {
                try
                {
                    return method.Invoke(_inner, args);
                }
                catch (TargetInvocationException error) when (error.InnerException is not null)
                {
                    ExceptionDispatchInfo.Throw(error.InnerException);
                    throw;
                }
            }

            async ValueTask<T> HeldAsync<T>()
            {
                await HoldAsync();
                return await (ValueTask<T>)CallInner()!;
            }
        }
    }

    internal sealed class StepLog
    {
        private readonly ConcurrentQueue<string> _values = new();
        private int _sourceTicks;

        internal IReadOnlyList<string> Values => _values.ToArray();
        internal int SourceTicks => Volatile.Read(ref _sourceTicks);

        internal void Add(string value) => _values.Enqueue(value);

        internal void Tick() => Interlocked.Increment(ref _sourceTicks);
    }

    [ZLinkPacket("settlement-step")]
    private sealed record SettlementStep(string Value);

    [ZLinkPacket("settlement-query")]
    private sealed record SettlementQuery;

    private sealed class SettlementSpot(IZLinkSpotContext context) : IZLinkSpot
    {
        public IZLinkSpotContext Context { get; } = context;

        public void Configure()
        {
            Context.Handlers.AddPacket<StepHandler<SettlementSpot>>();
            Context.Handlers.AddPacket<QueryHandler<SettlementSpot>>();
        }

        public ValueTask<ZLinkSpotCreateResponse> OnCreateAsync(
            ZLinkMessage request,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(ZLinkSpotCreateResponse.Accept());

        public async ValueTask OnInitializeAsync(CancellationToken cancellationToken) =>
            await Context.AddTimer<TickHandler>(
                "tick",
                TimeSpan.FromMilliseconds(20),
                cancellationToken: cancellationToken
            );
    }

    private sealed class SettlementInstanceSpot(IZLinkInstanceSpotContext context)
        : IZLinkInstanceSpot
    {
        public IZLinkInstanceSpotContext Context { get; } = context;

        public void Configure()
        {
            Context.Handlers.AddPacket<QueryHandler<SettlementInstanceSpot>>();
        }
    }

    private sealed class TickHandler(StepLog steps, BehaviorNode node)
        : IZLinkSpotTimerHandler<SettlementSpot>
    {
        public ValueTask HandleAsync(
            SettlementSpot spot,
            ZLinkTimerTick tick,
            CancellationToken cancellationToken
        )
        {
            if (node.Name == "source")
                steps.Tick();
            return ValueTask.CompletedTask;
        }
    }

    private sealed class StepHandler<TSpot>(StepLog steps, BehaviorNode node)
        : IZLinkSpotPacketHandler<TSpot, SettlementStep>
        where TSpot : class
    {
        public ValueTask HandleAsync(
            TSpot spot,
            IZLinkMessageContext context,
            SettlementStep message,
            CancellationToken cancellationToken
        )
        {
            steps.Add($"{node.Name}:{message.Value}");
            return ValueTask.CompletedTask;
        }
    }

    private sealed class QueryHandler<TSpot>(BehaviorNode node)
        : IZLinkSpotRequestHandler<TSpot, SettlementQuery, string>
        where TSpot : class
    {
        public ValueTask<string> HandleAsync(
            TSpot spot,
            IZLinkMessageContext context,
            SettlementQuery request,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(node.Name);
    }
}
