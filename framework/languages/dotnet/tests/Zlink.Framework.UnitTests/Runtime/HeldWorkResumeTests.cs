using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests;

/// <summary>
/// Location runtime spec §5: work a local queue accepted before the gate paused runs exactly once
/// after the gate reopens, without another message arriving to wake its queue.
/// </summary>
public sealed class HeldWorkResumeTests
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(5);

    public enum HeldAt
    {
        // The delivery reaches the Actor mailbox after the gate paused.
        Mailbox,

        // The gate pauses after the mailbox turn started and before the Spot's Actor lane has the work.
        BetweenQueues,

        // The work already waits in the Spot's Actor lane when the gate pauses.
        ActorLane,

        // The handler yielded; only its resume waits in the Actor lane.
        YieldedTurn,
    }

    public static IEnumerable<object[]> MemberCases() =>
        from mode in new[]
        {
            ZLinkUserSpotExecutionMode.PerActor,
            ZLinkUserSpotExecutionMode.SpotWide,
        }
        from held in Enum.GetValues<HeldAt>()
        from actorLast in new[] { false, true }
        select new object[] { mode, held, actorLast };

    [Theory]
    [MemberData(nameof(MemberCases))]
    public async Task HeldMemberWorkRunsOnceWhenItsLastGateReopens(
        ZLinkUserSpotExecutionMode mode,
        HeldAt held,
        bool actorLast
    )
    {
        await using var host = await RecoveryHost.StartAsync(mode);
        var (actor, spot) = (host.Actor, host.Spot);
        var work = await host.HoldMemberWorkAsync(held);

        object first = actorLast ? spot : actor;
        object last = actorLast ? actor : spot;
        await host.ConfirmAsync(first);
        Assert.Equal(ZLinkObjectExecutionStatus.Paused, actor.ExecutionStatus);
        Assert.Equal(0, host.Calls);
        Assert.False(work.IsCompleted);
        await host.ConfirmAsync(last);

        await work.WaitAsync(Limit);
        await host.FlushMemberQueuesAsync();
        Assert.Equal(1, host.Calls);
    }

    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor, HeldAt.ActorLane)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide, HeldAt.ActorLane)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor, HeldAt.Mailbox)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide, HeldAt.Mailbox)]
    public async Task DiscardEndsHeldMemberWorkOnce(ZLinkUserSpotExecutionMode mode, HeldAt held)
    {
        await using var host = await RecoveryHost.StartAsync(mode);
        var work = await host.HoldMemberWorkAsync(held);
        await host.ConfirmAsync(host.Spot);

        await host
            .Runtime._actorSessionManager.DiscardLocationExecutionAsync(host.Actor)
            .AsTask()
            .WaitAsync(Limit);

        await Assert.ThrowsAnyAsync<Exception>(() => work.WaitAsync(Limit));
        Assert.True(work.IsCompleted);
        Assert.Equal(0, host.Calls);
    }

    public static IEnumerable<object[]> StopCases() =>
        from mode in new[]
        {
            ZLinkUserSpotExecutionMode.PerActor,
            ZLinkUserSpotExecutionMode.SpotWide,
        }
        from held in Enum.GetValues<HeldAt>()
        select new object[] { mode, held };

    [Theory]
    [MemberData(nameof(StopCases))]
    public async Task HostStopEndsHeldMemberWorkWhilePaused(
        ZLinkUserSpotExecutionMode mode,
        HeldAt held
    )
    {
        await using var host = await RecoveryHost.StartAsync(mode);
        var work = await host.HoldMemberWorkAsync(held);

        await host.Runtime.ForceStopAsync(CancellationToken.None).AsTask().WaitAsync(Limit * 2);

        await Assert.ThrowsAnyAsync<Exception>(() => work.WaitAsync(Limit));
        Assert.True(work.IsCompleted);
        Assert.Equal(0, host.Calls);
    }

    [Fact]
    public async Task ActorWakeAfterItsSpotStoppedIsIgnored()
    {
        await using var host = await RecoveryHost.StartAsync(ZLinkUserSpotExecutionMode.PerActor);
        await host.Spot.DisposeAsync().AsTask().WaitAsync(Limit);

        host.Spot._serial.SchedulePendingActor(host.Actor.RuntimeActorId);
        host.Actor.NotifyExecutionStatusChanged();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task HostStopEndsHeldSpotWorkWhilePaused(bool instance)
    {
        await using var host = await RecoveryHost.StartAsync(
            ZLinkUserSpotExecutionMode.SpotWide,
            instance
        );
        await host.PauseAsync();
        Task work;
        using (host.Runtime.EnterOperation())
            work = host
                .Spot._serial.ExecuteAsync(
                    (_, _) =>
                    {
                        host.Called();
                        return ValueTask.CompletedTask;
                    },
                    CancellationToken.None
                )
                .AsTask();
        await FlushAsync(host.Spot);
        Assert.False(work.IsCompleted);

        await host.Runtime.ForceStopAsync(CancellationToken.None).AsTask().WaitAsync(Limit * 2);

        await Assert.ThrowsAnyAsync<Exception>(() => work.WaitAsync(Limit));
        Assert.True(work.IsCompleted);
        Assert.Equal(0, host.Calls);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task HeldSpotWorkRunsOnceWhenTheSpotReopens(bool instance, bool yielded)
    {
        await using var host = await RecoveryHost.StartAsync(
            ZLinkUserSpotExecutionMode.SpotWide,
            instance
        );
        var spot = host.Spot;
        var release = NewSignal();
        var suspended = NewSignal();
        var running = spot
            ._serial.ExecuteAsync(
                async (_, ct) =>
                {
                    // Without a yield this turn keeps the gate, so the next work waits behind it.
                    var io = yielded
                        ? ZLinkSerialTurn.Current!.YieldFrameworkCallAsync(
                            _ => new ValueTask(release.Task),
                            ct
                        )
                        : new ValueTask(release.Task);
                    suspended.TrySetResult();
                    await io;
                    if (yielded)
                        host.Called();
                },
                CancellationToken.None
            )
            .AsTask();
        await suspended.Task.WaitAsync(Limit);
        var work = yielded
            ? running
            : spot
                ._serial.ExecuteAsync(
                    (_, _) =>
                    {
                        host.Called();
                        return ValueTask.CompletedTask;
                    },
                    CancellationToken.None
                )
                .AsTask();
        await host.PauseAsync();
        release.TrySetResult();
        await FlushAsync(spot);
        Assert.Equal(0, host.Calls);

        await host.ConfirmAsync(spot);

        await Task.WhenAll(running, work).WaitAsync(Limit);
        Assert.Equal(1, host.Calls);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PausedQueueHoldsAcceptedOperationAndRefusesNewOne(bool shared)
    {
        using var errors = new ZLinkRuntimeErrorSink();
        var status = ZLinkObjectExecutionStatus.Paused;
        await using var queue = NewQueue(errors, shared, () => status);
        var calls = 0;
        ZLinkSerialPostAdmission Post(out ZLinkSerialWorkItem item) =>
            queue.TryPostApplicationWithAdmission(
                _ =>
                {
                    calls++;
                    return ValueTask.CompletedTask;
                },
                out item
            );

        Assert.Equal(ZLinkSerialPostAdmission.Closed, Post(out _));
        ZLinkSerialWorkItem held;
        var operation = NewOperation();
        using (ZLinkFrameworkRuntime.EnterAcceptedOperation(operation))
            Assert.Equal(ZLinkSerialPostAdmission.Accepted, Post(out held));
        operation.Deactivate();
        using (ZLinkFrameworkRuntime.EnterAcceptedOperation(operation))
            Assert.Equal(ZLinkSerialPostAdmission.Closed, Post(out _));
        await queue.RunLifecycleAsync(_ => ValueTask.CompletedTask, CancellationToken.None);
        Assert.Equal(0, calls);

        status = ZLinkObjectExecutionStatus.Allowed;
        queue.NotifyReadiness();
        await held.Completion.WaitAsync(Limit);
        Assert.Equal(1, calls);
    }

    // The gate reopens and its wake passes after the consumer read Paused and before it restored
    // the selected work. The queue looks again after the restore, so this wake is not lost.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task WakeBeforePausedWorkIsRestoredIsNotLost(bool shared)
    {
        using var errors = new ZLinkRuntimeErrorSink();
        var status = ZLinkObjectExecutionStatus.Allowed;
        await using var queue = NewQueue(errors, shared, () => status);
        var ready = false;
        var calls = 0;
        var restored = 0;
        queue.GateOperation = operation =>
        {
            if (operation == ZLinkSerialGateOperation.PausedRestored)
                restored++;
        };
        Assert.Equal(
            ZLinkSerialPostAdmission.Accepted,
            queue.TryPostApplicationWithAdmission(
                _ =>
                {
                    calls++;
                    return ValueTask.CompletedTask;
                },
                false,
                out var item,
                ready: () => ready
            )
        );
        var selected = false;
        queue.ConsumerSelected = () =>
        {
            queue.ConsumerSelected = null;
            selected = true;
        };
        item.ExecutionAllowed = () =>
        {
            if (!selected)
                return status;
            selected = false;
            queue.NotifyReadiness();
            return ZLinkObjectExecutionStatus.Paused;
        };
        ready = true;
        queue.NotifyReadiness();

        await item.Completion.WaitAsync(Limit);
        Assert.Equal(1, restored);
        Assert.Equal(1, calls);
    }

    // A busy state lane runs the entry on another caller's thread, whose own operation is not
    // the one this request was accepted with.
    [Fact]
    public async Task ActorMailboxKeepsTheCallersAcceptedOperationAcrossABusyStateLane()
    {
        var status = ZLinkObjectExecutionStatus.Allowed;
        await using var mailbox = new ZLinkActorSerialExecutor { ExecutionAllowed = () => status };
        using var laneEntered = new ManualResetEventSlim();
        using var releaseLane = new ManualResetEventSlim();
        var occupant = Task.Run(() =>
            mailbox.AdmitDurablePrefix([
                new ZLinkActorDurableRecord(
                    _ => ValueTask.CompletedTask,
                    OnAdmitted: () =>
                    {
                        laneEntered.Set();
                        releaseLane.Wait(Limit);
                    }
                ),
            ])
        );
        Assert.True(laneEntered.Wait(Limit));
        try
        {
            status = ZLinkObjectExecutionStatus.Paused;
            var operation = NewOperation();
            Task entering = null!;
            var caller = new Thread(() =>
            {
                using (ZLinkFrameworkRuntime.EnterAcceptedOperation(operation))
                    entering = EnterAsync();
            })
            {
                IsBackground = true,
            };
            async Task EnterAsync()
            {
                using var turn = await mailbox.EnterAsync(CancellationToken.None);
            }
            caller.Start();
            // The caller blocks once its entry is queued behind the occupied state lane.
            Assert.True(
                SpinWait.SpinUntil(
                    () => caller.ThreadState.HasFlag(ThreadState.WaitSleepJoin),
                    Limit
                )
            );
            releaseLane.Set();
            await occupant.WaitAsync(Limit);
            Assert.True(caller.Join(Limit));
            await mailbox._queue.RunLifecycleAsync(
                _ => ValueTask.CompletedTask,
                CancellationToken.None
            );
            Assert.False(entering.IsCompleted);

            status = ZLinkObjectExecutionStatus.Allowed;
            mailbox.NotifyReadiness();
            await entering.WaitAsync(Limit);
        }
        finally
        {
            // Held work would otherwise keep the mailbox from draining at disposal.
            status = ZLinkObjectExecutionStatus.Allowed;
            mailbox.NotifyReadiness();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task CancelRacingWithReopenEndsHeldWorkOnce(bool cancelFirst)
    {
        for (var round = 0; round < 200; round++)
        {
            var status = ZLinkObjectExecutionStatus.Allowed;
            await using var mailbox = new ZLinkActorSerialExecutor
            {
                ExecutionAllowed = () => status,
            };
            using var cancel = new CancellationTokenSource();
            var calls = 0;
            status = ZLinkObjectExecutionStatus.Paused;
            Task work;
            using (ZLinkFrameworkRuntime.EnterAcceptedOperation(NewOperation()))
                work = RunAsync();
            async Task RunAsync()
            {
                using var turn = await mailbox.EnterAsync(cancel.Token);
                Interlocked.Increment(ref calls);
            }
            void Reopen()
            {
                status = ZLinkObjectExecutionStatus.Allowed;
                mailbox.NotifyReadiness();
            }
            using var start = new Barrier(2);
            var other = Task.Run(() =>
            {
                start.SignalAndWait();
                if (cancelFirst)
                    Reopen();
                else
                    cancel.Cancel();
            });
            start.SignalAndWait();
            if (cancelFirst)
                cancel.Cancel();
            else
                Reopen();
            await other;
            var completed = await Record.ExceptionAsync(() => work.WaitAsync(Limit));
            Assert.True(completed is null or OperationCanceledException, completed?.ToString());
            Assert.Equal(completed is null ? 1 : 0, calls);
            // The next turn proves that the cancelled or finished work left nothing behind.
            using (await mailbox.EnterAsync(CancellationToken.None).AsTask().WaitAsync(Limit))
                Assert.Equal(completed is null ? 1 : 0, calls);
        }
    }

    // A lifecycle turn runs while the gate is paused, after the queue has settled the work before it.
    private static Task FlushAsync(ZLinkSpotActivation spot) =>
        spot
            ._serial.ExecuteLifecycleAsync(
                (_, _) => ValueTask.CompletedTask,
                CancellationToken.None
            )
            .AsTask()
            .WaitAsync(Limit);

    private static TaskCompletionSource NewSignal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static ZLinkFrameworkRuntime.ZLinkRuntimeOperationLease NewOperation() =>
        new(null!, null!, null, countsRequest: false);

    private static ZLinkSerialExecutionQueue NewQueue(
        ZLinkRuntimeErrorSink errors,
        bool shared,
        Func<ZLinkObjectExecutionStatus> status
    ) =>
        new(
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None),
            errors,
            CancellationToken.None,
            ZLinkExecutionLanePolicy.Default,
            applicationStartAllowed: item =>
                item.ExecutionStatus != ZLinkObjectExecutionStatus.Paused,
            sharedGate: shared,
            executionAllowed: status
        );

    /// <summary>
    /// One host with one Spot and one member Actor whose Store recovery confirms each object only
    /// when the test says so.
    /// </summary>
    private sealed class RecoveryHost : IAsyncDisposable
    {
        private readonly ControllableTimeProvider _time = new();
        private readonly LocationRuntimeTests.OutageLeaseStore _store;
        private readonly ZLinkLocationOptions _options = null!;
        private readonly ServiceProvider _services;
        private readonly ZLinkLocationRuntime _locations;
        private readonly LocationRuntimeTests.OwnerLeaseRenewalProbe _renewal;
        private readonly Dictionary<object, Confirmation> _confirmations = new(
            ReferenceEqualityComparer.Instance
        );
        private int _calls;

        private sealed class Confirmation
        {
            internal TaskCompletionSource Reached { get; } = NewSignal();
            internal TaskCompletionSource Release { get; } = NewSignal();
            internal TaskCompletionSource Resumed { get; } = NewSignal();
        }

        internal ZLinkFrameworkRuntime Runtime { get; }
        internal ZLinkActorRuntimeState Actor { get; private set; } = null!;
        internal ZLinkSpotActivation Spot { get; private set; } = null!;
        internal int Calls => Volatile.Read(ref _calls);

        internal void Called() => Interlocked.Increment(ref _calls);

        private RecoveryHost(ZLinkUserSpotExecutionMode mode)
        {
            _store = new(new ZLinkInMemoryLocationStore(_time));
            ZLinkLocationOptions options = null!;
            var services = new ServiceCollection();
            services.AddZLinkFramework(builder =>
            {
                builder.DisableImplicitHandlerAutoRegistration();
                builder.UseTestLocationStore();
                builder.AddRelocationStore(new InMemoryRelocationStore());
                builder.UseTestTimeProvider(_time);
                options = builder.ConfigureLocations();
                options.StoreOutageRetention = true;
                var server = builder
                    .AddRouteMesh("held-work")
                    .Listen("tcp://127.0.0.1:0")
                    .Objects()
                    .Server();
                server.AddSpotFactory<HeldSpot>(
                    "held",
                    factory => factory.ExecutionMode(mode).RecreateOnRelocation()
                );
                server.AddInstanceSpotFactory<HeldInstanceSpot>(
                    "held-instance",
                    factory => factory.DisableRelocation()
                );
                server.AddEntrySpot<HeldEntry>();
                server.AddActorFactory<HeldActor, HeldActorFactory>(
                    "held-actor",
                    factory => factory.DisableRelocation()
                );
            });
            _options = options;
            services.AddSingleton<IZLinkLocationRepository>(_store);
            services.AddSingleton(_ => new ZLinkLocationRuntime(options, _store, _time));
            _services = services.BuildServiceProvider();
            _services.GetRequiredService<ZLinkFrameworkRegistration>().Locations._repository =
                _store;
            Runtime = _services.GetRequiredService<ZLinkFrameworkRuntime>();
            _locations = _services.GetRequiredService<ZLinkLocationRuntime>();
            _renewal = new(_locations);
        }

        internal static async Task<RecoveryHost> StartAsync(
            ZLinkUserSpotExecutionMode mode,
            bool instance = false
        )
        {
            var host = new RecoveryHost(mode);
            try
            {
                await host.InitializeAsync(instance);
                return host;
            }
            catch
            {
                await host.DisposeAsync();
                throw;
            }
        }

        private async Task InitializeAsync(bool instance)
        {
            await _services
                .GetServices<IHostedService>()
                .Single(service => service is ZLinkFrameworkHostedService)
                .StartAsync(CancellationToken.None);
            if (instance)
                await _services
                    .GetRequiredService<IZLinkSpotClient>()
                    .RequestToSpot("held", "ping")
                    .Timeout(Limit)
                    .InstanceSpot("held-instance")
                    .InMesh("held-work")
                    .Async<string>();
            else
                await _services
                    .GetRequiredService<IZLinkSpotManager>()
                    .GetOrCreate("held", "held")
                    .InMesh("held-work")
                    .Async();
            Spot = Assert.Single(Runtime.GetSpotNodeRuntime("held-work").Spots);
            _confirmations[Spot] = new();
            if (instance)
            {
                // The host tracks an Instance Spot's first authority value only. Confirm the
                // stored one here, because this fixture is about waking the reopened queue.
                var read = _locations.ReadPreservedAuthorityAsync!;
                _locations.ReadPreservedAuthorityAsync = async execution =>
                    ReferenceEquals(execution, Spot)
                        ? (
                            await _store.ReadAuthorityAsync(
                                ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(Spot.SpotId)
                            ) as ZLinkAuthorityReadResult.Found
                        )?.Snapshot
                        : await read(execution);
            }
            else
            {
                await _services
                    .GetRequiredService<IZLinkActorManager>()
                    .Create("member", "held-actor")
                    .InMesh("held-work")
                    .Async();
                Assert.True(Runtime.TryGetActorState("member", out var actor));
                Actor = actor;
                Actor.JoinSpot(Spot);
                _confirmations[Actor] = new();
            }

            var apply = _locations.ApplyRecoveredAuthorityAsync!;
            _locations.ApplyRecoveredAuthorityAsync = async (execution, snapshot) =>
            {
                if (_confirmations.TryGetValue(execution, out var confirmation))
                {
                    confirmation.Reached.TrySetResult();
                    await confirmation.Release.Task;
                }
                await apply(execution, snapshot);
            };
            // The host subscribed first, so its wake has run when this signal is set.
            _locations.ExecutionResumed += execution =>
            {
                if (_confirmations.TryGetValue(execution, out var confirmation))
                    confirmation.Resumed.TrySetResult();
            };

            _store.OriginalLease = _locations.OwnerToken.LeaseGeneration;
            _time.Advance(TimeSpan.FromSeconds(1));
            _store.Fail = true;
            Assert.False(await _locations.RenewOwnerLeaseOnceAsync());
            await _locations
                .GetHealthSnapshot()
                .StoreOutage!.CaptureCompleted.Task.WaitAsync(Limit);
        }

        /// <summary>Starts recovery and returns once every held object reads Paused.</summary>
        internal async Task PauseAsync()
        {
            _store.Fail = false;
            _renewal.Arm();
            _time.Advance(_options.OwnerLeaseTtl + _options.OwnerLeaseFencingMargin);
            await Task.WhenAll(_confirmations.Values.Select(value => value.Reached.Task))
                .WaitAsync(Limit);
            Assert.Equal(ZLinkObjectExecutionStatus.Paused, Spot.ExecutionStatus);
        }

        internal Task ConfirmAsync(object execution)
        {
            var confirmation = _confirmations[execution];
            confirmation.Release.TrySetResult();
            return confirmation.Resumed.Task.WaitAsync(Limit);
        }

        /// <summary>
        /// Passes one member request through the same two queues as the Actor router, and pauses the
        /// gate at the given point.
        /// </summary>
        internal async Task<Task> HoldMemberWorkAsync(HeldAt held)
        {
            // Like an inbound frame, the request keeps its accepted operation until it ends.
            var operation = Runtime.EnterOperation();
            var release = NewSignal();
            var suspended = NewSignal();
            Task Deliver(Func<CancellationToken, ValueTask> handler) =>
                Actor
                    .ExecuteDispatchAsync(
                        ct =>
                            Spot._serial.ExecuteActorAsync(
                                Actor.ActorId,
                                (_, _, token) => handler(token),
                                new MemberRecord(Actor),
                                ct
                            ),
                        CancellationToken.None
                    )
                    .AsTask();
            ValueTask Handle(CancellationToken _)
            {
                Called();
                return ValueTask.CompletedTask;
            }
            async ValueTask Suspend(CancellationToken ct)
            {
                var io = ZLinkSerialTurn.Current!.YieldFrameworkCallAsync(
                    _ => new ValueTask(release.Task),
                    ct
                );
                suspended.TrySetResult();
                await io;
            }

            Task work;
            switch (held)
            {
                case HeldAt.Mailbox:
                    await PauseAsync();
                    work = Deliver(Handle);
                    break;
                case HeldAt.BetweenQueues:
                    PauseWhenMailboxTurnStarts();
                    var before = Spot._serial.PendingApplicationCount;
                    work = Deliver(Handle);
                    SpinWait.SpinUntil(
                        () => work.IsCompleted || Spot._serial.PendingApplicationCount != before,
                        Limit
                    );
                    break;
                case HeldAt.ActorLane:
                    // SpotWide shares one gate with the mailbox, so its occupant has to yield;
                    // the yielded turn still keeps the lane. A PerActor lane stays busy as is.
                    var occupant = Spot
                        ._serial.ExecuteActorAsync(
                            Actor.ActorId,
                            async (_, _, ct) =>
                            {
                                if (Spot.ExecutionMode == ZLinkUserSpotExecutionMode.SpotWide)
                                {
                                    await Suspend(ct);
                                    return;
                                }
                                suspended.TrySetResult();
                                await release.Task;
                            },
                            new MemberRecord(Actor),
                            CancellationToken.None
                        )
                        .AsTask();
                    await suspended.Task.WaitAsync(Limit);
                    var queued = Spot._serial.PendingApplicationCount;
                    work = Deliver(Handle);
                    SpinWait.SpinUntil(() => Spot._serial.PendingApplicationCount != queued, Limit);
                    Assert.Equal(queued + 1, Spot._serial.PendingApplicationCount);
                    await PauseAsync();
                    release.TrySetResult();
                    if (Spot.ExecutionMode == ZLinkUserSpotExecutionMode.PerActor)
                        await occupant.WaitAsync(Limit);
                    await FlushActorLaneAsync();
                    work = Task.WhenAll(occupant, work);
                    break;
                default:
                    work = Deliver(async ct =>
                    {
                        await Suspend(ct);
                        Called();
                    });
                    await suspended.Task.WaitAsync(Limit);
                    await PauseAsync();
                    release.TrySetResult();
                    await FlushActorLaneAsync();
                    break;
            }
            _ = work.ContinueWith(
                _ => operation.Dispose(),
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default
            );
            await Task.WhenAll(_confirmations.Values.Select(value => value.Reached.Task))
                .WaitAsync(Limit);
            if (work.IsFaulted)
                await work;
            return work;
        }

        // The mailbox reads Allowed for its selected turn, and the gate pauses right after that read.
        private void PauseWhenMailboxTurnStarts()
        {
            var mailbox = Actor._dispatchMailbox;
            var status = mailbox.ExecutionAllowed!;
            var selectedThread = 0;
            mailbox._queue.ConsumerSelected = () =>
            {
                mailbox._queue.ConsumerSelected = null;
                Volatile.Write(ref selectedThread, Environment.CurrentManagedThreadId);
            };
            mailbox.ExecutionAllowed = () =>
            {
                var current = status();
                if (Volatile.Read(ref selectedThread) == Environment.CurrentManagedThreadId)
                {
                    Volatile.Write(ref selectedThread, 0);
                    Assert.True(Task.Run(PauseAsync).Wait(Limit));
                }
                return current;
            };
        }

        // Returns after the Actor lane settled what it holds, as FlushAsync does for the Spot queue.
        private Task FlushActorLaneAsync() =>
            Spot
                ._serial.ExecuteActorLifecycleAsync(
                    Actor.ActorId,
                    _ => ValueTask.FromResult(true),
                    CancellationToken.None
                )
                .AsTask()
                .WaitAsync(Limit);

        internal async Task FlushMemberQueuesAsync()
        {
            await Actor._dispatchMailbox._queue.RunLifecycleAsync(
                _ => ValueTask.CompletedTask,
                CancellationToken.None
            );
            await FlushAsync(Spot);
            Assert.Equal(0, Spot._serial.PendingApplicationCount);
        }

        public async ValueTask DisposeAsync()
        {
            foreach (var confirmation in _confirmations.Values)
                confirmation.Release.TrySetResult();
            _store.Fail = false;
            try
            {
                await Runtime.ForceStopAsync(CancellationToken.None).AsTask().WaitAsync(Limit * 2);
            }
            finally
            {
                await _locations.StopAsync().AsTask().WaitAsync(Limit);
                await _services.DisposeAsync().AsTask().WaitAsync(Limit);
            }
        }
    }

    private sealed class MemberRecord(ZLinkActorRuntimeState actor) : IZLinkObjectExecutionRecord
    {
        public ZLinkObjectExecutionStatus ExecutionStatus => actor.ExecutionStatus;
    }

    private sealed class HeldActor(IZLinkActorContext context) : IZLinkActor
    {
        public IZLinkActorContext Context { get; } = context;
    }

    private sealed class HeldActorFactory : IZLinkActorFactory<HeldActor>
    {
        public ValueTask<HeldActor> CreateAsync(
            IZLinkActorContext context,
            CancellationToken ct = default
        ) => ValueTask.FromResult(new HeldActor(context));
    }

    private sealed class HeldEntry(IZLinkEntrySpotContext context) : IZLinkEntrySpot<HeldActor>
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public ValueTask OnJoinedActorAsync(HeldActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(HeldActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;
    }

    private sealed class HeldSpot(IZLinkSpotContext context) : IZLinkSpot
    {
        public IZLinkSpotContext Context { get; } = context;
    }

    private sealed class HeldInstanceSpot(IZLinkInstanceSpotContext context) : IZLinkInstanceSpot
    {
        public IZLinkInstanceSpotContext Context { get; } = context;

        public void Configure() => Context.Handlers.AddPacket<HeldInstanceHandler>();
    }

    private sealed class HeldInstanceHandler
        : IZLinkSpotRequestHandler<HeldInstanceSpot, string, string>
    {
        public ValueTask<string> HandleAsync(
            HeldInstanceSpot spot,
            IZLinkMessageContext context,
            string request,
            CancellationToken ct
        ) => ValueTask.FromResult(request);
    }
}
