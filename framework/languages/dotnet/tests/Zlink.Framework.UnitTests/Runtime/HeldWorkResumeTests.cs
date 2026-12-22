using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Messaging;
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
        // The first wake settles while the gate is still paused, so only the last one can run it.
        await FlushAsync(spot);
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

    // The request passes the real client, Entry dispatch pump and Actor router. Another caller
    // owns the mailbox's state lane, so the request enters the mailbox only after the gate paused.
    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor, false)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor, true)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide, false)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide, true)]
    public async Task EntryDispatchedRequestHeldByAPauseIsAnsweredOnce(
        ZLinkUserSpotExecutionMode mode,
        bool actorLast
    )
    {
        await using var host = await RecoveryHost.StartAsync(mode);
        var lane = await host.OccupyMailboxLaneAsync();
        var dispatched = host.Probe.ObserveDispatch();
        var request = host.Ask("count");
        await dispatched.WaitAsync(Limit);
        await host.PauseAsync();
        await lane.ReleaseAsync();
        Assert.True(
            SpinWait.SpinUntil(() => host.Actor._dispatchMailbox.PendingRequestCount == 1, Limit)
        );
        Assert.Equal(0, host.Probe.Asked);

        await host.ConfirmAsync(actorLast ? host.Spot : host.Actor);
        await host.ConfirmAsync(actorLast ? host.Actor : host.Spot);

        Assert.Equal("count", await request.WaitAsync(Limit));
        Assert.Equal(1, host.Probe.Asked);
    }

    // One-way sends enter through the router's AdmitDispatchAsync. Another caller owns the
    // mailbox's state lane and runs the queued entry without an operation of its own.
    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    public async Task RoutedSendKeepsItsAcceptedOperationAcrossABusyStateLane(
        ZLinkUserSpotExecutionMode mode
    )
    {
        await using var host = await RecoveryHost.StartAsync(mode);
        using var operation = host.AcceptOperation();
        await host.PauseAsync();
        var lane = await host.OccupyMailboxLaneAsync();
        var released = NewSignal();
        var releases = 0;
        using var payload = Message.From("send"u8.ToArray());
        Task submitted;
        using (ZLinkFrameworkRuntime.EnterAcceptedOperation(operation))
            submitted = host.SendAsync(
                payload,
                () =>
                {
                    Interlocked.Increment(ref releases);
                    released.TrySetResult();
                }
            );
        Assert.False(submitted.IsCompleted);
        await lane.ReleaseAsync();

        await submitted.WaitAsync(Limit);
        Assert.Equal(0, releases);
        await host.ConfirmAllAsync();
        await released.Task.WaitAsync(Limit);
        await lane.Record.WaitAsync(Limit);
        Assert.Equal(1, releases);
    }

    // A restored source or a committed target hands over records without a current operation.
    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    public async Task DurableRecordTransferredDuringAPauseRunsOnceAfterIt(
        ZLinkUserSpotExecutionMode mode
    )
    {
        await using var host = await RecoveryHost.StartAsync(mode);
        await host.PauseAsync();
        var terminal = Assert.Single(
            host.Actor.AdmitDurablePrefix([
                new ZLinkActorDurableRecord(_ =>
                {
                    host.Called();
                    return ValueTask.CompletedTask;
                }),
            ])
        );
        await host.FlushMailboxAsync();
        Assert.False(terminal.IsCompleted);
        Assert.Equal(0, host.Calls);

        await host.ConfirmAllAsync();
        await terminal.WaitAsync(Limit);
        Assert.Equal(1, host.Calls);
    }

    public enum Placement
    {
        Unjoined,
        PerActor,
        SpotWide,
    }

    private static Task<RecoveryHost> StartAsync(Placement placement) =>
        RecoveryHost.StartAsync(
            placement == Placement.SpotWide
                ? ZLinkUserSpotExecutionMode.SpotWide
                : ZLinkUserSpotExecutionMode.PerActor,
            joined: placement != Placement.Unjoined
        );

    private static Task<bool> Callback(
        RecoveryHost host,
        CancellationToken cancellationToken = default
    ) =>
        host
            .Actor.ExecuteLifecycleCallbackAsync(
                _ =>
                {
                    host.Called();
                    return ValueTask.FromResult(true);
                },
                cancellationToken
            )
            .AsTask();

    [Theory]
    [InlineData(Placement.Unjoined)]
    [InlineData(Placement.PerActor)]
    [InlineData(Placement.SpotWide)]
    public async Task PauseRefusesANewLifecycleCallback(Placement placement)
    {
        await using var host = await StartAsync(placement);
        await host.PauseAsync();

        var callback = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            Callback(host).WaitAsync(Limit)
        );
        var lifecycle = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            host
                .Actor.ExecuteLifecycleAsync(
                    _ =>
                    {
                        host.Called();
                        return ValueTask.CompletedTask;
                    },
                    CancellationToken.None
                )
                .AsTask()
                .WaitAsync(Limit)
        );

        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, callback.Kind);
        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, lifecycle.Kind);
        Assert.Equal(0, host.Calls);
    }

    public enum LifecycleHeldAt
    {
        // The mailbox accepted it before the pause; an earlier callback still runs.
        Queued,

        // It belongs to an operation the host accepted before the pause.
        AcceptedOperation,

        // The pause begins between the mailbox turn and the Spot's Actor lane.
        BetweenQueues,
    }

    [Theory]
    [InlineData(Placement.Unjoined, LifecycleHeldAt.Queued)]
    [InlineData(Placement.PerActor, LifecycleHeldAt.Queued)]
    [InlineData(Placement.SpotWide, LifecycleHeldAt.Queued)]
    [InlineData(Placement.Unjoined, LifecycleHeldAt.AcceptedOperation)]
    [InlineData(Placement.PerActor, LifecycleHeldAt.AcceptedOperation)]
    [InlineData(Placement.SpotWide, LifecycleHeldAt.AcceptedOperation)]
    [InlineData(Placement.PerActor, LifecycleHeldAt.BetweenQueues)]
    [InlineData(Placement.SpotWide, LifecycleHeldAt.BetweenQueues)]
    public async Task AcceptedLifecycleCallbackIsHeldByAPauseAndRunsOnce(
        Placement placement,
        LifecycleHeldAt held
    )
    {
        await using var host = await StartAsync(placement);
        var callback = await HoldLifecycleCallbackAsync(host, held);
        Assert.False(callback.IsCompleted);
        Assert.Equal(0, host.Calls);

        await host.ConfirmAllAsync();
        await callback.WaitAsync(Limit);
        await host.FlushMailboxAsync();
        Assert.Equal(1, host.Calls);
    }

    [Theory]
    [InlineData(Placement.Unjoined, LifecycleHeldAt.AcceptedOperation)]
    [InlineData(Placement.PerActor, LifecycleHeldAt.AcceptedOperation)]
    [InlineData(Placement.SpotWide, LifecycleHeldAt.AcceptedOperation)]
    [InlineData(Placement.PerActor, LifecycleHeldAt.BetweenQueues)]
    [InlineData(Placement.SpotWide, LifecycleHeldAt.BetweenQueues)]
    public async Task CleanupPassesAHeldLifecycleCallbackAndEndsIt(
        Placement placement,
        LifecycleHeldAt held
    )
    {
        await using var host = await StartAsync(placement);
        var callback = await HoldLifecycleCallbackAsync(host, held);

        await host
            .Runtime._actorSessionManager.DiscardLocationExecutionAsync(host.Actor)
            .AsTask()
            .WaitAsync(Limit);

        await Assert.ThrowsAnyAsync<Exception>(() => callback.WaitAsync(Limit));
        Assert.True(callback.IsCompleted);
        Assert.Equal(0, host.Calls);
    }

    [Theory]
    [InlineData(Placement.Unjoined, LifecycleHeldAt.AcceptedOperation)]
    [InlineData(Placement.SpotWide, LifecycleHeldAt.AcceptedOperation)]
    [InlineData(Placement.PerActor, LifecycleHeldAt.BetweenQueues)]
    [InlineData(Placement.SpotWide, LifecycleHeldAt.BetweenQueues)]
    public async Task HostStopEndsAHeldLifecycleCallback(Placement placement, LifecycleHeldAt held)
    {
        await using var host = await StartAsync(placement);
        var callback = await HoldLifecycleCallbackAsync(host, held);

        await host.Runtime.ForceStopAsync(CancellationToken.None).AsTask().WaitAsync(Limit * 2);

        await Assert.ThrowsAnyAsync<Exception>(() => callback.WaitAsync(Limit));
        Assert.True(callback.IsCompleted);
        Assert.Equal(0, host.Calls);
    }

    // The pause begins while the queue selects the callback, or after it did. The callback stays
    // in the lifecycle lane, lets cleanup pass and keeps its place before application work.
    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task LifecycleCallbackPausedAroundItsSelectionKeepsItsLane(
        bool shared,
        bool selected
    )
    {
        using var errors = new ZLinkRuntimeErrorSink();
        var status = ZLinkObjectExecutionStatus.Allowed;
        await using var queue = NewQueue(errors, shared, () => status);
        var order = new List<string>();
        var failures = new List<Exception>();
        errors.UnhandledCallbackException += failures.Add;
        var paused = NewSignal();
        // A standalone queue also reads the status once to reserve its drain. The next read finds
        // the callback runnable, and the one after it takes the callback out.
        var reads = shared ? 1 : 2;
        if (selected)
            queue.ConsumerSelected = () =>
            {
                queue.ConsumerSelected = null;
                status = ZLinkObjectExecutionStatus.Paused;
                paused.TrySetResult();
            };
        ZLinkObjectExecutionStatus Read()
        {
            if (!selected && reads-- == 0)
            {
                status = ZLinkObjectExecutionStatus.Paused;
                paused.TrySetResult();
            }
            return status;
        }
        Assert.Equal(
            ZLinkSerialPostAdmission.Accepted,
            queue.TryPostNextWithAdmission(
                _ =>
                {
                    order.Add("callback");
                    return ValueTask.CompletedTask;
                },
                out var callback,
                item => item.ExecutionAllowed = Read
            )
        );
        try
        {
            // Work posted earlier could be selected in the callback's place.
            await paused.Task.WaitAsync(Limit);
            ZLinkSerialWorkItem application;
            using (ZLinkFrameworkRuntime.EnterAcceptedOperation(NewOperation()))
            {
                await queue
                    .RunLifecycleAsync(
                        _ =>
                        {
                            order.Add("cleanup");
                            return ValueTask.CompletedTask;
                        },
                        CancellationToken.None
                    )
                    .AsTask()
                    .WaitAsync(Limit);
                Assert.Equal(
                    ZLinkSerialPostAdmission.Accepted,
                    queue.TryPostApplicationWithAdmission(
                        _ =>
                        {
                            order.Add("application");
                            return ValueTask.CompletedTask;
                        },
                        out application
                    )
                );
            }
            Assert.False(callback.Completion.IsCompleted);

            status = ZLinkObjectExecutionStatus.Allowed;
            queue.NotifyReadiness();
            await Task.WhenAll(callback.Completion, application.Completion).WaitAsync(Limit);
            Assert.Equal(new[] { "cleanup", "callback", "application" }, order);
            Assert.Empty(failures);
        }
        finally
        {
            // Held work would otherwise keep the queue from draining at disposal.
            status = ZLinkObjectExecutionStatus.Allowed;
            queue.NotifyReadiness();
        }
    }

    [Theory]
    [InlineData(Placement.Unjoined, LifecycleHeldAt.Queued)]
    [InlineData(Placement.PerActor, LifecycleHeldAt.AcceptedOperation)]
    [InlineData(Placement.SpotWide, LifecycleHeldAt.AcceptedOperation)]
    [InlineData(Placement.PerActor, LifecycleHeldAt.BetweenQueues)]
    [InlineData(Placement.SpotWide, LifecycleHeldAt.BetweenQueues)]
    public async Task LifecycleCallbackCancelledWhileHeldDoesNotRunAfterThePause(
        Placement placement,
        LifecycleHeldAt held
    )
    {
        await using var host = await StartAsync(placement);
        using var cancel = new CancellationTokenSource();
        var callback = await HoldLifecycleCallbackAsync(host, held, cancel.Token);
        cancel.Cancel();

        await host.ConfirmAllAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => callback.WaitAsync(Limit));
        await host.FlushMailboxAsync();
        Assert.Equal(0, host.Calls);
    }

    private static async Task<Task> HoldLifecycleCallbackAsync(
        RecoveryHost host,
        LifecycleHeldAt held,
        CancellationToken cancellationToken = default
    )
    {
        Task callback;
        switch (held)
        {
            case LifecycleHeldAt.Queued:
                var started = NewSignal();
                var release = NewSignal();
                var running = host
                    .Actor.ExecuteLifecycleCallbackAsync(
                        async _ =>
                        {
                            started.TrySetResult();
                            await release.Task;
                            return true;
                        },
                        CancellationToken.None
                    )
                    .AsTask();
                await started.Task.WaitAsync(Limit);
                callback = Callback(host, cancellationToken);
                await host.PauseAsync();
                release.TrySetResult();
                await running.WaitAsync(Limit);
                break;
            case LifecycleHeldAt.AcceptedOperation:
                await host.PauseAsync();
                using (ZLinkFrameworkRuntime.EnterAcceptedOperation(NewOperation()))
                    callback = Callback(host, cancellationToken);
                break;
            default:
                var laneHeld = host.PauseWhenMailboxTurnStarts();
                callback = Callback(host, cancellationToken);
                await Task.WhenAny(callback, laneHeld).WaitAsync(Limit);
                return callback;
        }
        // The lane is FIFO, so a callback the pause did not hold would run before this turn.
        await host.FlushMailboxAsync();
        return callback;
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task EndedSpotIsNotReportedAsPaused(bool lost)
    {
        await using var host = await StartAsync(Placement.Unjoined);
        await host.PauseAsync();
        Assert.Equal(ZLinkObjectExecutionStatus.Paused, host.Actor.ExecutionStatus);
        if (lost)
            host.Spot.FenceLocationExecution();
        await host.Spot.DisposeAsync().AsTask().WaitAsync(Limit);
        var ended = lost
            ? ZLinkObjectExecutionStatus.OwnershipLost
            : ZLinkObjectExecutionStatus.Stopped;

        Assert.Equal(ended, host.Spot.ExecutionStatus);
        host.Actor.JoinSpot(host.Spot);
        Assert.Equal(ended, host.Actor.ExecutionStatus);
    }

    // In SpotWide a Leave commits while the member's mailbox turn is yielded, so its request can
    // still wait in the previous Spot's Actor lane.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task WorkLeftInThePreviousSpotEndsWhenItsActorReopens(bool send)
    {
        await using var host = await RecoveryHost.StartAsync(ZLinkUserSpotExecutionMode.SpotWide);
        var release = NewSignal();
        var occupant = await host.OccupyActorLaneAsync(release.Task);
        using var operation = host.AcceptOperation();
        using var payload = Message.From("send"u8.ToArray());
        var delivered = NewSignal();
        Task work;
        if (send)
        {
            using (ZLinkFrameworkRuntime.EnterAcceptedOperation(operation))
                await host.SendAsync(payload, () => delivered.TrySetResult());
            work = delivered.Task;
        }
        else
            work = host.Ask("count");
        host.AwaitQueuedBehind(occupant);
        await host.PauseAsync();
        release.TrySetResult();
        await occupant.Record.HeldByPause.WaitAsync(Limit);
        host.Actor.LeaveSpotIfCurrent(host.Spot);

        await host.ConfirmAsync(host.Spot);
        // The Spot's own wake settles while the Actor is still paused, so it cannot stand in for
        // the Actor's.
        await FlushAsync(host.Spot);
        Assert.False(work.IsCompleted);
        await host.ConfirmAsync(host.Actor);

        await occupant.Completion.WaitAsync(Limit);
        await work.WaitAsync(Limit);
        Assert.Equal(send ? 0 : 1, host.Probe.Asked);
    }

    [Fact]
    public async Task StopDoesNotWaitForAnOpeningRelocationBoundary()
    {
        await using var host = await StartAsync(Placement.Unjoined);
        var serial = host.Spot._serial;
        await serial.BeginTargetPreparationAsync();
        var seal = await serial.TrySealRelocationAsync();
        Assert.NotNull(seal);
        var recording = NewSignal();
        var recorded = NewSignal();
        var opening = serial
            .TryOpenRelocationAfterMessageFollowAsync(
                seal,
                static () => { },
                () =>
                {
                    recording.TrySetResult();
                    return new ValueTask(recorded.Task);
                }
            )
            .AsTask();
        try
        {
            await recording.Task.WaitAsync(Limit);
            await Task.Run(host.Spot.CancelActiveOperations).WaitAsync(Limit);
            Assert.False(opening.IsCompleted);
        }
        finally
        {
            recorded.TrySetResult();
            await opening.WaitAsync(Limit);
        }
    }

    [Fact]
    public async Task FailingStopCallbackDoesNotLeaveHeldWork()
    {
        await using var host = await RecoveryHost.StartAsync(ZLinkUserSpotExecutionMode.SpotWide);
        var work = await host.HoldMemberWorkAsync(HeldAt.BetweenQueues);
        using var registration = host.Spot.StopToken.Register(static () =>
            throw new InvalidOperationException("stop callback")
        );

        Assert.ThrowsAny<Exception>(host.Spot.CancelActiveOperations);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => work.WaitAsync(Limit));
        Assert.Equal(0, host.Calls);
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

        internal HeldProbe Probe { get; } = new();
        internal ZLinkFrameworkRuntime Runtime { get; }
        internal ZLinkActorRuntimeState Actor { get; private set; } = null!;
        internal ZLinkSpotActivation Spot { get; private set; } = null!;
        internal int Calls => Volatile.Read(ref _calls);

        internal void Called() => Interlocked.Increment(ref _calls);

        private RecoveryHost(ZLinkUserSpotExecutionMode mode)
        {
            _store = new(new ZLinkInMemoryLocationStore(_time));
            ZLinkLocationOptions options = null!;
            var services = new ServiceCollection().AddSingleton(Probe);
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
            bool instance = false,
            bool joined = true
        )
        {
            var host = new RecoveryHost(mode);
            try
            {
                await host.InitializeAsync(instance, joined);
                return host;
            }
            catch
            {
                await host.DisposeAsync();
                throw;
            }
        }

        private async Task InitializeAsync(bool instance, bool joined)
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
                if (joined)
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

        internal async Task ConfirmAllAsync()
        {
            foreach (var execution in _confirmations.Keys)
                await ConfirmAsync(execution);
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
            var record = new MemberRecord(Actor);
            Task Deliver(Func<CancellationToken, ValueTask> handler) =>
                Actor
                    .ExecuteDispatchAsync(
                        ct =>
                            Spot._serial.ExecuteActorAsync(
                                Actor.ActorId,
                                (_, _, token) => handler(token),
                                record,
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
                    work = Deliver(Handle);
                    await Task.WhenAny(work, record.HeldByPause).WaitAsync(Limit);
                    break;
                case HeldAt.ActorLane:
                    var occupant = await OccupyActorLaneAsync(release.Task);
                    work = Deliver(Handle);
                    AwaitQueuedBehind(occupant);
                    await PauseAsync();
                    release.TrySetResult();
                    // A SpotWide occupant yielded, so its own resume is what the pause holds first.
                    if (Spot.ExecutionMode == ZLinkUserSpotExecutionMode.SpotWide)
                        await occupant.Record.HeldByPause.WaitAsync(Limit);
                    else
                        await record.HeldByPause.WaitAsync(Limit);
                    work = Task.WhenAll(occupant.Completion, work);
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
                    await record.HeldByPause.WaitAsync(Limit);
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
        // The returned task completes when a queue later reads Paused through the same status.
        internal Task PauseWhenMailboxTurnStarts()
        {
            var held = NewSignal();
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
                else if (current == ZLinkObjectExecutionStatus.Paused)
                    held.TrySetResult();
                return current;
            };
            return held.Task;
        }

        internal sealed record LaneOccupant(Task Completion, MemberRecord Record, int Pending);

        /// <summary>Keeps the Spot's Actor lane busy with one started member turn.</summary>
        internal async Task<LaneOccupant> OccupyActorLaneAsync(Task release)
        {
            var started = NewSignal();
            var record = new MemberRecord(Actor);
            var completion = Spot
                ._serial.ExecuteActorAsync(
                    Actor.ActorId,
                    async (_, _, ct) =>
                    {
                        // SpotWide shares one gate with the mailbox, so its occupant has to yield;
                        // the yielded turn still keeps the lane. A PerActor lane stays busy as is.
                        var io =
                            Spot.ExecutionMode == ZLinkUserSpotExecutionMode.SpotWide
                                ? ZLinkSerialTurn.Current!.YieldFrameworkCallAsync(
                                    _ => new ValueTask(release),
                                    ct
                                )
                                : new ValueTask(release);
                        started.TrySetResult();
                        await io;
                    },
                    record,
                    CancellationToken.None
                )
                .AsTask();
            await started.Task.WaitAsync(Limit);
            return new(completion, record, Spot._serial.PendingApplicationCount);
        }

        // The count is read under the lane's admission lock, which also covers the enqueue.
        internal void AwaitQueuedBehind(LaneOccupant occupant) =>
            Assert.True(
                SpinWait.SpinUntil(
                    () => Spot._serial.PendingApplicationCount == occupant.Pending + 1,
                    Limit
                )
            );

        internal sealed class MailboxLaneOccupant(Task<IReadOnlyList<Task>> admission, Action open)
        {
            // The durable record whose admission occupied the lane.
            internal Task Record { get; private set; } = null!;

            internal async Task ReleaseAsync()
            {
                open();
                Record = Assert.Single(await admission.WaitAsync(Limit));
            }
        }

        /// <summary>
        /// Runs another caller's turn on the mailbox's state lane until released. An entry made
        /// meanwhile is queued and run by that caller.
        /// </summary>
        internal async Task<MailboxLaneOccupant> OccupyMailboxLaneAsync()
        {
            var entered = NewSignal();
            var open = new ManualResetEventSlim();
            var admission = Task.Run(() =>
                Actor.AdmitDurablePrefix([
                    new ZLinkActorDurableRecord(
                        _ => ValueTask.CompletedTask,
                        OnAdmitted: () =>
                        {
                            entered.TrySetResult();
                            open.Wait(Limit * 2);
                        }
                    ),
                ])
            );
            await entered.Task.WaitAsync(Limit);
            return new(admission, open.Set);
        }

        // The host accepts one operation without making it the caller's current one.
        internal ZLinkFrameworkRuntime.ZLinkRuntimeOperationLease AcceptOperation()
        {
            using var caller = ZLinkFrameworkRuntime.EnterAcceptedOperation(null);
            return Runtime.EnterOperation();
        }

        /// <summary>Routes a one-way send as the Session relay does.</summary>
        internal Task SendAsync(Message payload, Action releaseIngress) =>
            Runtime
                .SubmitActorByIdAsync(
                    Actor.ActorId,
                    new ZlinkStreamHeader(
                        ZlinkStreamMessageKind.Send,
                        ZlinkStreamCodec.Json,
                        ZlinkStreamHeaderFlags.None,
                        null,
                        "unhandled",
                        ZlinkStreamMetadata.Empty
                    ),
                    payload,
                    CancellationToken.None,
                    releaseIngress
                )
                .AsTask();

        internal Task<string> Ask(string request) =>
            _services
                .GetRequiredService<IZLinkActorClient>()
                .RequestToActor(Actor.ActorId, request)
                // Recovery advances the test clock past the lease lifetime.
                .Timeout(TimeSpan.FromHours(1))
                .Async<string>()
                .AsTask();

        internal Task FlushMailboxAsync() =>
            Actor
                ._dispatchMailbox._queue.RunLifecycleAsync(
                    _ => ValueTask.CompletedTask,
                    CancellationToken.None
                )
                .AsTask()
                .WaitAsync(Limit);

        internal async Task FlushMemberQueuesAsync()
        {
            await FlushMailboxAsync();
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
        private readonly TaskCompletionSource _held = NewSignal();

        // Completes when a queue read this record's pause.
        internal Task HeldByPause => _held.Task;

        public ZLinkObjectExecutionStatus ExecutionStatus
        {
            get
            {
                var status = actor.ExecutionStatus;
                if (status == ZLinkObjectExecutionStatus.Paused)
                    _held.TrySetResult();
                return status;
            }
        }
    }

    private sealed class HeldProbe
    {
        private int _asked;
        internal int Asked => Volatile.Read(ref _asked);

        private TaskCompletionSource? _dispatched;

        // Entry dispatch reads the Actor's Context after the host accepted the inbound frame and
        // before that frame enters the mailbox.
        internal Task ObserveDispatch()
        {
            var dispatched = NewSignal();
            Volatile.Write(ref _dispatched, dispatched);
            return dispatched.Task;
        }

        internal void ContextRead() => Volatile.Read(ref _dispatched)?.TrySetResult();

        internal string Handle(string request)
        {
            Interlocked.Increment(ref _asked);
            return request;
        }
    }

    private sealed class HeldActor(IZLinkActorContext context, HeldProbe probe) : IZLinkActor
    {
        internal HeldProbe Probe { get; } = probe;

        public IZLinkActorContext Context
        {
            get
            {
                Probe.ContextRead();
                return context;
            }
        }
    }

    private sealed class HeldActorFactory(HeldProbe probe) : IZLinkActorFactory<HeldActor>
    {
        public ValueTask<HeldActor> CreateAsync(
            IZLinkActorContext context,
            CancellationToken ct = default
        ) => ValueTask.FromResult(new HeldActor(context, probe));
    }

    private sealed class HeldEntry(IZLinkEntrySpotContext context) : IZLinkEntrySpot<HeldActor>
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public ValueTask OnJoinedActorAsync(HeldActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(HeldActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;
    }

    private sealed class HeldSpot(IZLinkSpotContext context) : IZLinkSpot<HeldActor>
    {
        public IZLinkSpotContext Context { get; } = context;

        public void Configure() =>
            Context.Handlers.AddActorPacket<HeldActorHandler, HeldActor>(nameof(String));

        public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId,
            ZLinkMessage request,
            CancellationToken ct
        ) => ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());

        public ValueTask OnJoinedActorAsync(HeldActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(HeldActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;
    }

    private sealed class HeldActorHandler
        : IZLinkSpotActorRequestHandler<HeldSpot, HeldActor, string, string>
    {
        public ValueTask<string> HandleAsync(
            HeldSpot spot,
            HeldActor actor,
            IZLinkMessageContext context,
            string request,
            CancellationToken ct
        ) => ValueTask.FromResult(actor.Probe.Handle(request));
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
