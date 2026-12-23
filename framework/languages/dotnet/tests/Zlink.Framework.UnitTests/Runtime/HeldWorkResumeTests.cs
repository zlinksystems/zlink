using System.Collections.Concurrent;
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
        await host.FlushActorLaneAsync();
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
        using var payload = Message.From("send"u8.ToArray());
        Task submitted;
        using (ZLinkFrameworkRuntime.EnterAcceptedOperation(operation))
            submitted = host.SendAsync(payload, () => released.TrySetResult());
        Assert.False(submitted.IsCompleted);
        await lane.ReleaseAsync();

        await submitted.WaitAsync(Limit);
        await host.FlushMailboxAsync();
        Assert.Equal(0, host.Probe.Sent);
        await host.ConfirmAllAsync();
        Assert.Equal("send", await host.Probe.Received.WaitAsync(Limit));
        await released.Task.WaitAsync(Limit);
        await lane.Record.WaitAsync(Limit);
        await host.FlushMemberQueuesAsync();
        Assert.Equal(1, host.Probe.Sent);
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

        // The cancellation ends the callback and returns its reservations while the gate is paused.
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => callback.WaitAsync(Limit));
        Assert.True(SpinWait.SpinUntil(() => host.Actor.PendingLifecycleCount == 0, Limit));

        await host.ConfirmAllAsync();
        await host.FlushMemberQueuesAsync();
        Assert.Equal(0, host.Calls);
        await AssertMailboxIsIdleAsync(host.Actor._dispatchMailbox);
    }

    public enum WaiterKind
    {
        Application,
        Lifecycle,

        // A deferred Join whose handler failed discards its reserved barrier.
        Barrier,
    }

    // A cancelled waiter returns its accepted turn as well as its place in the queue, with and
    // without a pause. A turn that stayed counted would keep a returning Actor out.
    [Theory]
    [InlineData(WaiterKind.Application, false)]
    [InlineData(WaiterKind.Application, true)]
    [InlineData(WaiterKind.Lifecycle, false)]
    [InlineData(WaiterKind.Lifecycle, true)]
    [InlineData(WaiterKind.Barrier, false)]
    public async Task CancelledWaiterLeavesTheMailboxIdle(WaiterKind kind, bool paused)
    {
        var status = ZLinkObjectExecutionStatus.Allowed;
        await using var mailbox = new ZLinkActorSerialExecutor { ExecutionAllowed = () => status };
        using var cancel = new CancellationTokenSource();
        var running = await mailbox.EnterAsync(CancellationToken.None);
        try
        {
            if (kind == WaiterKind.Barrier)
                mailbox.ReserveBarrier().Discard();
            else
            {
                if (paused)
                    status = ZLinkObjectExecutionStatus.Paused;
                Task<ZLinkActorSerialExecutor.Turn> waiting;
                using (ZLinkFrameworkRuntime.EnterAcceptedOperation(NewOperation()))
                    waiting = (
                        kind == WaiterKind.Lifecycle
                            ? mailbox.EnterLifecycleAsync(cancel.Token, runsCallback: true)
                            : mailbox.EnterAsync(cancel.Token, countAsPendingRequest: true)
                    ).AsTask();
                // The pause alone holds the waiter once the running turn has ended.
                if (paused)
                    running.Dispose();
                cancel.Cancel();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                    waiting.WaitAsync(Limit)
                );
            }
            running.Dispose();

            // The queue can return the count after the caller saw its cancellation, so read it once
            // the closing barrier has run behind the cancelled waiter.
            await AssertMailboxIsIdleAsync(mailbox);
            Assert.Equal(0, mailbox.PendingRequestCount);
        }
        finally
        {
            // An unfinished turn or held work would keep the mailbox from draining at disposal.
            running.Dispose();
            status = ZLinkObjectExecutionStatus.Allowed;
            mailbox.NotifyReadiness();
        }
    }

    // Only an idle mailbox reopens for an Actor that comes back.
    private static async Task AssertMailboxIsIdleAsync(ZLinkActorSerialExecutor mailbox)
    {
        var closing = mailbox.CloseAdmissionAndReserveLifecycleBarrier();
        using (await closing.ClaimAsync().AsTask().WaitAsync(Limit)) { }
        await closing.Completion.WaitAsync(Limit);
        Assert.True(mailbox.TryReopenAdmissionForIncomingHandoff());
    }

    // The Spot's Actor lane takes the accepted work during the pause.
    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    public async Task MemberWorkCancelledWhileHeldDoesNotRunAfterThePause(
        ZLinkUserSpotExecutionMode mode
    )
    {
        await using var host = await RecoveryHost.StartAsync(mode);
        using var cancel = new CancellationTokenSource();
        var work = await HoldInActorLaneAsync(host, cancel.Token);
        cancel.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => work.WaitAsync(Limit));
        Assert.True(
            SpinWait.SpinUntil(() => host.Spot._serial.PendingApplicationCount == 0, Limit)
        );

        await host.ConfirmAllAsync();
        await host.FlushMemberQueuesAsync();
        Assert.Equal(0, host.Calls);
    }

    // Returning the cancelled work's Spot claim waits for the opening relocation, which waits for
    // its Store record. The thread that cancels must not wait with it.
    [Fact]
    public async Task CancelDoesNotWaitForAnOpeningRelocationBoundary()
    {
        await using var host = await StartAsync(Placement.PerActor);
        var serial = host.Spot._serial;
        using var cancel = new CancellationTokenSource();
        var work = await HoldInActorLaneAsync(host, cancel.Token);
        // The shell seal leaves the member's claim in place.
        var seal = await serial.TrySealPerActorShellRelocationAsync();
        Assert.NotNull(seal);
        var recording = NewSignal();
        var recorded = NewSignal();
        var opening = OpenRelocationAsync(serial, seal, recording, recorded.Task);
        var cancelling = Task.CompletedTask;
        try
        {
            await recording.Task.WaitAsync(Limit);
            cancelling = Task.Run(cancel.Cancel);
            await cancelling.WaitAsync(Limit);
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => work.WaitAsync(Limit));
            Assert.False(opening.IsCompleted);
        }
        finally
        {
            recorded.TrySetResult();
            await opening.WaitAsync(Limit);
            await cancelling.WaitAsync(Limit);
        }

        Assert.True(await opening);
        // Ready means that no seal and no execution claim is left.
        Assert.True(
            SpinWait.SpinUntil(
                () => serial.IsRelocationReady && serial.PendingApplicationCount == 0,
                Limit
            )
        );
        await host.ConfirmAllAsync();
        await host.FlushMemberQueuesAsync();
        Assert.Equal(0, host.Calls);
    }

    /// <summary>Pauses the gate and posts one accepted member work to the Spot's Actor lane.</summary>
    private static async Task<Task> HoldInActorLaneAsync(
        RecoveryHost host,
        CancellationToken cancellationToken
    )
    {
        await host.PauseAsync();
        Task work;
        using (ZLinkFrameworkRuntime.EnterAcceptedOperation(NewOperation()))
            work = host
                .Spot._serial.ExecuteActorAsync(
                    host.Actor.ActorId,
                    (_, _, _) =>
                    {
                        host.Called();
                        return ValueTask.CompletedTask;
                    },
                    new MemberRecord(host.Actor),
                    cancellationToken
                )
                .AsTask();
        await host.FlushActorLaneAsync();
        Assert.False(work.IsCompleted);
        Assert.Equal(1, host.Spot._serial.PendingApplicationCount);
        return work;
    }

    /// <summary>Opens the sealed Spot and stays at its Store record until the test ends it.</summary>
    private static Task<bool> OpenRelocationAsync(
        ZLinkSpotSerialExecutor serial,
        ZLinkSpotExecutionRelocationSeal seal,
        TaskCompletionSource recording,
        Task recorded
    ) =>
        serial
            .TryOpenRelocationAfterMessageFollowAsync(
                seal,
                static () => { },
                () =>
                {
                    recording.TrySetResult();
                    return new ValueTask(recorded);
                }
            )
            .AsTask();

    // The gate reopens right after the selecting scan read the first callback as paused. The second
    // one then reads Allowed, but keeps its place behind the first.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ReopeningDuringASelectionKeepsTheLifecycleOrder(bool shared)
    {
        using var errors = new ZLinkRuntimeErrorSink();
        var status = ZLinkObjectExecutionStatus.Paused;
        await using var queue = NewQueue(errors, shared, () => status);
        var order = new ConcurrentQueue<string>();
        var release = NewSignal();
        // One scan finds the cleanup runnable and the next one takes an item out.
        var readsUntilReopen = 2;
        ZLinkObjectExecutionStatus ReadFirst()
        {
            var read = status;
            if (--readsUntilReopen == 0)
                status = ZLinkObjectExecutionStatus.Allowed;
            return read;
        }
        try
        {
            // No scan reads a status while this turn occupies the lifecycle lane.
            var running = PostLifecycle(queue, order, "running", null, release.Task);
            var first = PostLifecycle(queue, order, "first", ReadFirst);
            var second = PostLifecycle(queue, order, "second", () => status);
            var cleanup = PostLifecycle(queue, order, "cleanup", null);
            release.TrySetResult();

            await Task.WhenAll(
                    running.Completion,
                    first.Completion,
                    second.Completion,
                    cleanup.Completion
                )
                .WaitAsync(Limit);
            Assert.Equal(
                new[] { "first", "second" },
                order.Where(static name => name is "first" or "second").ToArray()
            );
        }
        finally
        {
            // Held work would otherwise keep the queue from draining at disposal.
            release.TrySetResult();
            status = ZLinkObjectExecutionStatus.Allowed;
            queue.NotifyReadiness();
        }
    }

    // An ended callback starts nothing, so it does not wait behind a held one.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task EndedLifecycleCallbackPassesAHeldOne(bool shared)
    {
        using var errors = new ZLinkRuntimeErrorSink();
        var status = ZLinkObjectExecutionStatus.Paused;
        await using var queue = NewQueue(errors, shared, () => status);
        var order = new ConcurrentQueue<string>();
        try
        {
            var held = PostLifecycle(queue, order, "held", () => status);
            var ended = PostLifecycle(
                queue,
                order,
                "ended",
                static () => ZLinkObjectExecutionStatus.Stopped
            );

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                ended.Completion.WaitAsync(Limit)
            );
            Assert.False(held.Completion.IsCompleted);
            Assert.Empty(order);
        }
        finally
        {
            status = ZLinkObjectExecutionStatus.Allowed;
            queue.NotifyReadiness();
        }
    }

    private static ZLinkSerialWorkItem PostLifecycle(
        ZLinkSerialExecutionQueue queue,
        ConcurrentQueue<string> order,
        string name,
        Func<ZLinkObjectExecutionStatus>? status,
        Task? release = null
    )
    {
        Assert.Equal(
            ZLinkSerialPostAdmission.Accepted,
            queue.TryPostNextWithAdmission(
                async _ =>
                {
                    order.Enqueue(name);
                    if (release is not null)
                        await release;
                },
                out var item,
                posted => posted.ExecutionAllowed = status
            )
        );
        return item;
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task CancelBeforeReopenEndsHeldWorkWithoutRunningIt(bool shared, bool lifecycle)
    {
        using var errors = new ZLinkRuntimeErrorSink();
        var status = ZLinkObjectExecutionStatus.Paused;
        await using var queue = NewQueue(errors, shared, () => status);
        using var cancel = new CancellationTokenSource();
        var calls = 0;
        ValueTask Run(CancellationToken _)
        {
            Interlocked.Increment(ref calls);
            return ValueTask.CompletedTask;
        }
        Task Flush() =>
            queue
                .RunLifecycleAsync(static _ => ValueTask.CompletedTask, CancellationToken.None)
                .AsTask()
                .WaitAsync(Limit);
        try
        {
            Task waiting;
            if (lifecycle)
            {
                Assert.Equal(
                    ZLinkSerialPostAdmission.Accepted,
                    queue.TryPostNextWithAdmission(
                        Run,
                        out var item,
                        posted =>
                        {
                            posted.ExecutionAllowed = () => status;
                            posted.AllowCancelBeforeStart();
                        }
                    )
                );
                waiting = queue.WaitCancellableAsync(item, cancel.Token).AsTask();
            }
            else
                using (ZLinkFrameworkRuntime.EnterAcceptedOperation(NewOperation()))
                    waiting = queue.RunForCallerAsync(Run, transferred: false, cancel.Token);
            await Flush();
            Assert.False(waiting.IsCompleted);

            // No await separates the two, so the order alone has to decide.
            cancel.Cancel();
            status = ZLinkObjectExecutionStatus.Allowed;
            queue.NotifyReadiness();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => waiting.WaitAsync(Limit));
            await Flush();
            Assert.True(
                SpinWait.SpinUntil(
                    () => queue.ApplicationPendingCount + queue.LifecyclePendingCount == 0,
                    Limit
                )
            );
            Assert.Equal(0, Volatile.Read(ref calls));
        }
        finally
        {
            status = ZLinkObjectExecutionStatus.Allowed;
            queue.NotifyReadiness();
        }
    }

    public enum QueuedAt
    {
        SpotLine,
        PerActorMember,
        SpotWideMember,
        EntryActor,
    }

    private static Task<RecoveryHost> StartAsync(QueuedAt at) =>
        StartAsync(
            at switch
            {
                QueuedAt.SpotWideMember => Placement.SpotWide,
                QueuedAt.EntryActor => Placement.Unjoined,
                _ => Placement.PerActor,
            }
        );

    // The queue took the work while the gate was open, and its caller gives up during the pause.
    [Theory]
    [InlineData(QueuedAt.SpotLine)]
    [InlineData(QueuedAt.PerActorMember)]
    [InlineData(QueuedAt.SpotWideMember)]
    [InlineData(QueuedAt.EntryActor)]
    public async Task WorkQueuedBeforeThePauseEndsWhenItsCallerCancelsDuringIt(QueuedAt at)
    {
        await using var host = await StartAsync(at);
        using var cancel = new CancellationTokenSource();
        var (work, occupant, release) = await QueueBehindARunningTurnAsync(host, at, cancel.Token);
        try
        {
            await host.PauseAsync();
            cancel.Cancel();

            // The turn before it still runs, so the cancellation alone ended the work.
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => work.WaitAsync(Limit));
            Assert.False(occupant.IsCompleted);
            release.TrySetResult();
            // A SpotWide turn that yielded resumes only after the pause.
            if (at != QueuedAt.SpotWideMember)
            {
                await occupant.WaitAsync(Limit);
                await AssertNothingIsQueuedAsync(host);
            }

            await host.ConfirmAllAsync();
            await occupant.WaitAsync(Limit);
            await AssertNothingIsQueuedAsync(host);
            await host.FlushMailboxAsync();
            await FlushAsync(host.Spot);
            Assert.Equal(0, host.Calls);
        }
        finally
        {
            release.TrySetResult();
        }
    }

    // Submit and completion spec §9: a queue that is not paused runs the work it took. The Actor
    // mailbox always withdrew a waiting turn whose caller cancelled.
    [Theory]
    [InlineData(QueuedAt.SpotLine, 1)]
    [InlineData(QueuedAt.PerActorMember, 1)]
    [InlineData(QueuedAt.SpotWideMember, 1)]
    [InlineData(QueuedAt.EntryActor, 0)]
    public async Task CancelWhileTheGateIsOpenEndsOnlyTheWait(QueuedAt at, int expectedCalls)
    {
        await using var host = await StartAsync(at);
        using var cancel = new CancellationTokenSource();
        var (work, occupant, release) = await QueueBehindARunningTurnAsync(host, at, cancel.Token);
        try
        {
            cancel.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => work.WaitAsync(Limit));
            Assert.False(occupant.IsCompleted);
        }
        finally
        {
            release.TrySetResult();
        }

        await occupant.WaitAsync(Limit);
        await AssertNothingIsQueuedAsync(host);
        Assert.Equal(expectedCalls, host.Calls);
    }

    /// <summary>Queues work behind a turn that runs until the returned signal.</summary>
    private static async Task<(
        Task Work,
        Task Occupant,
        TaskCompletionSource Release
    )> QueueBehindARunningTurnAsync(
        RecoveryHost host,
        QueuedAt at,
        CancellationToken cancellationToken
    )
    {
        var release = NewSignal();
        ValueTask Call()
        {
            host.Called();
            return ValueTask.CompletedTask;
        }
        if (at is QueuedAt.PerActorMember or QueuedAt.SpotWideMember)
        {
            var lane = await host.OccupyActorLaneAsync(release.Task);
            var member = host
                .Spot._serial.ExecuteActorAsync(
                    host.Actor.ActorId,
                    (_, _, _) => Call(),
                    new MemberRecord(host.Actor),
                    cancellationToken
                )
                .AsTask();
            host.AwaitQueuedBehind(lane);
            return (member, lane.Completion, release);
        }

        var entered = NewSignal();
        ValueTask Occupy()
        {
            entered.TrySetResult();
            return new ValueTask(release.Task);
        }
        Task occupant;
        Task work;
        Func<int> queued;
        if (at == QueuedAt.EntryActor)
        {
            occupant = host
                .Actor.ExecuteDispatchAsync(_ => Occupy(), CancellationToken.None)
                .AsTask();
            await entered.Task.WaitAsync(Limit);
            work = host.Actor.ExecuteDispatchAsync(_ => Call(), cancellationToken).AsTask();
            queued = () => host.Actor._dispatchMailbox._queue.ApplicationPendingCount;
        }
        else
        {
            var serial = host.Spot._serial;
            occupant = serial.ExecuteAsync((_, _) => Occupy(), CancellationToken.None).AsTask();
            await entered.Task.WaitAsync(Limit);
            work = serial.ExecuteAsync((_, _) => Call(), cancellationToken).AsTask();
            queued = () => serial.PendingApplicationCount;
        }
        Assert.True(SpinWait.SpinUntil(() => queued() == 2, Limit));
        return (work, occupant, release);
    }

    // The queue returns the reservation and the Spot's execution claim after the caller's result.
    private static async Task AssertNothingIsQueuedAsync(RecoveryHost host)
    {
        Assert.True(
            SpinWait.SpinUntil(
                () =>
                    host.Spot._serial.PendingApplicationCount == 0
                    && !host.Spot._serial.HasPendingApplicationWork
                    && host.Actor._dispatchMailbox._queue.ApplicationPendingCount == 0,
                Limit
            )
        );
        await host.FlushMailboxAsync();
    }

    // The gate reopens between the two steps of the side that comes second: the cancellation has
    // read the pause, or the consumer has read the open gate.
    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task CancelThatMeetsTheStartOfReopenedWorkEndsItOnce(bool shared, bool startFirst)
    {
        using var errors = new ZLinkRuntimeErrorSink();
        using var cancel = new CancellationTokenSource();
        using var started = new ManualResetEventSlim();
        var finish = NewSignal();
        var paused = false;
        var calls = 0;
        ZLinkSerialWorkItem? item = null;
        Func<ZLinkObjectExecutionStatus>? nextRead = null;
        ZLinkObjectExecutionStatus Status() =>
            Interlocked.Exchange(ref nextRead, null) is { } read ? read()
            : Volatile.Read(ref paused) ? ZLinkObjectExecutionStatus.Paused
            : ZLinkObjectExecutionStatus.Allowed;
        await using var queue = NewQueue(errors, shared, Status);
        void Reopen()
        {
            Volatile.Write(ref paused, false);
            queue.NotifyReadiness();
        }
        try
        {
            var work = await HoldQueuedWorkAsync(
                queue,
                _ =>
                {
                    Interlocked.Increment(ref calls);
                    item = ZLinkSerialTurn.Current!.Item;
                    started.Set();
                    return new ValueTask(finish.Task);
                },
                () => Volatile.Write(ref paused, true),
                cancel.Token
            );

            if (startFirst)
            {
                // The held queue is idle, so the cancellation makes this read.
                nextRead = () =>
                {
                    Reopen();
                    Assert.True(started.Wait(Limit));
                    return ZLinkObjectExecutionStatus.Paused;
                };
                cancel.Cancel();
            }
            else
            {
                // The consumer makes the read that follows its claim, right before the start.
                queue.ConsumerSelected = () =>
                {
                    queue.ConsumerSelected = null;
                    nextRead = () =>
                    {
                        nextRead = () => ZLinkObjectExecutionStatus.Paused;
                        cancel.Cancel();
                        return ZLinkObjectExecutionStatus.Allowed;
                    };
                };
                Reopen();
            }

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => work.WaitAsync(Limit));
            Assert.Equal(startFirst, started.IsSet);
            // The caller stopped waiting, but the work ends only with its callback.
            if (startFirst)
                Assert.False(item!.Completion.IsCompleted);
            finish.TrySetResult();
            if (startFirst)
                await item!.Completion.WaitAsync(Limit);
            Assert.True(SpinWait.SpinUntil(() => queue.ApplicationPendingCount == 0, Limit));
            await FlushAsync(queue);
            Assert.Equal(startFirst ? 1 : 0, Volatile.Read(ref calls));
        }
        finally
        {
            finish.TrySetResult();
            Reopen();
        }
    }

    // Both start together, so either may win. The parameter only swaps their threads.
    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task CancelTogetherWithReopenEndsQueuedWorkOnce(
        bool shared,
        bool cancelOnThisThread
    )
    {
        using var errors = new ZLinkRuntimeErrorSink();
        for (var round = 0; round < 200; round++)
        {
            var paused = false;
            await using var queue = NewQueue(
                errors,
                shared,
                () =>
                    Volatile.Read(ref paused)
                        ? ZLinkObjectExecutionStatus.Paused
                        : ZLinkObjectExecutionStatus.Allowed
            );
            using var cancel = new CancellationTokenSource();
            var calls = 0;
            ZLinkSerialWorkItem? started = null;
            var work = await HoldQueuedWorkAsync(
                queue,
                _ =>
                {
                    Interlocked.Increment(ref calls);
                    started = ZLinkSerialTurn.Current!.Item;
                    return ValueTask.CompletedTask;
                },
                () => Volatile.Write(ref paused, true),
                cancel.Token
            );
            void Reopen()
            {
                Volatile.Write(ref paused, false);
                queue.NotifyReadiness();
            }
            using var start = new Barrier(2);
            var other = Task.Run(() =>
            {
                start.SignalAndWait();
                if (cancelOnThisThread)
                    Reopen();
                else
                    cancel.Cancel();
            });
            start.SignalAndWait();
            if (cancelOnThisThread)
                cancel.Cancel();
            else
                Reopen();
            await other;

            var completed = await Record.ExceptionAsync(() => work.WaitAsync(Limit));
            Assert.True(completed is null or OperationCanceledException, completed?.ToString());
            Assert.True(SpinWait.SpinUntil(() => queue.ApplicationPendingCount == 0, Limit));
            await FlushAsync(queue);
            if (started is { } item)
            {
                // The start won. A late cancellation can still have ended the caller's wait.
                Assert.Equal(1, Volatile.Read(ref calls));
                await item.Completion.WaitAsync(Limit);
            }
            else
            {
                Assert.IsAssignableFrom<OperationCanceledException>(completed);
                Assert.Equal(0, Volatile.Read(ref calls));
            }
        }
    }

    // Every member and Spot message takes this path. A token that cannot be cancelled adds
    // nothing to Task.WaitAsync, and any other token adds one object and its registration.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task CallerCancellationAddsOneRegisteredObjectPerWork(bool cancellable)
    {
        const int calls = 200;
        using var errors = new ZLinkRuntimeErrorSink();
        using var cancel = new CancellationTokenSource();
        var token = cancellable ? cancel.Token : CancellationToken.None;
        await using var queue = NewQueue(
            errors,
            shared: false,
            () => ZLinkObjectExecutionStatus.Allowed
        );
        var entered = NewSignal();
        var release = NewSignal();
        // Work stays queued behind this turn, so every wait below really waits.
        var running = queue.RunForCallerAsync(
            _ =>
            {
                entered.TrySetResult();
                return new ValueTask(release.Task);
            },
            transferred: false,
            CancellationToken.None
        );
        try
        {
            await entered.Task.WaitAsync(Limit);
            Func<CancellationToken, ValueTask> callback = static _ => ValueTask.CompletedTask;
            var allowed = PerCallAllocation.MinWindow(
                () =>
                {
                    queue.TryPostApplicationWithAdmission(callback, false, out var item);
                    _ = item.Completion.WaitAsync(token);
                    if (cancellable)
                        _ = new RegisteredObject(queue, item, token);
                },
                calls
            );
            var actual = PerCallAllocation.MinWindow(
                () => _ = queue.RunForCallerAsync(callback, transferred: false, token),
                calls
            );
            Assert.True(actual <= allowed, $"{actual} > {allowed} bytes for {calls} calls");
        }
        finally
        {
            release.TrySetResult();
        }
        await running.WaitAsync(Limit);
    }

    // Three references and one registration, like the object under test.
    private sealed class RegisteredObject
    {
        internal object Queue { get; }
        internal object Item { get; }
        internal object? Inner { get; }
        internal CancellationTokenRegistration Registration { get; }

        internal RegisteredObject(object queue, object item, CancellationToken token)
        {
            Queue = queue;
            Item = item;
            Registration = token.UnsafeRegister(static _ => { }, this);
        }
    }

    // A placement hands over when its running callback has ended. The lane's callback yields, so
    // the gate is free and only that callback can still hold the hand-over.
    [Fact]
    public async Task PlacementReleaseWaitsForACallbackWhoseCallerCancelled()
    {
        using var errors = new ZLinkRuntimeErrorSink();
        using var cancel = new CancellationTokenSource();
        await using var parent = NewQueue(
            errors,
            shared: true,
            () => ZLinkObjectExecutionStatus.Allowed
        );
        await using var lane = new ZLinkSerialExecutionQueue(
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None),
            errors,
            CancellationToken.None,
            ZLinkExecutionLanePolicy.Default,
            sharedOwner: parent
        );
        var suspended = NewSignal();
        var finish = NewSignal();
        var ended = false;
        ZLinkSerialWorkItem? item = null;
        try
        {
            var work = lane.RunForCallerAsync(
                async _ =>
                {
                    var turn = ZLinkSerialTurn.Current!;
                    item = turn.Item;
                    var io = turn.YieldFrameworkCallAsync(
                        _ => new ValueTask(finish.Task),
                        CancellationToken.None
                    );
                    suspended.TrySetResult();
                    await io;
                    Volatile.Write(ref ended, true);
                },
                transferred: false,
                cancel.Token
            );
            await suspended.Task.WaitAsync(Limit);
            cancel.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => work.WaitAsync(Limit));

            var endedAtRelease = ReleaseAsync();
            // The release reads the running work on the gate before this turn runs there.
            Assert.True(await lane.RunOnSharedGateAsync(() => true).AsTask().WaitAsync(Limit));
            Assert.False(item!.Completion.IsCompleted);
            Assert.False(endedAtRelease.IsCompleted);

            finish.TrySetResult();
            Assert.True(await endedAtRelease.WaitAsync(Limit));
        }
        finally
        {
            finish.TrySetResult();
        }

        async Task<bool> ReleaseAsync()
        {
            await lane.ReleaseExecutionPlacementAsync();
            return Volatile.Read(ref ended);
        }
    }

    /// <summary>
    /// Queues work behind a running turn, pauses the gate and ends that turn, so the pause holds
    /// work that the queue took while the gate was open.
    /// </summary>
    private static async Task<Task> HoldQueuedWorkAsync(
        ZLinkSerialExecutionQueue queue,
        Func<CancellationToken, ValueTask> callback,
        Action pause,
        CancellationToken cancellationToken
    )
    {
        var entered = NewSignal();
        var release = NewSignal();
        var running = queue.RunForCallerAsync(
            _ =>
            {
                entered.TrySetResult();
                return new ValueTask(release.Task);
            },
            transferred: false,
            CancellationToken.None
        );
        await entered.Task.WaitAsync(Limit);
        var work = queue.RunForCallerAsync(callback, transferred: false, cancellationToken);
        pause();
        release.TrySetResult();
        await running.WaitAsync(Limit);
        await FlushAsync(queue);
        Assert.False(work.IsCompleted);
        Assert.Equal(1, queue.ApplicationPendingCount);
        return work;
    }

    private static Task FlushAsync(ZLinkSerialExecutionQueue queue) =>
        queue
            .RunLifecycleAsync(static _ => ValueTask.CompletedTask, CancellationToken.None)
            .AsTask()
            .WaitAsync(Limit);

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
        Task work;
        if (send)
        {
            using (ZLinkFrameworkRuntime.EnterAcceptedOperation(operation))
                await host.SendAsync(payload, static () => { });
            work = host.Probe.Received;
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
        await host.FlushMemberQueuesAsync();
        Assert.Equal(send ? 0 : 1, host.Probe.Asked);
        Assert.Equal(send ? 1 : 0, host.Probe.Sent);
    }

    // The Actor joined another Spot while its request waits in the previous Spot's Actor lane, and
    // that other Spot is the last gate the Actor waits for.
    [Fact]
    public async Task WorkLeftInThePreviousSpotRunsWhenTheNextSpotReopensLast()
    {
        await using var host = await RecoveryHost.StartAsync(
            ZLinkUserSpotExecutionMode.SpotWide,
            withNext: true
        );
        var release = NewSignal();
        var occupant = await host.OccupyActorLaneAsync(release.Task);
        var work = host.Ask("count");
        host.AwaitQueuedBehind(occupant);
        await host.PauseAsync();
        release.TrySetResult();
        await occupant.Record.HeldByPause.WaitAsync(Limit);
        host.Actor.LeaveSpotIfCurrent(host.Spot);
        host.Actor.JoinSpot(host.Next);

        await host.ConfirmAsync(host.Spot);
        await host.ConfirmAsync(host.Actor);
        await FlushAsync(host.Spot);
        Assert.Equal(ZLinkObjectExecutionStatus.Paused, host.Actor.ExecutionStatus);
        Assert.False(work.IsCompleted);
        await host.ConfirmAsync(host.Next);

        await occupant.Completion.WaitAsync(Limit);
        Assert.Equal("count", await work.WaitAsync(Limit));
        Assert.Equal(1, host.Probe.Asked);
    }

    // A lifecycle callback waits in the Spot's Actor lane as well, so a Leave that commits
    // meanwhile must not hide it from the Actor's wake.
    [Theory]
    [InlineData(Placement.PerActor)]
    [InlineData(Placement.SpotWide)]
    public async Task LifecycleCallbackLeftInThePreviousSpotRunsWhenItsActorReopens(
        Placement placement
    )
    {
        await using var host = await StartAsync(placement);
        var callback = await HoldLifecycleCallbackAsync(host, LifecycleHeldAt.BetweenQueues);
        host.Actor.LeaveSpotIfCurrent(host.Spot);

        await host.ConfirmAsync(host.Spot);
        await FlushAsync(host.Spot);
        Assert.False(callback.IsCompleted);
        await host.ConfirmAsync(host.Actor);

        await callback.WaitAsync(Limit);
        Assert.Equal(1, host.Calls);
    }

    // The Spot's stop ends the callback itself. Waiting for the Actor's own cleanup would keep
    // the Spot's Actor lane from draining.
    [Theory]
    [InlineData(Placement.PerActor)]
    [InlineData(Placement.SpotWide)]
    public async Task SpotStopEndsAHeldLifecycleCallback(Placement placement)
    {
        await using var host = await StartAsync(placement);
        var callback = await HoldLifecycleCallbackAsync(host, LifecycleHeldAt.BetweenQueues);
        host.Actor.LeaveSpotIfCurrent(host.Spot);

        await Task.Run(host.Spot.CancelActiveOperations).WaitAsync(Limit);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => callback.WaitAsync(Limit));
        Assert.Equal(0, host.Calls);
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
        var opening = OpenRelocationAsync(serial, seal, recording, recorded.Task);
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
                        Assert.True(releaseLane.Wait(Limit));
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

    // Both start together, so either may win. The parameter only swaps their threads.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task CancelTogetherWithReopenEndsHeldWorkOnce(bool cancelOnThisThread)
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
                if (cancelOnThisThread)
                    Reopen();
                else
                    cancel.Cancel();
            });
            start.SignalAndWait();
            if (cancelOnThisThread)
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
        internal ZLinkSpotActivation Next { get; private set; } = null!;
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
            bool joined = true,
            bool withNext = false
        )
        {
            var host = new RecoveryHost(mode);
            try
            {
                await host.InitializeAsync(instance, joined, withNext);
                return host;
            }
            catch
            {
                await host.DisposeAsync();
                throw;
            }
        }

        private async Task InitializeAsync(bool instance, bool joined, bool withNext)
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
            if (withNext)
            {
                await _services
                    .GetRequiredService<IZLinkSpotManager>()
                    .GetOrCreate("next", "held")
                    .InMesh("held-work")
                    .Async();
                Next = Assert.Single(
                    Runtime.GetSpotNodeRuntime("held-work").Spots,
                    spot => !ReferenceEquals(spot, Spot)
                );
                _confirmations[Next] = new();
            }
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
            _locations.ApplyRecoveredAuthorityAsync = async (execution, snapshot, expected) =>
            {
                if (_confirmations.TryGetValue(execution, out var confirmation))
                {
                    confirmation.Reached.TrySetResult();
                    await confirmation.Release.Task;
                }
                await apply(execution, snapshot, expected);
            };
            // The host subscribed first, so its wake has run when this signal is set. Owner
            // admission also wakes objects that recovery has not confirmed yet.
            _locations.ExecutionsResumed += executions =>
            {
                var outage = _locations.GetHealthSnapshot().StoreOutage;
                foreach (var (execution, confirmation) in _confirmations)
                    if (
                        executions.Contains(execution)
                        && outage?.Executions.Contains(execution) != true
                    )
                        confirmation.Resumed.TrySetResult();
            };

            _store.OriginalLease = _locations.OwnerToken.LeaseGeneration;
            _time.Advance(TimeSpan.FromSeconds(1));
            _store.Fail = true;
            Assert.False(await _locations.RenewOwnerLeaseOnceAsync());
            Assert.NotNull(_locations.GetHealthSnapshot().StoreOutage);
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
                            Assert.True(open.Wait(Limit * 2));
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
                        ZlinkStreamCodec.Raw,
                        ZlinkStreamHeaderFlags.None,
                        null,
                        HeldActorSendHandler.PacketName,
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

        // A turn that no pause holds, in the lane that keeps the member's work.
        internal Task FlushActorLaneAsync() =>
            Spot
                ._serial.ExecuteActorLifecycleAsync(
                    Actor.ActorId,
                    static _ => ValueTask.FromResult(true),
                    CancellationToken.None
                )
                .AsTask()
                .WaitAsync(Limit);

        internal async Task FlushMemberQueuesAsync()
        {
            await FlushMailboxAsync();
            await FlushActorLaneAsync();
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
        private int _sent;
        private readonly TaskCompletionSource<string> _received = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        internal int Asked => Volatile.Read(ref _asked);
        internal int Sent => Volatile.Read(ref _sent);

        // The first message a send handler received.
        internal Task<string> Received => _received.Task;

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

        internal void Receive(string message)
        {
            Interlocked.Increment(ref _sent);
            _received.TrySetResult(message);
        }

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

        public void Configure()
        {
            Context.Handlers.AddActorPacket<HeldActorHandler, HeldActor>(nameof(String));
            Context.Handlers.AddActorPacket<HeldActorSendHandler, HeldActor>(
                HeldActorSendHandler.PacketName
            );
        }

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

    private sealed class HeldActorSendHandler
        : IZLinkSpotActorSendHandler<HeldSpot, HeldActor, string>
    {
        internal const string PacketName = "held-send";

        public ValueTask HandleAsync(
            HeldSpot spot,
            HeldActor actor,
            IZLinkMessageContext context,
            string message,
            CancellationToken ct
        )
        {
            actor.Probe.Receive(message);
            return ValueTask.CompletedTask;
        }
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
