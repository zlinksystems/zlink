using System.Diagnostics;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;
using Zlink.Framework.Runtime.Timers;

namespace Zlink.Framework.UnitTests;

public sealed class TimerLifecycleTests(Xunit.Abstractions.ITestOutputHelper output)
{
    [Fact]
    public async Task ConcurrentReservationsCoalesceWakeWithoutThrowing()
    {
        var fullExceptions = 0;
        void Observe(
            object? sender,
            System.Runtime.ExceptionServices.FirstChanceExceptionEventArgs args
        )
        {
            if (
                args.Exception is SemaphoreFullException
                && Environment.StackTrace.Contains(
                    "ZLinkTimerScheduler.SignalWake",
                    StringComparison.Ordinal
                )
            )
                Interlocked.Increment(ref fullExceptions);
        }

        var time = new ControllableTimeProvider();
        await using var scheduler = new ZLinkTimerScheduler(time);
        await using var timer = new ZLinkTimer(
            new ZLinkTimerLogicalSnapshot(
                "concurrent",
                TimeSpan.FromHours(1),
                new ZLinkTimerOptions(),
                time.GetUtcNow(),
                0,
                0,
                null,
                null
            ),
            CancellationToken.None,
            static (_, _, _) => ValueTask.FromResult(false),
            static (_, _, _, _) => ValueTask.CompletedTask,
            startFrozen: true,
            scheduler: scheduler
        );

        AppDomain.CurrentDomain.FirstChanceException += Observe;
        try
        {
            const int reservations = 20_000;
            Parallel.For(
                0,
                reservations,
                new ParallelOptions { MaxDegreeOfParallelism = 4 },
                version => scheduler.Schedule(timer, TimeSpan.FromHours(1), version)
            );
            Assert.Equal(reservations, scheduler.ScheduledEntryCount);
            Assert.Equal(0, Volatile.Read(ref fullExceptions));
        }
        finally
        {
            AppDomain.CurrentDomain.FirstChanceException -= Observe;
        }
    }

    [Fact]
    public async Task EarlierTimerRearmsDeadlineWithoutLosingTheWakeWaiter()
    {
        var time = new ControllableTimeProvider();
        await using var scheduler = new ZLinkTimerScheduler(time);
        var laterTicks = 0;
        var earlierTicks = 0;
        var laterArmed = time.WaitForNextTimerAsync(TimeSpan.FromSeconds(10));
        await using var later = Create("later", 10, () => laterTicks++);
        later.Resume();
        await laterArmed.WaitAsync(TimeSpan.FromSeconds(5));
        var earlierArmed = time.WaitForNextTimerAsync(TimeSpan.FromSeconds(1));
        await using var earlier = Create("earlier", 1, () => earlierTicks++);
        earlier.Resume();
        await earlierArmed.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(1, time.ActiveTimerCount);
        var nextEarlier = time.WaitForNextTimerAsync(TimeSpan.FromSeconds(1));
        time.AdvanceMonotonic(TimeSpan.FromSeconds(1));
        await nextEarlier.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(1, earlierTicks);
        Assert.Equal(0, laterTicks);
        var cancelledDeadline = time.WaitForNextTimerAsync(TimeSpan.FromSeconds(1));
        await earlier.CancelAsync();
        await cancelledDeadline.WaitAsync(TimeSpan.FromSeconds(5));
        var laterRearmed = time.WaitForNextTimerAsync(TimeSpan.FromSeconds(8));
        time.AdvanceMonotonic(TimeSpan.FromSeconds(1));
        await laterRearmed.WaitAsync(TimeSpan.FromSeconds(5));
        var nextLater = time.WaitForNextTimerAsync(TimeSpan.FromSeconds(10));
        time.AdvanceMonotonic(TimeSpan.FromSeconds(8));
        await nextLater.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(1, laterTicks);
        Assert.Equal(1, earlierTicks);
        await later.CancelAsync();
        await scheduler.DisposeAsync();
        Assert.Equal(0, time.ActiveTimerCount);
        Assert.Equal(0, scheduler.ScheduledEntryCount);

        ZLinkTimer Create(string name, int seconds, Action onTick) =>
            new(
                new ZLinkTimerLogicalSnapshot(
                    name,
                    TimeSpan.FromSeconds(seconds),
                    new ZLinkTimerOptions(),
                    time.GetUtcNow(),
                    0,
                    0,
                    null,
                    null
                ),
                CancellationToken.None,
                (_, _, _) =>
                {
                    onTick();
                    return ValueTask.FromResult(false);
                },
                static (_, _, _, _) => ValueTask.CompletedTask,
                startFrozen: true,
                scheduler: scheduler
            );
    }

    [Fact]
    public async Task TimerWaitBeyondMaximumTimerDelayIsChunkedUntilItsDeadline()
    {
        var time = new ControllableTimeProvider();
        await using var scheduler = new ZLinkTimerScheduler(time);
        var fired = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var maximumTimerDelay = TimeSpan.FromMilliseconds(uint.MaxValue - 1L);
        var finalDelay = TimeSpan.FromDays(1);
        var firstChunkArmed = time.WaitForNextTimerAsync(maximumTimerDelay);
        await using var timer = new ZLinkTimer(
            new ZLinkTimerLogicalSnapshot(
                "long-wait",
                maximumTimerDelay + finalDelay,
                new ZLinkTimerOptions(),
                time.GetUtcNow(),
                0,
                0,
                null,
                null
            ),
            CancellationToken.None,
            (_, _, _) =>
            {
                fired.TrySetResult();
                return ValueTask.FromResult(false);
            },
            static (_, _, _, _) => ValueTask.CompletedTask,
            startFrozen: true,
            scheduler: scheduler
        );

        timer.Resume();
        await firstChunkArmed.WaitAsync(TimeSpan.FromSeconds(5));
        var finalChunkArmed = time.WaitForNextTimerAsync(finalDelay);
        time.AdvanceMonotonic(maximumTimerDelay);
        await finalChunkArmed.WaitAsync(TimeSpan.FromSeconds(5));
        time.AdvanceMonotonic(finalDelay);
        await fired.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await timer.CancelAsync();
        await scheduler.DisposeAsync();

        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task NormalTicksDoNotThrowCancellationAndShutdownDrainsWaits()
    {
        var cancellations = 0;
        void Observe(
            object? sender,
            System.Runtime.ExceptionServices.FirstChanceExceptionEventArgs e
        )
        {
            if (
                e.Exception is OperationCanceledException
                && Environment.StackTrace.Contains(
                    nameof(ZLinkTimerScheduler),
                    StringComparison.Ordinal
                )
            )
                Interlocked.Increment(ref cancellations);
        }
        AppDomain.CurrentDomain.FirstChanceException += Observe;
        try
        {
            var time = new ControllableTimeProvider();
            await using var scheduler = new ZLinkTimerScheduler(time);
            const int tickCount = 100;
            var period = TimeSpan.FromSeconds(1);
            var count = 0;
            await using var timer = new ZLinkTimer(
                new ZLinkTimerLogicalSnapshot(
                    "normal",
                    period,
                    new ZLinkTimerOptions(),
                    time.GetUtcNow(),
                    0,
                    0,
                    null,
                    null
                ),
                CancellationToken.None,
                (_, _, _) =>
                {
                    Interlocked.Increment(ref count);
                    return ValueTask.FromResult(false);
                },
                static (_, _, _, _) => ValueTask.CompletedTask,
                startFrozen: true,
                scheduler: scheduler
            );
            var countsAtArming = new List<int>(tickCount + 1);
            var finalArm = time.WaitForNextTimerAsync(
                period,
                occurrences: tickCount + 1,
                beforeNextOccurrence: () =>
                {
                    countsAtArming.Add(Volatile.Read(ref count));
                    // Fire the virtual deadline before the scheduler can replace this wait.
                    time.AdvanceMonotonic(period);
                }
            );
            timer.Resume();
            await finalArm.WaitAsync(TimeSpan.FromSeconds(5));
            countsAtArming.Add(Volatile.Read(ref count));
            Assert.Equal(Enumerable.Range(0, tickCount + 1), countsAtArming);
            var tickCancellations = Volatile.Read(ref cancellations);
            await timer.CancelAsync();
            var drained = scheduler.DisposeAsync().AsTask();
            await drained.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(drained.IsCompletedSuccessfully);
            Assert.Equal(0, time.ActiveTimerCount);
            Assert.Equal(0, scheduler.TimerCount);
            Assert.Equal(0, scheduler.ScheduledEntryCount);
            output.WriteLine(
                $"tick cancellation exceptions: {tickCancellations}; shutdown cancellation exceptions: {cancellations - tickCancellations}; active timers: {time.ActiveTimerCount}"
            );
            Assert.True(
                tickCancellations == 0,
                $"scheduler tick cancellation exceptions: {tickCancellations}"
            );
        }
        finally
        {
            AppDomain.CurrentDomain.FirstChanceException -= Observe;
        }
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task Failure_observer_sees_timer_stop_policy_before_relocation_freeze(
        bool stopOnUnhandledException,
        bool observerFails
    )
    {
        await using var scheduler = new ZLinkTimerScheduler();
        await using var registry = new ZLinkSpotTimerRegistry(
            static () => false,
            scheduler: scheduler
        );
        var observed = new TaskCompletionSource<(
            bool Stopped,
            IReadOnlyList<ZLinkRelocationLogicalTimer> Timers
        )>(TaskCreationOptions.RunContinuationsAsynchronously);
        var timer = await registry.AddAsync(
            "failed-freeze",
            TimeSpan.FromMilliseconds(1),
            new ZLinkTimerOptions { StopOnUnhandledException = stopOnUnhandledException },
            typeof(TestTimerHandler),
            typeof(TestTimerSpot),
            CancellationToken.None,
            static (_, _, _, _) =>
                ValueTask.FromException<bool>(
                    new InvalidOperationException("timer handler failed")
                ),
            (_, _, _, stopped, cancellationToken) =>
            {
                cancellationToken.ThrowIfCancellationRequested();
                observed.TrySetResult((stopped, registry.FreezeRelocation()));
                return observerFails
                    ? ValueTask.FromException(
                        new InvalidOperationException("timer observer failed")
                    )
                    : ValueTask.CompletedTask;
            },
            CancellationToken.None
        );

        var observation = await observed.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(stopOnUnhandledException, observation.Stopped);
        Assert.Equal(stopOnUnhandledException, timer.IsDisposed);
        if (stopOnUnhandledException)
            Assert.Empty(observation.Timers);
        else
            Assert.Equal("failed-freeze", Assert.Single(observation.Timers).TimerId);
        await timer.CancelAsync();
    }

    [Theory]
    [InlineData(5)]
    [InlineData(-5)]
    public async Task TimerElapsedCursorIgnoresWallClockJump(int wallJumpSeconds)
    {
        var time = new ManualTimeProvider();
        await using var scheduler = new ZLinkTimerScheduler(time);
        var delivered = new TaskCompletionSource<ZLinkTimerTick>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var snapshot = new ZLinkTimerLogicalSnapshot(
            "clock-jump",
            TimeSpan.FromMilliseconds(100),
            new ZLinkTimerOptions(),
            time.GetUtcNow(),
            0,
            0,
            null,
            null
        );
        await using var timer = new ZLinkTimer(
            snapshot,
            CancellationToken.None,
            (tick, _, _) =>
            {
                delivered.TrySetResult(tick);
                return ValueTask.FromResult(false);
            },
            static (_, _, _, _) => ValueTask.CompletedTask,
            startFrozen: true,
            scheduler: scheduler
        );

        time.AdvanceMonotonicOnly(TimeSpan.FromMilliseconds(500));
        time.AdvanceWallClockOnly(TimeSpan.FromSeconds(wallJumpSeconds));
        timer.Resume();
        var tick = await delivered.Task.WaitAsync(TimeSpan.FromSeconds(2));

        Assert.Equal(TimeSpan.FromMilliseconds(500), tick.StartedElapsed);
        Assert.Equal((ulong)5, tick.ScheduledIndex);
        Assert.Equal(time.GetUtcNow(), tick.StartedAt);
    }

    [Fact]
    public async Task Timer_freeze_preserves_logical_cursor_and_resume_dispatches_due_tick()
    {
        var clock = new ControllableTimeProvider();
        await using var scheduler = new ZLinkTimerScheduler(clock);
        var tick = new TaskCompletionSource<ZLinkTimerTick>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var timer = new ZLinkTimer(
            new ZLinkTimerLogicalSnapshot(
                "relocatable",
                TimeSpan.FromMilliseconds(30),
                new ZLinkTimerOptions(),
                clock.GetUtcNow(),
                0,
                0,
                null,
                null
            ),
            CancellationToken.None,
            (value, _, _) =>
            {
                tick.TrySetResult(value);
                return ValueTask.FromResult(true);
            },
            static (_, _, _, _) => ValueTask.CompletedTask,
            scheduler: scheduler
        );

        var frozen = timer.Freeze();
        Assert.Equal("relocatable", frozen.Name);
        Assert.Equal<ulong>(0, frozen.DeliveryIndex);
        Assert.Null(frozen.PendingTick);
        clock.Advance(TimeSpan.FromMilliseconds(80));
        Assert.Null(timer.Snapshot().PendingTick);
        Assert.False(tick.Task.IsCompleted);

        timer.Resume();
        var delivered = await tick.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal<ulong>(1, delivered.DeliveryIndex);
        Assert.True(delivered.ScheduledIndex >= 1);
        Assert.Equal(delivered.ScheduledIndex - 1, delivered.SkippedTicks);
        await timer.DisposeAsync();
    }

    [Fact]
    public async Task Timer_freeze_commits_tick_that_started_before_freeze()
    {
        await using var scheduler = new ZLinkTimerScheduler();
        var tickStarted = new TaskCompletionSource<ZLinkTimerTick>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseTick = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var timer = new ZLinkTimer(
            "pending",
            TimeSpan.FromMilliseconds(1),
            new ZLinkTimerOptions(),
            CancellationToken.None,
            async (value, _) =>
            {
                tickStarted.TrySetResult(value);
                await releaseTick.Task.ConfigureAwait(false);
            },
            static (_, _, _, _) => ValueTask.CompletedTask,
            scheduler: scheduler
        );

        var started = await tickStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var frozen = timer.Freeze();
        Assert.Equal(started, frozen.PendingTick);
        Assert.Equal<ulong>(0, frozen.DeliveryIndex);

        releaseTick.TrySetResult();
        await WaitUntilAsync(() => timer.Snapshot().PendingTick is null);
        var completed = timer.Snapshot();
        Assert.Null(completed.PendingTick);
        Assert.Equal(started.DeliveryIndex, completed.DeliveryIndex);
        Assert.Equal(started.ScheduledIndex, completed.LastScheduledIndex);
        await timer.DisposeAsync();
    }

    [Fact]
    public async Task Frozen_relocation_snapshot_waits_for_active_tick_before_reading_cursor()
    {
        var tickStarted = new TaskCompletionSource<ZLinkTimerTick>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseTick = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var registry = new ZLinkSpotTimerRegistry(static () => false);
        _ = await registry.AddAsync(
            "quiescent",
            TimeSpan.FromMilliseconds(1),
            null,
            typeof(TestTimerHandler),
            typeof(TestTimerSpot),
            CancellationToken.None,
            async (_, tick, _, _) =>
            {
                tickStarted.TrySetResult(tick);
                await releaseTick.Task.ConfigureAwait(false);
                return true;
            },
            static (_, _, _, _, _) => ValueTask.CompletedTask,
            CancellationToken.None
        );

        var activeTick = await tickStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var boundary = registry.FreezeRelocation();
        Assert.Equal(
            activeTick,
            ZLinkSpotTimerRelocationCodec.Decode(Assert.Single(boundary)).Timer.PendingTick
        );
        var quiescent = registry
            .SnapshotFrozenRelocationAfterDispatchesAsync(CancellationToken.None)
            .AsTask();
        Assert.False(quiescent.IsCompleted);

        releaseTick.TrySetResult();
        var snapshot = await quiescent.WaitAsync(TimeSpan.FromSeconds(5));
        var timer = ZLinkSpotTimerRelocationCodec.Decode(Assert.Single(snapshot)).Timer;
        Assert.Null(timer.PendingTick);
        Assert.Equal(activeTick.DeliveryIndex, timer.DeliveryIndex);
        Assert.Equal(activeTick.ScheduledIndex, timer.LastScheduledIndex);
        await registry.DisposeAsync();
    }

    [Fact]
    public async Task Frozen_relocation_snapshot_skips_cancelled_timer_registration()
    {
        var registry = new ZLinkSpotTimerRegistry(static () => false);
        _ = await AddTimerAsync(registry, "active");
        var cancelled = await AddTimerAsync(registry, "cancelled");
        await cancelled.CancelAsync();

        var boundary = registry.FreezeRelocation();
        var snapshot = await registry.SnapshotFrozenRelocationAfterDispatchesAsync(
            CancellationToken.None
        );

        Assert.Equal(
            "active",
            ZLinkSpotTimerRelocationCodec.Decode(Assert.Single(boundary)).Timer.Name
        );
        Assert.Equal(
            "active",
            ZLinkSpotTimerRelocationCodec.Decode(Assert.Single(snapshot)).Timer.Name
        );
        await registry.DisposeAsync();
    }

    [Fact]
    public async Task Timer_freeze_keeps_tick_pending_when_dispatch_is_suppressed_after_freeze()
    {
        await using var scheduler = new ZLinkTimerScheduler();
        var tickStarted = new TaskCompletionSource<ZLinkTimerTick>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseDispatch = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var dispatchReturned = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var timer = new ZLinkTimer(
            new ZLinkTimerLogicalSnapshot(
                "suppressed",
                TimeSpan.FromMilliseconds(1),
                new ZLinkTimerOptions(),
                DateTimeOffset.UtcNow,
                0,
                0,
                null,
                null
            ),
            CancellationToken.None,
            async (value, _, _) =>
            {
                tickStarted.TrySetResult(value);
                await releaseDispatch.Task.ConfigureAwait(false);
                dispatchReturned.TrySetResult();
                return false;
            },
            static (_, _, _, _) => ValueTask.CompletedTask,
            scheduler: scheduler
        );

        var started = await tickStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var frozen = timer.Freeze();
        Assert.Equal(started, frozen.PendingTick);

        releaseDispatch.TrySetResult();
        await dispatchReturned.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await Task.Delay(20);
        var suppressed = timer.Snapshot();
        Assert.Equal(started, suppressed.PendingTick);
        Assert.Equal<ulong>(0, suppressed.DeliveryIndex);
        await timer.DisposeAsync();
    }

    [Fact]
    public Task Failed_timer_is_terminal_before_the_next_spot_turn() =>
        AssertTimerTerminalBeforeNextSpotTurnAsync(failHandler: true);

    [Fact]
    public Task Cancelled_timer_is_terminal_before_the_next_spot_turn() =>
        AssertTimerTerminalBeforeNextSpotTurnAsync(failHandler: false);

    private static async Task AssertTimerTerminalBeforeNextSpotTurnAsync(bool failHandler)
    {
        var timeout = TimeSpan.FromSeconds(5);
        var period = TimeSpan.FromSeconds(1);
        var time = new ControllableTimeProvider();
        using var errorSink = new ZLinkRuntimeErrorSink();
        await using var executor = new ZLinkSpotSerialExecutor(
            null!,
            static () => false,
            CancellationToken.None,
            errorSink,
            executionMode: ZLinkUserSpotExecutionMode.SpotWide
        );
        await using var scheduler = new ZLinkTimerScheduler(time);
        await using var registry = new ZLinkSpotTimerRegistry(
            static () => false,
            scheduler: scheduler
        );
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseHandler = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseDispatch = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var handlerFailure = new InvalidOperationException("timer handler failed");
        var reportedFailure = new TaskCompletionSource<(Exception Error, bool Stopped)>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var deadlineArmed = time.WaitForNextTimerAsync(period);
        var timer = await registry.AddAsync(
            "terminal-before-turn",
            period,
            new ZLinkTimerOptions { StopOnUnhandledException = true },
            typeof(TestTimerHandler),
            typeof(TestTimerSpot),
            CancellationToken.None,
            async (descriptor, _, runInTurnAsync, ct) =>
            {
                try
                {
                    await executor.ExecuteTimerAsync(
                        descriptor.Name,
                        async (_, _, executionToken) =>
                            await runInTurnAsync(
                                    async _ =>
                                    {
                                        started.SetResult();
                                        await releaseHandler.Task.ConfigureAwait(false);
                                        if (failHandler)
                                            throw handlerFailure;
                                        return true;
                                    },
                                    executionToken
                                )
                                .ConfigureAwait(false),
                        0,
                        ct
                    );
                    return true;
                }
                finally
                {
                    // Keep the timer's dispatch caller from processing the queue result
                    // until the next Spot turn has sampled the generation.
                    await releaseDispatch.Task.ConfigureAwait(false);
                }
            },
            (_, _, error, stopped, _) =>
            {
                reportedFailure.SetResult((error, stopped));
                return ValueTask.CompletedTask;
            },
            CancellationToken.None
        );

        try
        {
            await deadlineArmed.WaitAsync(timeout);
            time.Advance(period);
            await started.Task.WaitAsync(timeout);
            Task? pendingCancel = null;
            if (!failHandler)
            {
                pendingCancel = timer.CancelAsync().AsTask();
                Assert.False(pendingCancel.IsCompleted);
                Assert.True(timer.IsDisposed);
            }

            (bool Disposed, bool CancelDone, bool? PendingCancelDone) observed = default;
            var nextTurn = executor
                .ExecuteLifecycleAsync(
                    (_, _) =>
                    {
                        var disposed = timer.IsDisposed;
                        var pendingCancelDone = pendingCancel?.IsCompleted;
                        observed = (disposed, timer.CancelAsync().IsCompleted, pendingCancelDone);
                        return ValueTask.CompletedTask;
                    },
                    CancellationToken.None
                )
                .AsTask();
            Assert.False(nextTurn.IsCompleted, "timer callback still owns the Spot turn");

            releaseHandler.SetResult();
            await nextTurn.WaitAsync(timeout);
            Assert.True(
                observed.Disposed && observed.CancelDone && observed.PendingCancelDone != false,
                $"Next Spot turn: disposed={observed.Disposed}, cancel completed={observed.CancelDone}, "
                    + $"pending cancel completed={observed.PendingCancelDone?.ToString() ?? "n/a"}"
            );
            if (failHandler)
                Assert.Equal((handlerFailure, true), await reportedFailure.Task.WaitAsync(timeout));
        }
        finally
        {
            releaseHandler.TrySetResult();
            releaseDispatch.TrySetResult();
            await timer.CancelAsync().AsTask().WaitAsync(timeout);
        }
    }

    [Fact]
    public async Task Concurrent_cancel_and_dispose_wait_for_the_same_blocked_timer_pump()
    {
        await using var scheduler = new ZLinkTimerScheduler();
        var tickStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseTick = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var timer = new ZLinkTimer(
            "blocked",
            TimeSpan.FromMilliseconds(1),
            new ZLinkTimerOptions(),
            CancellationToken.None,
            async (_, _) =>
            {
                tickStarted.TrySetResult();
                await releaseTick.Task.ConfigureAwait(false);
            },
            static (_, _, _, _) => ValueTask.CompletedTask,
            scheduler: scheduler
        );

        await tickStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        var cancel = timer.CancelAsync().AsTask();
        var dispose = timer.DisposeAsync().AsTask();
        Assert.False(cancel.IsCompleted);
        Assert.False(dispose.IsCompleted);
        Assert.True(timer.IsDisposed);

        releaseTick.TrySetResult();
        await Task.WhenAll(cancel, dispose).WaitAsync(TimeSpan.FromSeconds(5));

        await timer.CancelAsync();
        await timer.DisposeAsync();
    }

    [Fact]
    public async Task Concurrent_cancel_callers_observe_the_same_cleanup_failure_after_pump_completion()
    {
        await using var scheduler = new ZLinkTimerScheduler();
        var tickStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseTick = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var timer = new ZLinkTimer(
            "failing-cancel",
            TimeSpan.FromMilliseconds(1),
            new ZLinkTimerOptions(),
            CancellationToken.None,
            async (_, cancellationToken) =>
            {
                using var registration = cancellationToken.Register(static () =>
                    throw new InvalidOperationException("cancel callback failed")
                );
                tickStarted.TrySetResult();
                await releaseTick.Task.ConfigureAwait(false);
            },
            static (_, _, _, _) => ValueTask.CompletedTask,
            scheduler: scheduler
        );
        await tickStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        Task first;
        using (ExecutionContext.SuppressFlow())
            first = timer.CancelAsync().AsTask();
        var second = timer.CancelAsync().AsTask();
        Assert.False(first.IsCompleted);
        Assert.False(second.IsCompleted);

        releaseTick.TrySetResult();
        var firstFailure = await Assert.ThrowsAsync<AggregateException>(() => first);
        var secondFailure = await Assert.ThrowsAsync<AggregateException>(() => second);
        Assert.Contains(
            firstFailure.InnerExceptions,
            static error => error is InvalidOperationException
        );
        Assert.Same(firstFailure, secondFailure);
    }

    [Fact]
    public async Task Registry_close_rejects_new_timers_and_finalizes_every_admitted_timer()
    {
        var registry = new ZLinkSpotTimerRegistry(static () => false);
        var admitted = new List<IZLinkTimer>();
        for (var index = 0; index < 32; index++)
        {
            admitted.Add(await AddTimerAsync(registry, $"timer-{index}"));
        }

        Task first;
        using (ExecutionContext.SuppressFlow())
            first = registry.DisposeAsync().AsTask();
        var second = registry.DisposeAsync().AsTask();
        await Task.WhenAll(first, second).WaitAsync(TimeSpan.FromSeconds(5));

        Assert.All(admitted, static timer => Assert.True(timer.IsDisposed));
        await Assert.ThrowsAsync<ObjectDisposedException>(async () =>
            await AddTimerAsync(registry, "after-close")
        );
    }

    [Fact]
    public async Task Scheduler_disposal_completes_when_execution_context_flow_is_suppressed()
    {
        var scheduler = new ZLinkTimerScheduler();
        Task disposal;
        using (ExecutionContext.SuppressFlow())
            disposal = scheduler.DisposeAsync().AsTask();
        await disposal.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task One_scheduler_owns_deadlines_for_all_registered_timers()
    {
        await using var scheduler = new ZLinkTimerScheduler();
        var registry = new ZLinkSpotTimerRegistry(static () => false, scheduler: scheduler);
        for (var index = 0; index < 32; index++)
            await AddTimerAsync(registry, $"shared-{index}");

        Assert.Equal(32, scheduler.TimerCount);
        Assert.Equal(32, scheduler.ScheduledEntryCount);

        await registry.DisposeAsync();
        Assert.Equal(0, scheduler.TimerCount);
    }

    [Fact]
    public async Task Registry_relocation_roundtrip_restores_registration_and_cursor_frozen()
    {
        var source = new ZLinkSpotTimerRegistry(static () => false);
        await AddTimerAsync(source, "logical");

        var relocation = source.FreezeRelocation();
        Assert.Single(relocation);
        var sourceSnapshot = ZLinkSpotTimerRelocationCodec.Decode(relocation[0]);
        Assert.Equal(typeof(TestTimerHandler), sourceSnapshot.HandlerType);
        Assert.Equal(typeof(TestTimerSpot), sourceSnapshot.SpotType);

        var target = new ZLinkSpotTimerRegistry(static () => false);
        target.RestoreRelocation(
            relocation,
            CancellationToken.None,
            static (_, _, _, _) => ValueTask.FromResult(true),
            static (_, _, _, _, _) => ValueTask.CompletedTask
        );
        var restored = target.FreezeRelocation();
        var targetSnapshot = ZLinkSpotTimerRelocationCodec.Decode(Assert.Single(restored));

        Assert.Equal(sourceSnapshot.Timer.Name, targetSnapshot.Timer.Name);
        Assert.Equal(sourceSnapshot.Timer.Period, targetSnapshot.Timer.Period);
        Assert.Equal(sourceSnapshot.Timer.DeliveryIndex, targetSnapshot.Timer.DeliveryIndex);
        Assert.Equal(
            sourceSnapshot.Timer.LastScheduledIndex,
            targetSnapshot.Timer.LastScheduledIndex
        );

        source.Resume();
        target.Resume();
        await source.DisposeAsync();
        await target.DisposeAsync();
    }

    [Fact]
    public async Task Admission_seal_freeze_preserves_one_pending_tick_without_retry_spin()
    {
        var registry = new ZLinkSpotTimerRegistry(static () => false);
        var firstTick = new TaskCompletionSource<ZLinkTimerTick>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var resumedTick = new TaskCompletionSource<ZLinkTimerTick>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var attempts = 0;
        var failureReports = 0;
        var admissionOpen = 0;
        _ = await registry.AddAsync(
            "admission-seal",
            TimeSpan.FromMilliseconds(1),
            null,
            typeof(TestTimerHandler),
            typeof(TestTimerSpot),
            CancellationToken.None,
            (_, tick, _, _) =>
            {
                var attempt = Interlocked.Increment(ref attempts);
                if (Volatile.Read(ref admissionOpen) == 0)
                {
                    registry.Freeze();
                    firstTick.TrySetResult(tick);
                    return ValueTask.FromResult(false);
                }
                registry.Freeze();
                resumedTick.TrySetResult(tick);
                return ValueTask.FromResult(true);
            },
            (_, _, _, _, _) =>
            {
                Interlocked.Increment(ref failureReports);
                return ValueTask.CompletedTask;
            },
            CancellationToken.None
        );

        var pending = await firstTick.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await Task.Delay(50);
        var frozen = ZLinkSpotTimerRelocationCodec.Decode(
            Assert.Single(registry.FreezeRelocation())
        );

        Assert.Equal(1, Volatile.Read(ref attempts));
        Assert.Equal(0, Volatile.Read(ref failureReports));
        Assert.Equal(pending, frozen.Timer.PendingTick);
        Assert.Equal<ulong>(0, frozen.Timer.DeliveryIndex);

        Volatile.Write(ref admissionOpen, 1);
        registry.Resume();
        var delivered = await resumedTick.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(pending, delivered);
        Assert.Equal(2, Volatile.Read(ref attempts));
        await registry.DisposeAsync();
    }

    [Fact]
    public async Task Admission_sealed_pending_tick_is_restored_once_on_the_target()
    {
        var source = new ZLinkSpotTimerRegistry(static () => false);
        var sourceTick = new TaskCompletionSource<ZLinkTimerTick>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        _ = await source.AddAsync(
            "admission-seal-target",
            TimeSpan.FromMilliseconds(1),
            null,
            typeof(TestTimerHandler),
            typeof(TestTimerSpot),
            CancellationToken.None,
            (_, tick, _, _) =>
            {
                source.Freeze();
                sourceTick.TrySetResult(tick);
                return ValueTask.FromResult(false);
            },
            static (_, _, _, _, _) => ValueTask.CompletedTask,
            CancellationToken.None
        );

        var pending = await sourceTick.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var relocation = source.FreezeRelocation();
        var captured = ZLinkSpotTimerRelocationCodec.Decode(Assert.Single(relocation));
        Assert.Equal(pending, captured.Timer.PendingTick);

        var targetTick = new TaskCompletionSource<ZLinkTimerTick>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var targetDeliveries = 0;
        var targetFailures = 0;
        var target = new ZLinkSpotTimerRegistry(static () => false);
        target.RestoreRelocation(
            relocation,
            CancellationToken.None,
            (_, tick, _, _) =>
            {
                Interlocked.Increment(ref targetDeliveries);
                target.Freeze();
                targetTick.TrySetResult(tick);
                return ValueTask.FromResult(true);
            },
            (_, _, _, _, _) =>
            {
                Interlocked.Increment(ref targetFailures);
                return ValueTask.CompletedTask;
            }
        );

        target.Resume();
        var restored = await targetTick.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(pending, restored);
        await WaitUntilAsync(() =>
            ZLinkSpotTimerRelocationCodec
                .Decode(Assert.Single(target.FreezeRelocation()))
                .Timer.PendingTick
                is null
        );
        Assert.Equal(1, Volatile.Read(ref targetDeliveries));
        Assert.Equal(0, Volatile.Read(ref targetFailures));

        await source.DisposeAsync();
        await target.DisposeAsync();
    }

    // Host relocation §12 (#1877): a SpotWide relocation seal refuses the tick
    // in the Spot serial executor. The tick stays pending (no delivery index
    // advance, no handler failure), travels with the relocation payload and
    // runs once on the target.
    [Fact]
    public async Task Spot_relocation_sealed_tick_stays_pending_and_runs_once_on_the_target()
    {
        using var errorSink = new ZLinkRuntimeErrorSink();
        await using var executor = new ZLinkSpotSerialExecutor(
            null!,
            static () => false,
            CancellationToken.None,
            errorSink,
            executionMode: ZLinkUserSpotExecutionMode.SpotWide
        );
        Assert.NotNull(await executor.TrySealRelocationAsync());

        var source = new ZLinkSpotTimerRegistry(static () => false);
        var sourceRefused = new TaskCompletionSource<ZLinkTimerTick>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var sourceRuns = 0;
        var sourceFailures = 0;
        _ = await source.AddAsync(
            "spot-seal-target",
            TimeSpan.FromMilliseconds(1),
            null,
            typeof(TestTimerHandler),
            typeof(TestTimerSpot),
            CancellationToken.None,
            async (_, tick, runInTurnAsync, ct) =>
            {
                var delivered = false;
                try
                {
                    await executor.ExecuteTimerAsync(
                        "spot-seal-target",
                        async (_, _, executionToken) =>
                            delivered = await runInTurnAsync(
                                    _ =>
                                    {
                                        Interlocked.Increment(ref sourceRuns);
                                        return ValueTask.FromResult(true);
                                    },
                                    executionToken
                                )
                                .ConfigureAwait(false),
                        0,
                        ct
                    );
                }
                finally
                {
                    sourceRefused.TrySetResult(tick);
                }
                return delivered;
            },
            (_, _, _, _, _) =>
            {
                Interlocked.Increment(ref sourceFailures);
                return ValueTask.CompletedTask;
            },
            CancellationToken.None
        );

        var refused = await sourceRefused.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var relocation = source.FreezeRelocation();
        var captured = ZLinkSpotTimerRelocationCodec.Decode(Assert.Single(relocation)).Timer;
        Assert.Equal(refused, captured.PendingTick);
        Assert.Equal(0UL, captured.DeliveryIndex);
        Assert.Equal(0UL, captured.LastScheduledIndex);
        Assert.Equal(0, Volatile.Read(ref sourceRuns));
        Assert.Equal(0, Volatile.Read(ref sourceFailures));

        var targetTick = new TaskCompletionSource<ZLinkTimerTick>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var targetDeliveries = 0;
        var target = new ZLinkSpotTimerRegistry(static () => false);
        target.RestoreRelocation(
            relocation,
            CancellationToken.None,
            (_, tick, _, _) =>
            {
                Interlocked.Increment(ref targetDeliveries);
                target.Freeze();
                targetTick.TrySetResult(tick);
                return ValueTask.FromResult(true);
            },
            static (_, _, _, _, _) => ValueTask.CompletedTask
        );
        target.Resume();
        Assert.Equal(refused, await targetTick.Task.WaitAsync(TimeSpan.FromSeconds(5)));
        await WaitUntilAsync(() =>
            ZLinkSpotTimerRelocationCodec
                .Decode(Assert.Single(target.FreezeRelocation()))
                .Timer.PendingTick
                is null
        );
        Assert.Equal(1, Volatile.Read(ref targetDeliveries));

        await source.DisposeAsync();
        await target.DisposeAsync();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Relocation_target_configure_reattaches_restored_timer_and_keeps_it_frozen(
        bool differentRegistrationSettings
    )
    {
        var source = new ZLinkSpotTimerRegistry(static () => false);
        await AddTimerAsync(source, "configured");
        await AddTimerAsync(source, "dynamic-source-only");
        var relocation = source.FreezeRelocation();

        var deliveries = 0;
        var target = new ZLinkSpotTimerRegistry(static () => false, restorePending: true);
        target.RestoreRelocation(
            relocation,
            typeof(TestTimerSpot),
            CancellationToken.None,
            (_, _, _, _) =>
            {
                Interlocked.Increment(ref deliveries);
                return ValueTask.FromResult(true);
            },
            static (_, _, _, _, _) => ValueTask.CompletedTask
        );

        target.BeginRelocatedInitialization();
        var configured = await target.AddAsync(
            "configured",
            TimeSpan.FromHours(differentRegistrationSettings ? 2 : 1),
            differentRegistrationSettings
                ? new ZLinkTimerOptions { StopOnUnhandledException = true }
                : null,
            typeof(TestTimerHandler),
            typeof(TestTimerSpot),
            CancellationToken.None,
            (_, _, _, _) =>
            {
                Interlocked.Increment(ref deliveries);
                return ValueTask.FromResult(true);
            },
            static (_, _, _, _, _) => ValueTask.CompletedTask,
            CancellationToken.None
        );

        Assert.False(configured.IsDisposed);
        Assert.Equal(0, Volatile.Read(ref deliveries));
        var restored = target
            .FreezeRelocation()
            .Select(static timer => ZLinkSpotTimerRelocationCodec.Decode(timer))
            .ToDictionary(static snapshot => snapshot.Timer.Name);
        var expected = relocation
            .Select(static timer => ZLinkSpotTimerRelocationCodec.Decode(timer))
            .ToDictionary(static snapshot => snapshot.Timer.Name);
        Assert.Equal(expected.Keys.Order(), restored.Keys.Order());
        Assert.Equal(expected["configured"].Timer, restored["configured"].Timer);
        Assert.Equal(expected["dynamic-source-only"].Timer, restored["dynamic-source-only"].Timer);

        target.EndRelocatedInitialization();
        source.Resume();
        target.Resume();
        await source.DisposeAsync();
        await target.DisposeAsync();
    }

    [Fact]
    public async Task Add_timer_racing_registry_dispose_is_either_rejected_or_fully_finalized()
    {
        for (var iteration = 0; iteration < 100; iteration++)
        {
            var registry = new ZLinkSpotTimerRegistry(static () => false);
            var start = new ManualResetEventSlim();
            var add = Task.Run(async () =>
            {
                start.Wait();
                try
                {
                    return await AddTimerAsync(registry, $"race-{iteration}");
                }
                catch (ObjectDisposedException)
                {
                    return null;
                }
            });
            var dispose = Task.Run(async () =>
            {
                start.Wait();
                await registry.DisposeAsync();
            });

            start.Set();
            await Task.WhenAll(add, dispose).WaitAsync(TimeSpan.FromSeconds(5));
            if (await add is { } timer)
                Assert.True(timer.IsDisposed);
            await registry.DisposeAsync();
        }
    }

    [Fact]
    public async Task Relocation_shell_without_a_timer_payload_does_not_reattach_keys()
    {
        await using var registry = new ZLinkSpotTimerRegistry(
            static () => false,
            restorePending: true
        );
        var first = await AddTimerAsync(registry, "local");
        registry.BeginRelocatedInitialization();
        var second = await AddTimerAsync(registry, "local");
        registry.EndRelocatedInitialization();
        Assert.NotSame(first, second);
        // Timer §1: a non-restored key creates a new generation and retires
        // the previous one; it cannot produce two live snapshot entries.
        Assert.True(first.IsDisposed);
        Assert.False(second.IsDisposed);
        Assert.Single(registry.FreezeRelocation());
    }

    private static ValueTask<IZLinkTimer> AddTimerAsync(
        ZLinkSpotTimerRegistry registry,
        string name
    )
    {
        return registry.AddAsync(
            name,
            TimeSpan.FromHours(1),
            null,
            typeof(TestTimerHandler),
            typeof(TestTimerSpot),
            CancellationToken.None,
            static (_, _, _, _) => ValueTask.FromResult(true),
            static (_, _, _, _, _) => ValueTask.CompletedTask,
            CancellationToken.None
        );
    }

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        var timeout = TimeSpan.FromSeconds(5);
        var started = Stopwatch.GetTimestamp();
        while (!condition())
        {
            if (Stopwatch.GetElapsedTime(started) >= timeout)
                throw new TimeoutException("The expected timer state was not reached.");
            await Task.Delay(10);
        }
    }

    private sealed class TestTimerSpot;

    private sealed class TestTimerHandler : IZLinkSpotTimerHandler<TestTimerSpot>
    {
        public ValueTask HandleAsync(
            TestTimerSpot spot,
            ZLinkTimerTick tick,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;
    }
}
