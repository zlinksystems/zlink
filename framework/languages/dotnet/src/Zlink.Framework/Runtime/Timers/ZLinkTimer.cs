using System.Runtime.ExceptionServices;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Execution;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;

namespace Zlink.Framework.Runtime.Timers;

internal sealed record ZLinkTimerLogicalSnapshot(
    string Name,
    TimeSpan Period,
    ZLinkTimerOptions Options,
    DateTimeOffset StartedAt,
    ulong DeliveryIndex,
    ulong LastScheduledIndex,
    DateTimeOffset? NextScheduledAt,
    ZLinkTimerTick? PendingTick
);

internal delegate ValueTask<bool> ZLinkTimerTurn(
    Func<CancellationToken, ValueTask<bool>> invokeAsync,
    CancellationToken cancellationToken
);

internal sealed class ZLinkTimer : IZLinkTimer
{
    private readonly ZLinkTimerOptions _options;
    private readonly Func<
        ZLinkTimerTick,
        ZLinkTimerTurn,
        CancellationToken,
        ValueTask<bool>
    > _dispatchAsync;
    private readonly Func<
        ZLinkTimerTick,
        Exception,
        bool,
        CancellationToken,
        ValueTask
    > _reportFailureAsync;
    private readonly Func<IDisposable>? _enterTickScope;
    private readonly ZLinkStateLane _lane = new();
    private readonly ZLinkTimerScheduler _scheduler;
    private readonly string _name;
    private readonly TimeSpan _period;
    private readonly CancellationTokenSource _stopSource;
    private DateTimeOffset _startedAt;
    private TimeSpan _startedElapsed;
    private ulong _deliveryIndex;
    private ulong _lastScheduledIndex;
    private DateTimeOffset? _nextScheduledAt;
    private ZLinkTimerTick? _pendingTick;
    private TaskCompletionSource? _resume;
    private PendingDispatch? _activeDispatch;
    private readonly TaskCompletionSource _finalization = NewResumeSource();
    private long _scheduleVersion;
    private int _disposed;

    public ZLinkTimer(
        string name,
        TimeSpan period,
        ZLinkTimerOptions options,
        CancellationToken spotStopToken,
        Func<ZLinkTimerTick, CancellationToken, ValueTask> onTickAsync,
        Func<
            ZLinkTimerTick,
            Exception,
            bool,
            CancellationToken,
            ValueTask
        > onUnhandledExceptionAsync,
        Func<IDisposable>? enterTickScope = null,
        ZLinkTimerScheduler? scheduler = null
    )
        : this(
            new ZLinkTimerLogicalSnapshot(
                name,
                period,
                options,
                DateTimeOffset.UtcNow,
                0,
                0,
                null,
                null
            ),
            spotStopToken,
            async (tick, _, cancellationToken) =>
            {
                await onTickAsync(tick, cancellationToken).ConfigureAwait(false);
                return true;
            },
            onUnhandledExceptionAsync,
            enterTickScope,
            false,
            scheduler
        ) { }

    internal ZLinkTimer(
        ZLinkTimerLogicalSnapshot snapshot,
        CancellationToken spotStopToken,
        Func<ZLinkTimerTick, ZLinkTimerTurn, CancellationToken, ValueTask<bool>> dispatchAsync,
        Func<
            ZLinkTimerTick,
            Exception,
            bool,
            CancellationToken,
            ValueTask
        > onUnhandledExceptionAsync,
        Func<IDisposable>? enterTickScope = null,
        bool startFrozen = false,
        ZLinkTimerScheduler? scheduler = null
    )
    {
        ArgumentNullException.ThrowIfNull(snapshot);
        _scheduler = scheduler ?? throw new ArgumentNullException(nameof(scheduler));
        _name = snapshot.Name;
        _period = snapshot.Period;
        _options = snapshot.Options;
        _dispatchAsync = dispatchAsync;
        _reportFailureAsync = onUnhandledExceptionAsync;
        _enterTickScope = enterTickScope;
        _startedAt = snapshot.StartedAt;
        _startedElapsed =
            _scheduler.Elapsed - (_scheduler.TimeProvider.GetUtcNow() - snapshot.StartedAt);
        _deliveryIndex = snapshot.DeliveryIndex;
        _lastScheduledIndex = snapshot.LastScheduledIndex;
        _nextScheduledAt = snapshot.NextScheduledAt;
        _pendingTick = snapshot.PendingTick;
        if (startFrozen)
            _resume = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _stopSource = CancellationTokenSource.CreateLinkedTokenSource(spotStopToken);
        SchedulerSchedule? schedule = null;
        var startDispatch = false;
        if (!startFrozen && _pendingTick is null)
            schedule = PrepareScheduleOnLane(_nextScheduledAt ?? ComputeNextScheduledAtOnLane());
        else if (!startFrozen && _pendingTick is not null)
        {
            _activeDispatch = new PendingDispatch();
            startDispatch = true;
        }
        _scheduler.Register(this);
        PublishSchedule(schedule);
        if (startDispatch)
            StartPendingDispatch();
    }

    public bool IsDisposed => Volatile.Read(ref _disposed) != 0;

    internal ZLinkTimerLogicalSnapshot Freeze() =>
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                ObjectDisposedException.ThrowIf(IsDisposedOnLane, this);
                _resume ??= NewResumeSource();
                return SnapshotOnLane();
            })
        );

    internal ZLinkTimerLogicalSnapshot Snapshot() => AwaitStateLane(_lane.RunAsync(SnapshotOnLane));

    internal Task WaitForFrozenDispatchAsync() =>
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (_resume is null)
                    throw new InvalidOperationException(
                        "A logical timer dispatch can be drained only while frozen."
                    );
                return _activeDispatch?.Task ?? Task.CompletedTask;
            })
        );

    internal async ValueTask NotifyDueAsync(long version)
    {
        var startDispatch = await _lane
            .RunAsync(() =>
            {
                if (IsDisposedOnLane || _scheduleVersion != version || _resume is not null)
                    return false;

                _nextScheduledAt = null;
                _pendingTick ??= CreateNextTickOnLane(_scheduler.TimeProvider.GetUtcNow());
                if (_activeDispatch is null)
                {
                    _activeDispatch = new PendingDispatch();
                    return true;
                }
                return false;
            })
            .ConfigureAwait(false);

        if (startDispatch)
            StartPendingDispatch();
    }

    internal void Resume()
    {
        var resumeState = AwaitStateLane(_lane.RunAsync(PrepareResumeOnLane));
        resumeState.resume?.TrySetResult();
        PublishSchedule(resumeState.schedule);
        if (resumeState.startDispatch)
            StartPendingDispatch();
    }

    private (
        TaskCompletionSource? resume,
        SchedulerSchedule? schedule,
        bool startDispatch
    ) PrepareResumeOnLane()
    {
        var resume = _resume;
        _resume = null;
        SchedulerSchedule? schedule = null;
        var startDispatch = false;
        if (resume is not null && !IsDisposedOnLane)
        {
            if (_pendingTick is not null)
            {
                if (_activeDispatch is null)
                {
                    _activeDispatch = new PendingDispatch();
                    startDispatch = true;
                }
            }
            else
            {
                schedule = PrepareScheduleOnLane(
                    _nextScheduledAt ?? ComputeNextScheduledAtOnLane()
                );
            }
        }
        return (resume, schedule, startDispatch);
    }

    public ValueTask CancelAsync()
    {
        if (!IsDisposed)
            _ = BeginCancellationAsync();
        return new ValueTask(_finalization.Task);
    }

    public ValueTask DisposeAsync() => CancelAsync();

    private static TaskCompletionSource NewResumeSource() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private bool IsDisposedOnLane => IsDisposed;

    private ZLinkTimerLogicalSnapshot SnapshotOnLane()
    {
        return new ZLinkTimerLogicalSnapshot(
            _name,
            _period,
            _options,
            _startedAt,
            _deliveryIndex,
            _lastScheduledIndex,
            _nextScheduledAt,
            _pendingTick
        );
    }

    internal async ValueTask BeginCancellationAsync()
    {
        try
        {
            StartFinalization(
                await _lane.RunAsync(TryBeginCancellationOnLane).ConfigureAwait(false)
            );
        }
        catch (Exception exception)
        {
            _finalization.TrySetException(exception);
        }
    }

    private bool TryBeginCancellationOnLane()
    {
        if (IsDisposedOnLane)
            return false;

        Volatile.Write(ref _disposed, 1);
        return true;
    }

    private void StartFinalization(bool start)
    {
        // Start cancellation before returning, outside the state lane: a
        // queued worker could run after the active callback unregisters.
        if (start)
            _ = ZLinkRuntimeTaskRunner.WithoutExecutionContextFlow(CompleteFinalizationAsync);
    }

    private async Task CompleteFinalizationAsync()
    {
        try
        {
            await FinalizeAsync().ConfigureAwait(false);
            _finalization.TrySetResult();
        }
        catch (Exception exception)
        {
            _finalization.TrySetException(exception);
        }
    }

    private async Task FinalizeAsync()
    {
        List<Exception>? failures = null;
        try
        {
            _stopSource.Cancel();
        }
        catch (Exception exception)
        {
            (failures ??= []).Add(exception);
        }

        try
        {
            await _scheduler.UnregisterAsync(this).ConfigureAwait(false);
            var resumeState = await _lane.RunAsync(PrepareResumeOnLane).ConfigureAwait(false);
            resumeState.resume?.TrySetResult();
        }
        catch (Exception exception)
        {
            (failures ??= []).Add(exception);
        }

        try
        {
            var activeDispatch = await _lane
                .RunAsync(() => _activeDispatch?.Task)
                .ConfigureAwait(false);
            if (activeDispatch is not null)
                await activeDispatch.ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            (failures ??= []).Add(exception);
        }

        try
        {
            _stopSource.Dispose();
        }
        catch (Exception exception)
        {
            (failures ??= []).Add(exception);
        }

        if (failures is [var failure])
            ExceptionDispatchInfo.Capture(failure).Throw();
        if (failures is { Count: > 1 })
            throw new AggregateException(failures);
    }

    private void StartPendingDispatch()
    {
        using (ExecutionContext.SuppressFlow())
            _ = Task.Run(DispatchPendingAsync);
    }

    private async Task DispatchPendingAsync()
    {
        var prepared = await _lane
            .RunAsync(() =>
            {
                var dispatch = _activeDispatch;
                if (dispatch is null)
                    return (Dispatch: (PendingDispatch?)null, Tick: default(ZLinkTimerTick?));
                if (IsDisposedOnLane || _resume is not null || _pendingTick is not { } pending)
                {
                    _activeDispatch = null;
                    dispatch.Complete();
                    return (Dispatch: (PendingDispatch?)null, Tick: default(ZLinkTimerTick?));
                }
                return (Dispatch: dispatch, Tick: (ZLinkTimerTick?)pending);
            })
            .ConfigureAwait(false);
        if (prepared.Dispatch is null || prepared.Tick is not { } tick)
            return;

        var stopToken = _stopSource.Token;
        await RunTickAsync(
                prepared.Dispatch,
                tick,
                DispatchAsync,
                stopToken,
                stopToken,
                inTurn: false
            )
            .ConfigureAwait(false);

        async ValueTask<bool> DispatchAsync(CancellationToken ct)
        {
            using var tickScope = _enterTickScope?.Invoke();
            return await _dispatchAsync(tick, RunInTurnAsync, ct).ConfigureAwait(false);
        }

        ValueTask<bool> RunInTurnAsync(
            Func<CancellationToken, ValueTask<bool>> invokeAsync,
            CancellationToken executionToken
        ) =>
            RunTickAsync(
                prepared.Dispatch,
                tick,
                invokeAsync,
                stopToken,
                executionToken,
                inTurn: true
            );
    }

    private async ValueTask<bool> RunTickAsync(
        PendingDispatch dispatch,
        ZLinkTimerTick tick,
        Func<CancellationToken, ValueTask<bool>> invokeAsync,
        CancellationToken stopToken,
        CancellationToken executionToken,
        bool inTurn
    )
    {
        // Cancellation can end the admission wait while the item is still queued.
        // The queue callback and the dispatch caller race only to own completion.
        if (inTurn && !dispatch.TryOwnCompletion())
            return false;

        var delivered = false;
        Exception? handlerFailure = null;
        try
        {
            if (!stopToken.IsCancellationRequested)
                delivered = await invokeAsync(executionToken).ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            handlerFailure = exception;
        }

        if (!inTurn && !dispatch.TryOwnCompletion())
            return delivered;

        var reportFailure =
            handlerFailure is not null
            && (
                handlerFailure is not OperationCanceledException
                || (!stopToken.IsCancellationRequested && !executionToken.IsCancellationRequested)
            );
        var stopOnFailure = reportFailure && _options.StopOnUnhandledException;
        delivered |= reportFailure;
        try
        {
            var (schedule, terminal, startFinalization) = await _lane
                .RunAsync(() => CompleteDispatchOnLane(dispatch, tick, delivered, stopOnFailure))
                .ConfigureAwait(false);
            // Finalization can drain this signal without waiting for the Spot item.
            dispatch.Complete();
            StartFinalization(startFinalization);
            PublishSchedule(schedule);
            if (inTurn && terminal is not null)
                await terminal.ConfigureAwait(false);
        }
        catch (Exception exception) when (inTurn && handlerFailure is not null)
        {
            throw new AggregateException(handlerFailure, exception);
        }
        finally
        {
            if (reportFailure)
            {
                try
                {
                    // Observers run after the dispatch signal, so a timer
                    // failure observer can cancel this generation.
                    await _reportFailureAsync(
                            tick,
                            handlerFailure!,
                            stopOnFailure,
                            CancellationToken.None
                        )
                        .ConfigureAwait(false);
                }
                catch (Exception reportFailureError)
                {
                    ZLinkFrameworkDebugLog.UnhandledCallbackFailure(reportFailureError);
                }
            }
        }

        // The queue still delivers the original handler failure. The timer's
        // cancellation result contains cleanup failures from its own terminal.
        if (inTurn && handlerFailure is not null)
            ExceptionDispatchInfo.Capture(handlerFailure).Throw();
        return delivered;
    }

    private (
        SchedulerSchedule? Schedule,
        Task? Terminal,
        bool StartFinalization
    ) CompleteDispatchOnLane(
        PendingDispatch dispatch,
        ZLinkTimerTick tick,
        bool delivered,
        bool stopOnFailure
    )
    {
        var startFinalization = stopOnFailure && TryBeginCancellationOnLane();
        SchedulerSchedule? nextSchedule = null;
        if (_pendingTick == tick)
        {
            if (delivered)
            {
                _deliveryIndex = tick.DeliveryIndex;
                _lastScheduledIndex = tick.ScheduledIndex;
                _pendingTick = null;
            }

            if (!IsDisposedOnLane && _resume is null)
            {
                var due = delivered
                    ? ComputeNextScheduledAtOnLane()
                    : _startedAt + (_scheduler.Elapsed - _startedElapsed) + _period;
                nextSchedule = PrepareScheduleOnLane(due);
            }
        }

        if (ReferenceEquals(_activeDispatch, dispatch))
            _activeDispatch = null;
        return (nextSchedule, IsDisposedOnLane ? _finalization.Task : null, startFinalization);
    }

    private SchedulerSchedule PrepareScheduleOnLane(DateTimeOffset dueAt)
    {
        var version = checked(++_scheduleVersion);
        _nextScheduledAt = dueAt;
        return new SchedulerSchedule(_startedElapsed + (dueAt - _startedAt), version);
    }

    private void PublishSchedule(SchedulerSchedule? schedule)
    {
        if (schedule is { } value)
            _scheduler.Schedule(this, value.DueAt, value.Version);
    }

    private DateTimeOffset ComputeNextScheduledAtOnLane()
    {
        if (_options.OverrunPolicy == ZLinkTimerOverrunPolicy.DelayNextTick)
            return _startedAt + (_scheduler.Elapsed - _startedElapsed) + _period;

        return AddPeriods(_startedAt, _lastScheduledIndex + 1, _period);
    }

    private ZLinkTimerTick CreateNextTickOnLane(DateTimeOffset startedAt)
    {
        ulong scheduledIndex;
        if (_options.OverrunPolicy == ZLinkTimerOverrunPolicy.DelayNextTick)
        {
            scheduledIndex = _lastScheduledIndex + 1;
        }
        else
        {
            var elapsedTicks = Math.Max(0, (_scheduler.Elapsed - _startedElapsed).Ticks);
            var dueIndex = Math.Max(
                _lastScheduledIndex + 1,
                (ulong)Math.Max(1, elapsedTicks / _period.Ticks)
            );
            scheduledIndex = SelectScheduledIndex(_options, _lastScheduledIndex, dueIndex);
        }

        var deliveryIndex = _deliveryIndex + 1;
        var scheduledAt = AddPeriods(_startedAt, scheduledIndex, _period);
        var scheduledElapsed = scheduledAt - _startedAt;
        var startedElapsed = _scheduler.Elapsed - _startedElapsed;
        return new ZLinkTimerTick(
            _name,
            deliveryIndex,
            scheduledIndex,
            _period,
            scheduledAt,
            startedAt,
            scheduledElapsed,
            startedElapsed,
            startedElapsed - scheduledElapsed,
            scheduledIndex - _lastScheduledIndex - 1
        );
    }

    private static ulong SelectScheduledIndex(
        ZLinkTimerOptions options,
        ulong lastScheduledIndex,
        ulong dueScheduledIndex
    )
    {
        if (options.OverrunPolicy == ZLinkTimerOverrunPolicy.SkipLateTicks)
            return dueScheduledIndex;

        var availableTicks = dueScheduledIndex - lastScheduledIndex;
        var maxCatchUpTicks = (ulong)options.MaxCatchUpTicks;
        if (availableTicks > maxCatchUpTicks)
            return dueScheduledIndex - maxCatchUpTicks + 1;
        return lastScheduledIndex + 1;
    }

    private static DateTimeOffset AddPeriods(DateTimeOffset startedAt, ulong index, TimeSpan period)
    {
        var ticks = Math.Min(
            DateTimeOffset.MaxValue.Ticks - startedAt.Ticks,
            index * (double)period.Ticks
        );
        return startedAt.AddTicks((long)ticks);
    }

    private sealed class PendingDispatch : TaskCompletionSource
    {
        private int _completionOwned;

        public PendingDispatch()
            : base(TaskCreationOptions.RunContinuationsAsynchronously) { }

        internal bool TryOwnCompletion() => Interlocked.Exchange(ref _completionOwned, 1) == 0;

        internal void Complete() => TrySetResult();
    }

    private readonly record struct SchedulerSchedule(TimeSpan DueAt, long Version);
}
