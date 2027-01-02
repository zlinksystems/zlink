using System.Diagnostics;

namespace Zlink.Framework.UnitTests;

internal sealed class ControllableTimeProvider : TimeProvider
{
    private readonly object _gate = new();
    private readonly HashSet<ControlledTimer> _timers = [];
    private DateTimeOffset _utcNow;
    private long _timestamp;
    private Action? _afterNextTimestampRead;
    private Action? _beforeNextTimerRegistration;

    internal ControllableTimeProvider(DateTimeOffset? initialUtcNow = null) =>
        _utcNow = initialUtcNow ?? new DateTimeOffset(2026, 7, 2, 0, 0, 0, TimeSpan.Zero);

    public override DateTimeOffset GetUtcNow()
    {
        lock (_gate)
            return _utcNow;
    }

    internal Action? TimestampRead { get; set; }
    internal Action? AfterTimestampRead { get; set; }
    internal Action? TimerChanging { get; set; }
    internal Action? TimerDisposed { get; set; }

    public override long GetTimestamp()
    {
        TimestampRead?.Invoke();
        var timestamp = Volatile.Read(ref _timestamp);
        Interlocked.Exchange(ref _afterNextTimestampRead, null)?.Invoke();
        AfterTimestampRead?.Invoke();
        return timestamp;
    }

    internal void AdvanceMonotonicAfterNextTimestampRead(TimeSpan delta) =>
        Volatile.Write(ref _afterNextTimestampRead, () => AdvanceMonotonic(delta));

    internal void AdvanceMonotonicBeforeNextTimerRegistration(TimeSpan delta) =>
        Volatile.Write(ref _beforeNextTimerRegistration, () => AdvanceMonotonic(delta));

    public override long TimestampFrequency => TimeSpan.TicksPerSecond;

    internal int ActiveTimerCount
    {
        get
        {
            lock (_gate)
                return _timers.Count;
        }
    }

    internal bool IsRegistered(ITimer timer)
    {
        lock (_gate)
            return timer is ControlledTimer controlled && _timers.Contains(controlled);
    }

    internal int ArmedTimerCount(TimeSpan delay)
    {
        lock (_gate)
            return _timers.Count(timer => timer.IsDueAt(_timestamp + delay.Ticks));
    }

    internal bool HasTimerDueIn(TimeSpan delay) => FindTimerDueIn(delay) is not null;

    internal ITimer? FindTimerDueIn(TimeSpan delay, ITimer? excludedTimer = null)
    {
        lock (_gate)
            return _timers.FirstOrDefault(timer =>
                !ReferenceEquals(timer, excludedTimer) && timer.IsDueAt(_timestamp + delay.Ticks)
            );
    }

    internal bool IsActive(ITimer timer)
    {
        lock (_gate)
            return timer is ControlledTimer controlled && _timers.Contains(controlled);
    }

    internal bool IsTimerDueIn(ITimer timer, TimeSpan delay)
    {
        lock (_gate)
            return timer is ControlledTimer controlled
                && _timers.Contains(controlled)
                && controlled.IsDueAt(_timestamp + delay.Ticks);
    }

    private event Action<TimeSpan>? TimerCreated;

    internal Task WaitForNextTimerAsync(
        TimeSpan dueTime,
        int occurrences = 1,
        Action? beforeNextOccurrence = null
    )
    {
        var created = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        void OnTimerCreated(TimeSpan scheduledDueTime)
        {
            if (scheduledDueTime != dueTime)
                return;
            if (Interlocked.Decrement(ref occurrences) > 0)
            {
                beforeNextOccurrence?.Invoke();
                return;
            }
            TimerCreated -= OnTimerCreated;
            created.TrySetResult();
        }
        TimerCreated += OnTimerCreated;
        return created.Task;
    }

    public override ITimer CreateTimer(
        TimerCallback callback,
        object? state,
        TimeSpan dueTime,
        TimeSpan period
    )
    {
        Interlocked.Exchange(ref _beforeNextTimerRegistration, null)?.Invoke();
        var timer = new ControlledTimer(this, callback, state);
        lock (_gate)
        {
            _timers.Add(timer);
            timer.ChangeCore(_timestamp, dueTime, period);
        }
        TimerCreated?.Invoke(dueTime);
        return timer;
    }

    internal void AdjustUtc(TimeSpan delta)
    {
        lock (_gate)
            _utcNow = _utcNow.Add(delta);
    }

    internal void Advance(TimeSpan delta) => Advance(delta, advanceUtc: true);

    internal async Task RunWithRealTimeAdvanceAsync(
        Func<Task> action,
        TimeSpan? tickInterval = null
    )
    {
        ArgumentNullException.ThrowIfNull(action);
        var interval = tickInterval ?? TimeSpan.FromMilliseconds(25);
        if (interval <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(tickInterval));

        var task = action();
        if (task.IsCompleted)
        {
            await task.ConfigureAwait(false);
            return;
        }

        var lastTimestamp = Stopwatch.GetTimestamp();
        using var cancelAdvance = new CancellationTokenSource();
        var advanceTask = Task.Run(async () =>
        {
            using var timer = new PeriodicTimer(interval);
            try
            {
                while (await timer.WaitForNextTickAsync(cancelAdvance.Token).ConfigureAwait(false))
                {
                    var now = Stopwatch.GetTimestamp();
                    var elapsed = Stopwatch.GetElapsedTime(lastTimestamp, now);
                    lastTimestamp = now;
                    if (elapsed > TimeSpan.Zero)
                        Advance(elapsed);
                }
            }
            catch (OperationCanceledException) when (cancelAdvance.IsCancellationRequested) { }
        });

        try
        {
            await task.ConfigureAwait(false);
        }
        finally
        {
            cancelAdvance.Cancel();
            await advanceTask.ConfigureAwait(false);
        }
    }

    internal static Task RunWithRealTimeAdvanceIfControllableAsync(
        TimeProvider? timeProvider,
        Func<Task> action,
        TimeSpan? tickInterval = null
    ) =>
        timeProvider is ControllableTimeProvider controllable
            ? controllable.RunWithRealTimeAdvanceAsync(action, tickInterval)
            : action();

    internal IAsyncDisposable DisposeWithRealTimeAdvance(
        IAsyncDisposable resource,
        TimeSpan? tickInterval = null
    )
    {
        ArgumentNullException.ThrowIfNull(resource);
        return new RealTimeAdvanceAsyncDisposable(this, resource, tickInterval);
    }

    private sealed class RealTimeAdvanceAsyncDisposable(
        ControllableTimeProvider clock,
        IAsyncDisposable resource,
        TimeSpan? tickInterval
    ) : IAsyncDisposable
    {
        public ValueTask DisposeAsync() =>
            new(
                clock.RunWithRealTimeAdvanceAsync(
                    () => resource.DisposeAsync().AsTask(),
                    tickInterval
                )
            );
    }

    internal void AdvanceMonotonic(TimeSpan delta) => Advance(delta, advanceUtc: false);

    internal void AdvanceMonotonicWithoutTimers(TimeSpan delta)
    {
        if (delta < TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(delta));
        lock (_gate)
            _timestamp = checked(_timestamp + delta.Ticks);
    }

    internal async Task AdvanceMonotonicAndFireTimerAsync(TimeSpan delta, TimeSpan dueTime)
    {
        ControlledTimer? timer;
        Task updated;
        lock (_gate)
        {
            timer = _timers.SingleOrDefault(item => item.IsDueAt(_timestamp + dueTime.Ticks));
            updated = timer?.WaitForUpdateAsync() ?? Task.CompletedTask;
        }
        AdvanceMonotonicWithoutTimers(delta);
        if (timer is not null)
        {
            (TimerCallback Callback, object? State) callback;
            lock (_gate)
                Assert.True(timer.TryTakeDue(_timestamp, out callback));
            callback.Callback(callback.State);
        }
        await updated;
    }

    private void Advance(TimeSpan delta, bool advanceUtc)
    {
        if (delta < TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(delta));
        List<(TimerCallback Callback, object? State)> due = [];
        lock (_gate)
        {
            if (advanceUtc)
                _utcNow = _utcNow.Add(delta);
            _timestamp = checked(_timestamp + delta.Ticks);
            foreach (var timer in _timers)
                if (timer.TryTakeDue(_timestamp, out var callback))
                    due.Add(callback);
        }
        foreach (var callback in due)
            callback.Callback(callback.State);
    }

    private sealed class ControlledTimer(
        ControllableTimeProvider owner,
        TimerCallback callback,
        object? state
    ) : ITimer
    {
        private long? _dueAt;
        private TimeSpan _period;
        private bool _disposed;
        private TaskCompletionSource? _updated;

        internal bool IsDueAt(long timestamp) => !_disposed && _dueAt == timestamp;

        internal Task WaitForUpdateAsync() =>
            (_updated ??= new(TaskCreationOptions.RunContinuationsAsynchronously)).Task;

        private void CompleteUpdate()
        {
            _updated?.TrySetResult();
            _updated = null;
        }

        public bool Change(TimeSpan dueTime, TimeSpan period)
        {
            owner.TimerChanging?.Invoke();
            lock (owner._gate)
            {
                if (_disposed)
                    return false;
                ChangeCore(owner._timestamp, dueTime, period);
                CompleteUpdate();
                return true;
            }
        }

        internal void ChangeCore(long now, TimeSpan dueTime, TimeSpan period)
        {
            _period = period;
            _dueAt = dueTime == Timeout.InfiniteTimeSpan ? null : checked(now + dueTime.Ticks);
        }

        internal bool TryTakeDue(long now, out (TimerCallback Callback, object? State) due)
        {
            if (_disposed || _dueAt is not { } dueAt || dueAt > now)
            {
                due = default;
                return false;
            }
            _dueAt =
                _period > TimeSpan.Zero && _period != Timeout.InfiniteTimeSpan
                    ? checked(now + _period.Ticks)
                    : null;
            due = (callback, state);
            return true;
        }

        public void Dispose()
        {
            lock (owner._gate)
            {
                if (_disposed)
                    return;
                _disposed = true;
                _dueAt = null;
                owner._timers.Remove(this);
                owner.TimerDisposed?.Invoke();
                CompleteUpdate();
            }
        }

        public ValueTask DisposeAsync()
        {
            Dispose();
            return ValueTask.CompletedTask;
        }
    }
}
