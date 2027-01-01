namespace Zlink.Framework.Locations.Etcd.Tests;

internal sealed class ManualClock : TimeProvider
{
    private readonly object gate = new();
    private readonly List<TimerEntry> timers = [];
    private readonly DateTimeOffset origin = DateTimeOffset.UtcNow;
    private long timestamp;

    public override DateTimeOffset GetUtcNow()
    {
        lock (gate)
            return origin.AddTicks(timestamp);
    }

    private long advanceAfterNextRead;
    private TaskCompletionSource? changed;
    internal TimeSpan Delay { get; private set; }
    public override long TimestampFrequency => TimeSpan.TicksPerSecond;

    public override long GetTimestamp()
    {
        lock (gate)
        {
            var current = timestamp;
            if (advanceAfterNextRead != 0)
            {
                timestamp += advanceAfterNextRead;
                advanceAfterNextRead = 0;
            }
            return current;
        }
    }

    internal void AdvanceAfterNextTimestampRead(int milliseconds)
    {
        lock (gate)
            advanceAfterNextRead = TimeSpan.FromMilliseconds(milliseconds).Ticks;
    }

    public override ITimer CreateTimer(
        TimerCallback action,
        object? state,
        TimeSpan dueTime,
        TimeSpan period
    )
    {
        var entry = new TimerEntry(this, action, state);
        lock (gate)
        {
            timers.Add(entry);
            entry.ChangeCore(timestamp, dueTime, period);
        }
        return entry;
    }

    internal async Task WaitForTimerDueInAsync(TimeSpan delay, CancellationToken token)
    {
        while (true)
        {
            Task wait;
            lock (gate)
            {
                var target = timestamp + delay.Ticks;
                if (timers.Any(timer => timer.IsDueAt(target)))
                    return;
                changed ??= new(TaskCreationOptions.RunContinuationsAsynchronously);
                wait = changed.Task;
            }
            await wait.WaitAsync(token);
        }
    }

    internal void Advance(int milliseconds)
    {
        List<(TimerCallback Callback, object? State)> due = [];
        lock (gate)
        {
            timestamp += TimeSpan.FromMilliseconds(milliseconds).Ticks;
            foreach (var timer in timers)
                if (timer.TryTakeDue(timestamp, out var item))
                    due.Add(item);
        }
        foreach (var item in due)
            item.Callback(item.State);
    }

    private void SignalChanged()
    {
        changed?.TrySetResult();
        changed = null;
    }

    private sealed class TimerEntry(ManualClock owner, TimerCallback callback, object? state)
        : ITimer
    {
        private long? dueAt;
        private TimeSpan period;
        private bool disposed;

        internal bool IsDueAt(long target) => !disposed && dueAt == target;

        public bool Change(TimeSpan dueTime, TimeSpan period)
        {
            lock (owner.gate)
            {
                if (disposed)
                    return false;
                ChangeCore(owner.timestamp, dueTime, period);
                return true;
            }
        }

        internal void ChangeCore(long now, TimeSpan dueTime, TimeSpan timerPeriod)
        {
            period = timerPeriod;
            if (dueTime == Timeout.InfiniteTimeSpan)
            {
                dueAt = null;
                return;
            }
            owner.Delay = dueTime;
            dueAt = now + dueTime.Ticks;
            owner.SignalChanged();
        }

        internal bool TryTakeDue(long now, out (TimerCallback Callback, object? State) item)
        {
            if (disposed || dueAt is not { } target || target > now)
            {
                item = default;
                return false;
            }
            dueAt =
                period > TimeSpan.Zero && period != Timeout.InfiniteTimeSpan
                    ? now + period.Ticks
                    : null;
            item = (callback, state);
            return true;
        }

        public void Dispose()
        {
            lock (owner.gate)
            {
                if (disposed)
                    return;
                disposed = true;
                dueAt = null;
                owner.timers.Remove(this);
            }
        }

        public ValueTask DisposeAsync()
        {
            Dispose();
            return ValueTask.CompletedTask;
        }
    }
}
