namespace Zlink.Framework.Runtime.Execution;

/// <summary>
/// Waits for deadlines on a <see cref="TimeProvider"/> clock.
/// </summary>
internal static class ZLinkDeadlineDelay
{
    // The .NET timer reserves uint.MaxValue for an infinite wait.
    private static readonly TimeSpan MaxTimerDelay = TimeSpan.FromMilliseconds(uint.MaxValue - 1L);

    /// <summary>
    /// Waits until <paramref name="deadline"/> (elapsed time of <paramref name="clock"/> since
    /// timestamp 0). Returns at once for a past deadline and rereads the clock after each
    /// maximum-length timer.
    /// </summary>
    internal static async Task WaitAsync(
        TimeSpan deadline,
        TimeProvider clock,
        CancellationToken cancellationToken
    )
    {
        var remaining = deadline - clock.GetElapsedTime(0, clock.GetTimestamp());
        while (remaining > MaxTimerDelay)
        {
            await Task.Delay(MaxTimerDelay, clock, cancellationToken).ConfigureAwait(false);
            remaining = deadline - clock.GetElapsedTime(0, clock.GetTimestamp());
        }

        // Round up so the final timer does not expire a fractional millisecond early.
        if (remaining > TimeSpan.Zero)
        {
            var delay = TimeSpan.FromMilliseconds(Math.Ceiling(remaining.TotalMilliseconds));
            await Task.Delay(delay, clock, cancellationToken).ConfigureAwait(false);
        }
    }

    internal static IDisposable Schedule(
        TimeSpan deadline,
        TimeProvider clock,
        Action onDeadline
    ) => new DeadlineTimer(deadline, clock, onDeadline);

    internal static IDisposable ScheduleCancellation(
        TimeSpan deadline,
        TimeProvider clock,
        CancellationTokenSource source
    ) =>
        Schedule(
            deadline,
            clock,
            () =>
            {
                try
                {
                    source.Cancel();
                }
                catch (ObjectDisposedException)
                {
                    // The operation completed as the timer woke.
                }
            }
        );

    internal sealed class Cancellation : IDisposable
    {
        private readonly CancellationTokenSource _source = new();
        private readonly IDisposable? _timer;

        internal Cancellation(TimeSpan deadline, TimeProvider clock)
        {
            if (deadline <= clock.GetElapsedTime(0, clock.GetTimestamp()))
                _source.Cancel();
            else
                _timer = ScheduleCancellation(deadline, clock, _source);
        }

        internal CancellationToken Token => _source.Token;

        public void Dispose()
        {
            _timer?.Dispose();
            _source.Dispose();
        }
    }

    private sealed class DeadlineTimer : IDisposable
    {
        private readonly object _gate = new();
        private readonly TimeSpan _deadline;
        private readonly TimeProvider _clock;
        private readonly Action _onDeadline;
        private ITimer? _timer;

        internal DeadlineTimer(TimeSpan deadline, TimeProvider clock, Action onDeadline)
        {
            _deadline = deadline;
            _clock = clock;
            _onDeadline = onDeadline;
            using var flow = ExecutionContext.IsFlowSuppressed()
                ? default
                : ExecutionContext.SuppressFlow();
            lock (_gate)
            {
                _timer = clock.CreateTimer(
                    static state => ((DeadlineTimer)state!).Wake(),
                    this,
                    TimerDelay(Remaining()),
                    Timeout.InfiniteTimeSpan
                );
            }
        }

        private TimeSpan Remaining() => _deadline - _clock.GetElapsedTime(0, _clock.GetTimestamp());

        private static TimeSpan TimerDelay(TimeSpan remaining) =>
            TimeSpan.FromMilliseconds(
                Math.Clamp(
                    Math.Ceiling(remaining.TotalMilliseconds),
                    0,
                    MaxTimerDelay.TotalMilliseconds
                )
            );

        private void Wake()
        {
            lock (_gate)
            {
                if (_timer is null)
                    return;
                var remaining = Remaining();
                if (remaining > TimeSpan.Zero)
                {
                    _timer.Change(TimerDelay(remaining), Timeout.InfiniteTimeSpan);
                    return;
                }
                DisposeTimer();
            }
            _onDeadline();
        }

        public void Dispose()
        {
            lock (_gate)
                DisposeTimer();
        }

        private void DisposeTimer()
        {
            _timer?.Dispose();
            _timer = null;
        }
    }
}
