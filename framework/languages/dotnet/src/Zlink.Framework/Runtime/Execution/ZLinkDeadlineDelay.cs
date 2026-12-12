namespace Zlink.Framework.Runtime.Execution;

/// <summary>
/// The single owner of waiting for an absolute deadline on a <see cref="TimeProvider"/> clock.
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
}
