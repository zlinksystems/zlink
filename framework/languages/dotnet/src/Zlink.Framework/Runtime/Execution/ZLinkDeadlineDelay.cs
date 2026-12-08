namespace Zlink.Framework.Runtime.Execution;

internal static class ZLinkDeadlineDelay
{
    private static readonly TimeSpan MaxTimerDelay = TimeSpan.FromMilliseconds(uint.MaxValue - 1L);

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

        // Task.Delay truncates to whole milliseconds. Round up to preserve the deadline.
        if (remaining > TimeSpan.Zero)
            await Task.Delay(
                    TimeSpan.FromMilliseconds(Math.Ceiling(remaining.TotalMilliseconds)),
                    clock,
                    cancellationToken
                )
                .ConfigureAwait(false);
    }
}
