using Zlink.Framework.Runtime.Execution;

namespace Zlink.Framework.Runtime.Spots;

internal readonly record struct ZLinkSpotClosingDeadline(
    DateTimeOffset WallTime,
    TimeSpan MonotonicTime,
    CancellationToken? HostSignal = null
)
{
    internal static ZLinkSpotClosingDeadline FromWallTime(
        DateTimeOffset deadline,
        TimeProvider clock
    ) =>
        new(
            deadline,
            clock.GetElapsedTime(0, clock.GetTimestamp()) + (deadline - clock.GetUtcNow())
        );

    internal static ZLinkSpotClosingDeadline After(TimeSpan timeout, TimeProvider clock) =>
        new(clock.GetUtcNow() + timeout, clock.GetElapsedTime(0, clock.GetTimestamp()) + timeout);

    internal async ValueTask RunAsync(TimeProvider clock, Func<CancellationToken, ValueTask> close)
    {
        using var local = HostSignal is null
            ? new ZLinkDeadlineDelay.Cancellation(MonotonicTime, clock)
            : null;
        var signal = HostSignal ?? local!.Token;
        if (
            !signal.IsCancellationRequested
            && clock.GetElapsedTime(0, clock.GetTimestamp()) >= MonotonicTime
        )
            signal = new CancellationToken(canceled: true);
        await close(signal).ConfigureAwait(false);
    }
}
