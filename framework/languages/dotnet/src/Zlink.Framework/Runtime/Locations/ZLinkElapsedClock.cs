namespace Zlink.Framework.Runtime.Locations;

/// <summary>
/// Reads the two local clocks that measure elapsed time across a host suspend. The monotonic
/// clock of Linux and macOS does not advance while the host is suspended, so Location runtime
/// §5.1 uses the larger of the monotonic and the wall-clock elapsed time.
/// </summary>
internal sealed class ZLinkElapsedClock(TimeProvider time)
{
    private readonly long _origin = time.GetTimestamp();

    internal ZLinkElapsedPoint Now =>
        new(time.GetElapsedTime(_origin), new TimeSpan(time.GetUtcNow().UtcTicks));

    internal TimeSpan ToElapsedSinceZero(ZLinkElapsedPoint point) =>
        time.GetElapsedTime(0, _origin) + point.Monotonic;
}

/// <summary>
/// One reading of both clocks. Points of different <see cref="ZLinkElapsedClock"/> instances
/// cannot be compared.
/// </summary>
internal readonly record struct ZLinkElapsedPoint(TimeSpan Monotonic, TimeSpan Wall)
{
    /// <summary>The larger elapsed time of the two clocks, never negative.</summary>
    internal TimeSpan Until(ZLinkElapsedPoint later)
    {
        var elapsed = Max(later.Monotonic - Monotonic, later.Wall - Wall);
        return Max(elapsed, TimeSpan.Zero);
    }

    /// <summary>True once either clock has reached the point.</summary>
    internal bool HasReached(ZLinkElapsedPoint due) =>
        Monotonic >= due.Monotonic || Wall >= due.Wall;

    /// <summary>
    /// <see cref="HasReached"/> turns true here once <see cref="Until"/> is at least
    /// <paramref name="elapsed"/>.
    /// </summary>
    internal ZLinkElapsedPoint Plus(TimeSpan elapsed) => new(Monotonic + elapsed, Wall + elapsed);

    /// <summary>The earlier time of each clock.</summary>
    internal ZLinkElapsedPoint EarlierOf(ZLinkElapsedPoint other) =>
        new(Min(Monotonic, other.Monotonic), Min(Wall, other.Wall));

    /// <summary>True if a caller that sleeps until the other point would sleep past this one.</summary>
    internal bool IsBefore(ZLinkElapsedPoint other) =>
        Monotonic < other.Monotonic || Wall < other.Wall;

    private static TimeSpan Max(TimeSpan left, TimeSpan right) => left >= right ? left : right;

    private static TimeSpan Min(TimeSpan left, TimeSpan right) => left <= right ? left : right;
}
