namespace Zlink.Framework.Runtime.Locations;

// A target can commit just after cutover. Bound repeated Store reads when it takes longer.
internal struct ZLinkSourceSettlementInterval(TimeSpan pollingInterval)
{
    private readonly long _limit = Math.Min(
        pollingInterval.Ticks,
        TimeSpan.FromMilliseconds(250).Ticks
    );
    private long _previousTicks;

    internal void Reset() => _previousTicks = 0;

    internal TimeSpan Next()
    {
        var ticks = _previousTicks == 0 ? TimeSpan.FromMilliseconds(10).Ticks : _previousTicks * 2;
        _previousTicks = Math.Min(ticks, _limit);
        return TimeSpan.FromTicks(_previousTicks);
    }
}
