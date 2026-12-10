namespace Zlink.Framework.Internal;

internal static class ZLinkStoreRetention
{
    // Check retention alone with zero before I/O. Check the sum after observing
    // authoritative StoreNow and before the first write.
    internal static long Expiry(long now, long milliseconds)
    {
        if (milliseconds > ZLinkLocationStoreLimits.MaximumUnixTimeMilliseconds - now)
            throw new ArgumentException("Store expiry exceeds its range.", "retention");
        return now + milliseconds;
    }

    internal static long ToMilliseconds(TimeSpan retention)
    {
        if (retention <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(retention));

        var ticks = retention.Ticks;
        return ticks / TimeSpan.TicksPerMillisecond
            + (ticks % TimeSpan.TicksPerMillisecond == 0 ? 0 : 1);
    }
}
