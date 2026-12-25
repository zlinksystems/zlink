using Zlink.Framework.Runtime.Service;

namespace Zlink.Framework.Runtime.Locations;

/// <summary>
/// The times that follow from the owner lease settings and the relations between those settings
/// (Location runtime §5 and §6.1).
/// </summary>
internal static class ZLinkLocationTimeRules
{
    private static readonly TimeSpan DefaultIsolationBeyondLeaseTtl = TimeSpan.FromSeconds(30);

    // How far Store time may run ahead of real time: 0.0005 * time + 1 second.
    private const int StoreClockDriftDivisor = 2_000;
    private static readonly TimeSpan StoreClockStep = TimeSpan.FromSeconds(1);

    internal static readonly TimeSpan DefaultReleaseWait = ReleaseWait(new ZLinkLocationOptions());

    internal static TimeSpan IsolationTimeout(ZLinkLocationOptions options) =>
        options.OwnerIsolationTimeout ?? options.OwnerLeaseTtl + DefaultIsolationBeyondLeaseTtl;

    /// <summary>How long another host waits after it first sees an owner lease invalid.</summary>
    internal static TimeSpan ReleaseWait(ZLinkLocationOptions options) =>
        (
            options.OwnerIsolationTimeout is { } isolation
                ? isolation - options.OwnerLeaseTtl
                : DefaultIsolationBeyondLeaseTtl
        ) + options.OwnerLeaseFencingMargin;

    internal static void Validate(ZLinkLocationOptions options)
    {
        if (
            options.OwnerLeaseRenewInterval <= TimeSpan.Zero
            || options.OwnerLeaseTtl <= TimeSpan.Zero
            || options.OwnerLeaseFencingMargin <= TimeSpan.Zero
            || options.OwnerLeaseRenewTimeout <= TimeSpan.Zero
            || options.OwnerIsolationTimeout <= TimeSpan.Zero
        )
            throw new ZLinkConfigurationException(
                "Owner lease renewal, TTL, fencing margin, renewal timeout, and isolation timeout "
                    + "must all be greater than zero."
            );

        // Int128 keeps every accepted TimeSpan exact.
        Int128 interval = options.OwnerLeaseRenewInterval.Ticks;
        Int128 renewTimeout = options.OwnerLeaseRenewTimeout.Ticks;
        Int128 ttl = options.OwnerLeaseTtl.Ticks;
        Int128 margin = options.OwnerLeaseFencingMargin.Ticks;
        var isolation = options.OwnerIsolationTimeout is { } configured
            ? configured.Ticks
            : ttl + DefaultIsolationBeyondLeaseTtl.Ticks;
        var released = isolation + margin;

        if (Int128.Max(interval, renewTimeout) + renewTimeout >= ttl - margin)
            throw new ZLinkConfigurationException(
                "max(OwnerLeaseRenewInterval, OwnerLeaseRenewTimeout) + OwnerLeaseRenewTimeout must be "
                    + "less than OwnerLeaseTtl - OwnerLeaseFencingMargin."
            );
        if (released > (margin - StoreClockStep.Ticks) * StoreClockDriftDivisor)
            throw new ZLinkConfigurationException(
                "0.0005 * (OwnerIsolationTimeout + OwnerLeaseFencingMargin) + 1 second must be "
                    + "less than or equal to OwnerLeaseFencingMargin."
            );
        var expiryKnown = ZLinkExecutionRight.UnresolvedRenewalWindow.Ticks + renewTimeout + ttl;
        var newsArrives = interval + renewTimeout + ZLinkServiceLiveness.ProbeInterval.Ticks;
        if (expiryKnown + newsArrives >= released)
            throw new ZLinkConfigurationException(
                "(10 seconds + OwnerLeaseRenewTimeout + OwnerLeaseTtl) + (OwnerLeaseRenewInterval + "
                    + "OwnerLeaseRenewTimeout + 5 seconds) must be less than "
                    + "OwnerIsolationTimeout + OwnerLeaseFencingMargin."
            );
    }
}
