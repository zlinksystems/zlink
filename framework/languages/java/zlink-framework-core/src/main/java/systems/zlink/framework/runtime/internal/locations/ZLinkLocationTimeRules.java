/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.internal.locations;

import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.locations.ZLinkLocationOptions;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceLivenessRegistry;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRuntimeRules;

import java.math.BigInteger;
import java.time.Duration;

/**
 * The times that follow from the owner lease settings and the relations between those settings
 * (Location runtime §5 and §6.1).
 */
public final class ZLinkLocationTimeRules {
    // etcd provider §4.1: how far Store time may run ahead of real time, as 0.0005 * time + 1 s.
    private static final BigInteger STORE_CLOCK_DRIFT_DIVISOR = BigInteger.valueOf(2_000);
    private static final Duration STORE_CLOCK_STEP = Duration.ofSeconds(1);

    private ZLinkLocationTimeRules() {}

    /** How long a host that reaches neither the Store nor another object host keeps running. */
    public static Duration isolationTimeout(ZLinkLocationOptions options) {
        return options.ownerIsolationTimeout()
                .orElseGet(
                        () ->
                                options.ownerLeaseTtl()
                                        .plus(
                                                ZLinkServiceRuntimeRules
                                                        .OWNER_ISOLATION_BEYOND_LEASE_TTL));
    }

    /** How long another host waits after it first sees an owner lease invalid. */
    public static Duration releaseWait(ZLinkLocationOptions options) {
        return isolationTimeout(options)
                .plus(options.ownerLeaseFencingMargin())
                .minus(options.ownerLeaseTtl());
    }

    /** Compares exact nanoseconds, so no accepted setting can overflow or round to a pass. */
    public static void validate(ZLinkLocationOptions options) {
        var interval = nanos(options.ownerLeaseRenewInterval());
        var renewTimeout = nanos(options.ownerLeaseRenewTimeout());
        var ttl = nanos(options.ownerLeaseTtl());
        var margin = nanos(options.ownerLeaseFencingMargin());
        var isolation =
                options.ownerIsolationTimeout()
                        .map(ZLinkLocationTimeRules::nanos)
                        .orElseGet(
                                () ->
                                        ttl.add(
                                                nanos(
                                                        ZLinkServiceRuntimeRules
                                                                .OWNER_ISOLATION_BEYOND_LEASE_TTL)));
        var released = isolation.add(margin);

        if (interval.max(renewTimeout).add(renewTimeout).compareTo(ttl.subtract(margin)) >= 0)
            throw new ZLinkConfigurationException(
                    "max(ownerLeaseRenewInterval, ownerLeaseRenewTimeout) + "
                            + "ownerLeaseRenewTimeout must be shorter than "
                            + "ownerLeaseTtl - ownerLeaseFencingMargin.");
        // 0.0005 * released + step <= margin, without the fraction.
        if (released.compareTo(
                        margin.subtract(nanos(STORE_CLOCK_STEP))
                                .multiply(STORE_CLOCK_DRIFT_DIVISOR))
                > 0)
            throw new ZLinkConfigurationException(
                    "0.0005 * (ownerIsolationTimeout + ownerLeaseFencingMargin) + 1 second must not "
                            + "be longer than ownerLeaseFencingMargin.");
        var expiryKnown =
                nanos(ZLinkExecutionRight.UNRESOLVED_RENEWAL_WINDOW).add(renewTimeout).add(ttl);
        var newsArrives =
                interval.add(renewTimeout)
                        .add(nanos(ZLinkServiceLivenessRegistry.DEFAULT_PROBE_INTERVAL));
        if (expiryKnown.add(newsArrives).compareTo(released) >= 0)
            throw new ZLinkConfigurationException(
                    "(10 seconds + ownerLeaseRenewTimeout + ownerLeaseTtl) + "
                            + "(ownerLeaseRenewInterval + ownerLeaseRenewTimeout + 5 seconds) must "
                            + "be shorter than ownerIsolationTimeout + ownerLeaseFencingMargin.");
    }

    private static BigInteger nanos(Duration value) {
        return BigInteger.valueOf(value.getSeconds())
                .multiply(BigInteger.valueOf(1_000_000_000L))
                .add(BigInteger.valueOf(value.getNano()));
    }
}
