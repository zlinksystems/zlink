package systems.zlink.framework.runtime.internal.service;

import java.time.Duration;

/** Framework timing defaults defined by the service runtime contract. */
public final class ZLinkServiceRuntimeRules {
    // 02-session-actor-binding.ko.md:508–510
    public static final Duration BOUND_SESSION_REPLACEMENT_CLOSE_DELAY = Duration.ofMillis(100);

    // 01-location-runtime.ko.md §7. Actor and User Spot creation terminal retention.
    public static final Duration CREATION_TERMINAL_RETENTION = Duration.ofMinutes(5);

    // 01-location-runtime.ko.md:724–727
    public static final Duration OWNER_LEASE_RENEW_INTERVAL = Duration.ofSeconds(5);
    public static final Duration OWNER_LEASE_TTL = Duration.ofSeconds(30);
    public static final Duration OWNER_LEASE_RENEW_TIMEOUT = Duration.ofSeconds(3);
    public static final Duration OWNER_LEASE_FENCING_MARGIN = Duration.ofSeconds(5);
    // The default owner isolation timeout is the lease TTL plus this.
    public static final Duration OWNER_ISOLATION_BEYOND_LEASE_TTL = Duration.ofSeconds(30);

    private ZLinkServiceRuntimeRules() {}
}
