package systems.zlink.framework.runtime.internal.service;

import java.time.Duration;

/** Runtime values from the generated service-wire rules. */
public final class ZLinkServiceRuntimeRules {
    public static final Duration BOUND_SESSION_REPLACEMENT_CLOSE_DELAY = Duration.ofMillis(
            number("callback-terminal-then-fixed-100ms-delay-then-framework-close", 2));
    public static final Duration ACTOR_CREATION_TERMINAL_RETENTION = Duration.ofMillis(
            number("actor-create-terminal-operation-integrity", 3));

    private static final String OWNER_LEASE_TIMING = "owner-lease-timing-integrity";
    public static final Duration OWNER_LEASE_RENEW_INTERVAL =
            Duration.ofMillis(number(OWNER_LEASE_TIMING, 1));
    public static final Duration OWNER_LEASE_TTL =
            Duration.ofMillis(number(OWNER_LEASE_TIMING, 2));
    public static final Duration OWNER_LEASE_RENEW_TIMEOUT =
            Duration.ofMillis(number(OWNER_LEASE_TIMING, 3));
    public static final Duration OWNER_LEASE_FENCING_MARGIN =
            Duration.ofMillis(number(OWNER_LEASE_TIMING, 4));

    private ZLinkServiceRuntimeRules() {}

    private static long number(String name, int index) {
        return (Long) ServiceWireValidator.RUNTIME_RULES.stream()
                .filter(rule -> rule.name().equals(name))
                .findFirst()
                .orElseThrow(() -> new IllegalStateException("Missing service-wire rule " + name))
                .tuple()
                .get(index);
    }
}
