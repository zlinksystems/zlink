package systems.zlink.framework.locations;

import systems.zlink.framework.runtime.internal.locations.*;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRuntimeRules;

import java.time.Duration;
import java.util.Optional;

public final class ZLinkLocationOptions {
    private static final Duration ROUTE_CACHE_FORWARDING_SAFETY_MARGIN = Duration.ofSeconds(5);
    private Duration ownerLeaseRenewInterval = ZLinkServiceRuntimeRules.OWNER_LEASE_RENEW_INTERVAL;
    private Duration ownerLeaseTtl = ZLinkServiceRuntimeRules.OWNER_LEASE_TTL;
    private Duration ownerIsolationTimeout;
    private Duration pollingInterval = Duration.ofSeconds(1);
    private Duration storeFailureGrace = Duration.ofSeconds(30);
    private Duration ownerLeaseFencingMargin = ZLinkServiceRuntimeRules.OWNER_LEASE_FENCING_MARGIN;
    private Duration ownerLeaseRenewTimeout = ZLinkServiceRuntimeRules.OWNER_LEASE_RENEW_TIMEOUT;
    private Duration routeCacheMaxAge = Duration.ofSeconds(15);
    private Duration messageFollowDuration = Duration.ofSeconds(30);
    private Duration sessionRelocationSealTimeout = Duration.ofMillis(3_000);
    private long relocationPayloadChunkLimitBytes = 262_144L;
    private long relocationInFlightPayloadBudgetBytes = 16_777_216L;
    private long relocationNodeInFlightPayloadBudgetBytes = 0L;
    private Duration relocationCutoverWaitTimeout = Duration.ofMillis(1_000);
    private int maxActiveOutboundRelocations = 64;
    private int maxActiveInboundRelocations = 64;
    private int maxConcurrentRelocationCaptures = 8;
    private int maxConcurrentRelocationRestores = 8;
    private long maxRelocationPayloadInFlightBytes = 256L * 1024 * 1024;

    public Duration ownerLeaseRenewInterval() {
        return ownerLeaseRenewInterval;
    }

    public void setOwnerLeaseRenewInterval(Duration value) {
        ownerLeaseRenewInterval = requirePositive(value, "ownerLeaseRenewInterval");
    }

    public Duration ownerLeaseTtl() {
        return ownerLeaseTtl;
    }

    public void setOwnerLeaseTtl(Duration ownerLeaseTtl) {
        this.ownerLeaseTtl = requirePositive(ownerLeaseTtl, "ownerLeaseTtl");
    }

    /**
     * How long a host that reaches neither the Location Store nor another host keeps taking new
     * work. When not set, it is {@link #ownerLeaseTtl()} plus 30 seconds.
     */
    public Optional<Duration> ownerIsolationTimeout() {
        return Optional.ofNullable(ownerIsolationTimeout);
    }

    public void setOwnerIsolationTimeout(Duration value) {
        ownerIsolationTimeout = requirePositive(value, "ownerIsolationTimeout");
    }

    public Duration pollingInterval() {
        return pollingInterval;
    }

    public void setPollingInterval(Duration pollingInterval) {
        this.pollingInterval = requirePositive(pollingInterval, "pollingInterval");
    }

    public Duration storeFailureGrace() {
        return storeFailureGrace;
    }

    public void setStoreFailureGrace(Duration storeFailureGrace) {
        this.storeFailureGrace = requirePositive(storeFailureGrace, "storeFailureGrace");
    }

    public Duration ownerLeaseFencingMargin() {
        return ownerLeaseFencingMargin;
    }

    public void setOwnerLeaseFencingMargin(Duration value) {
        ownerLeaseFencingMargin = requirePositive(value, "ownerLeaseFencingMargin");
    }

    public Duration ownerLeaseRenewTimeout() {
        return ownerLeaseRenewTimeout;
    }

    public void setOwnerLeaseRenewTimeout(Duration ownerLeaseRenewTimeout) {
        this.ownerLeaseRenewTimeout =
                requirePositive(ownerLeaseRenewTimeout, "ownerLeaseRenewTimeout");
    }

    public Duration routeCacheMaxAge() {
        return routeCacheMaxAge;
    }

    public void setRouteCacheMaxAge(Duration routeCacheMaxAge) {
        Duration candidate = requireNonNegative(routeCacheMaxAge, "routeCacheMaxAge");
        validateRouteLifetimeRelationship(candidate, messageFollowDuration);
        this.routeCacheMaxAge = candidate;
    }

    public Duration messageFollowDuration() {
        return messageFollowDuration;
    }

    public void setMessageFollowDuration(Duration messageFollowDuration) {
        Duration candidate = requireNonNegative(messageFollowDuration, "messageFollowDuration");
        validateRouteLifetimeRelationship(routeCacheMaxAge, candidate);
        this.messageFollowDuration = candidate;
    }

    public Duration sessionRelocationSealTimeout() {
        return sessionRelocationSealTimeout;
    }

    public void setSessionRelocationSealTimeout(Duration value) {
        sessionRelocationSealTimeout =
                requirePositiveWholeMilliseconds(value, "sessionRelocationSealTimeout");
    }

    public long relocationPayloadChunkLimitBytes() {
        return relocationPayloadChunkLimitBytes;
    }

    public void setRelocationPayloadChunkLimitBytes(long value) {
        relocationPayloadChunkLimitBytes =
                requirePositive(value, "relocationPayloadChunkLimitBytes");
    }

    public long relocationInFlightPayloadBudgetBytes() {
        return relocationInFlightPayloadBudgetBytes;
    }

    public void setRelocationInFlightPayloadBudgetBytes(long value) {
        relocationInFlightPayloadBudgetBytes =
                requireNonNegative(value, "relocationInFlightPayloadBudgetBytes");
    }

    public long relocationNodeInFlightPayloadBudgetBytes() {
        return relocationNodeInFlightPayloadBudgetBytes;
    }

    public void setRelocationNodeInFlightPayloadBudgetBytes(long value) {
        relocationNodeInFlightPayloadBudgetBytes =
                requireNonNegative(value, "relocationNodeInFlightPayloadBudgetBytes");
    }

    public Duration relocationCutoverWaitTimeout() {
        return relocationCutoverWaitTimeout;
    }

    public void setRelocationCutoverWaitTimeout(Duration value) {
        relocationCutoverWaitTimeout =
                requirePositiveWholeMilliseconds(value, "relocationCutoverWaitTimeout");
    }

    public int maxActiveOutboundRelocations() {
        return maxActiveOutboundRelocations;
    }

    public void setMaxActiveOutboundRelocations(int value) {
        maxActiveOutboundRelocations = requirePositive(value, "maxActiveOutboundRelocations");
    }

    public int maxActiveInboundRelocations() {
        return maxActiveInboundRelocations;
    }

    public void setMaxActiveInboundRelocations(int value) {
        maxActiveInboundRelocations = requirePositive(value, "maxActiveInboundRelocations");
    }

    public int maxConcurrentRelocationCaptures() {
        return maxConcurrentRelocationCaptures;
    }

    public void setMaxConcurrentRelocationCaptures(int value) {
        maxConcurrentRelocationCaptures = requirePositive(value, "maxConcurrentRelocationCaptures");
    }

    public int maxConcurrentRelocationRestores() {
        return maxConcurrentRelocationRestores;
    }

    public void setMaxConcurrentRelocationRestores(int value) {
        maxConcurrentRelocationRestores = requirePositive(value, "maxConcurrentRelocationRestores");
    }

    public long maxRelocationPayloadInFlightBytes() {
        return maxRelocationPayloadInFlightBytes;
    }

    public void setMaxRelocationPayloadInFlightBytes(long value) {
        if (value <= 0) {
            throw new IllegalArgumentException(
                    "maxRelocationPayloadInFlightBytes must be positive.");
        }
        maxRelocationPayloadInFlightBytes = value;
    }

    private static Duration requirePositive(Duration value, String name) {
        if (value == null || value.isZero() || value.isNegative()) {
            throw new IllegalArgumentException(name + " must be positive.");
        }
        return value;
    }

    private static Duration requirePositiveWholeMilliseconds(Duration value, String name) {
        if (value == null || value.isZero() || value.isNegative()) {
            throw new IllegalArgumentException(name + " must be positive.");
        }
        final long milliseconds;
        try {
            milliseconds = value.toMillis();
        } catch (ArithmeticException overflow) {
            throw new IllegalArgumentException(
                    name + " must be representable in milliseconds.", overflow);
        }
        if (milliseconds <= 0 || !Duration.ofMillis(milliseconds).equals(value)) {
            throw new IllegalArgumentException(
                    name + " must be representable as positive whole milliseconds.");
        }
        return value;
    }

    private static int requirePositive(int value, String name) {
        if (value <= 0) {
            throw new IllegalArgumentException(name + " must be positive.");
        }
        return value;
    }

    private static long requirePositive(long value, String name) {
        if (value <= 0) {
            throw new IllegalArgumentException(name + " must be positive.");
        }
        return value;
    }

    private static long requireNonNegative(long value, String name) {
        if (value < 0) {
            throw new IllegalArgumentException(name + " must be greater than or equal to zero.");
        }
        return value;
    }

    private static Duration requireNonNegative(Duration value, String name) {
        if (value == null || value.isNegative()) {
            throw new IllegalArgumentException(name + " must be greater than or equal to zero.");
        }
        return value;
    }

    private static void validateRouteLifetimeRelationship(
            Duration routeCacheMaxAge, Duration messageFollowDuration) {
        if (!routeCacheMaxAge.isZero()
                && !messageFollowDuration.isZero()
                && routeCacheMaxAge.compareTo(
                                messageFollowDuration.minus(ROUTE_CACHE_FORWARDING_SAFETY_MARGIN))
                        > 0) {
            throw new IllegalArgumentException(
                    "routeCacheMaxAge must be at least five seconds shorter than "
                            + "messageFollowDuration when both values are enabled.");
        }
    }
}
