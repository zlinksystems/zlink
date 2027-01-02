package systems.zlink.framework.runtime.configuration;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.locations.ZLinkLocationOptions;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationTimeRules;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;

import java.time.Duration;

final class ZLinkLocationStartupValidationTest {
    private static final Duration NANO = Duration.ofNanos(1);

    /** Location runtime §5: a renewal attempt and its retry end before the lease does. */
    @Test
    void renewalRelationRejectsEqualityAndAcceptsOneNanosecondOfHeadroom() {
        for (long interval : new long[] {2, 4}) {
            var registration = registration();
            var options = registration.locations().options();
            options.setOwnerLeaseRenewInterval(Duration.ofSeconds(interval));
            options.setOwnerLeaseRenewTimeout(Duration.ofSeconds(3));
            var boundaryTtl = Duration.ofSeconds(Math.max(interval, 3) + 3 + 5);
            options.setOwnerLeaseTtl(boundaryTtl);
            assertRejected(registration, "ownerLeaseTtl - ownerLeaseFencingMargin");
            options.setOwnerLeaseTtl(boundaryTtl.minus(NANO));
            assertRejected(registration, "ownerLeaseTtl - ownerLeaseFencingMargin");
            options.setOwnerLeaseTtl(boundaryTtl.plus(NANO));
            assertDoesNotThrow(registration::validate);
        }
    }

    /** Location runtime §6.1: the margin covers the drift of Store time until the release. */
    @Test
    void storeClockDriftRelationAcceptsEqualityAndRejectsOneNanosecondMore() {
        var registration = registration();
        var options = registration.locations().options();
        // 0.0005 * (7995 + 5) + 1 = 5
        var boundary = Duration.ofSeconds(7_995);
        options.setOwnerIsolationTimeout(boundary);
        assertDoesNotThrow(registration::validate);
        options.setOwnerIsolationTimeout(boundary.minus(NANO));
        assertDoesNotThrow(registration::validate);
        options.setOwnerIsolationTimeout(boundary.plus(NANO));
        assertRejected(registration, "0.0005 *");
    }

    @Test
    void storeClockDriftRelationNeedsMoreThanASecondOfMargin() {
        var registration = registration();
        var options = registration.locations().options();
        options.setOwnerLeaseFencingMargin(Duration.ofSeconds(1));
        assertRejected(registration, "0.0005 *");
        options.setOwnerLeaseFencingMargin(Duration.ofMillis(1_031));
        assertDoesNotThrow(registration::validate);
    }

    /** Location runtime §6.1: news of an expired lease arrives before another host may release. */
    @Test
    void expiryNewsRelationRejectsEqualityAndAcceptsOneNanosecondOfHeadroom() {
        var registration = registration();
        var options = registration.locations().options();
        // (10 + 3 + 30) + (5 + 3 + 5) = isolation + 5
        var boundary = Duration.ofSeconds(51);
        options.setOwnerIsolationTimeout(boundary);
        assertRejected(registration, "ownerIsolationTimeout + ownerLeaseFencingMargin.");
        options.setOwnerIsolationTimeout(boundary.minus(NANO));
        assertRejected(registration, "ownerIsolationTimeout + ownerLeaseFencingMargin.");
        options.setOwnerIsolationTimeout(boundary.plus(NANO));
        assertDoesNotThrow(registration::validate);
    }

    @Test
    void isolationTimeoutFollowsTheLeaseTtlUntilItIsSet() {
        var options = new ZLinkLocationOptions();
        assertTrue(options.ownerIsolationTimeout().isEmpty());
        assertEquals(Duration.ofSeconds(60), ZLinkLocationTimeRules.isolationTimeout(options));
        assertEquals(Duration.ofSeconds(35), ZLinkLocationTimeRules.releaseWait(options));

        options.setOwnerLeaseTtl(Duration.ofSeconds(45));
        assertEquals(Duration.ofSeconds(75), ZLinkLocationTimeRules.isolationTimeout(options));
        assertEquals(Duration.ofSeconds(35), ZLinkLocationTimeRules.releaseWait(options));

        options.setOwnerIsolationTimeout(Duration.ofSeconds(100));
        assertEquals(Duration.ofSeconds(100), options.ownerIsolationTimeout().orElseThrow());
        assertEquals(Duration.ofSeconds(100), ZLinkLocationTimeRules.isolationTimeout(options));
        assertEquals(Duration.ofSeconds(60), ZLinkLocationTimeRules.releaseWait(options));
    }

    @Test
    void isolationTimeoutMustBePositive() {
        var options = new ZLinkLocationOptions();
        for (var refused : new Duration[] {Duration.ZERO, Duration.ofNanos(-1)})
            assertThrows(
                    IllegalArgumentException.class,
                    () -> options.setOwnerIsolationTimeout(refused));
        assertTrue(options.ownerIsolationTimeout().isEmpty());
    }

    private static ZLinkFrameworkRegistration registration() {
        var registration = new ZLinkFrameworkRegistration();
        registration.locations().setStoreInstance(new ZLinkInMemoryLocationRepository());
        return registration;
    }

    private static void assertRejected(ZLinkFrameworkRegistration registration, String relation) {
        var failure = assertThrows(ZLinkConfigurationException.class, registration::validate);
        assertTrue(failure.getMessage().contains(relation), failure.getMessage());
    }

    @Test
    void startupRelationAppliesOnlyWhenLocationStoreIsEnabled() {
        ZLinkFrameworkRegistration registration = new ZLinkFrameworkRegistration();
        registration.locations().setStoreInstance(new ZLinkInMemoryLocationRepository());
        assertDoesNotThrow(registration::validate);
        registration.locations().options().setOwnerLeaseTtl(Duration.ofSeconds(1));
        assertThrows(ZLinkConfigurationException.class, registration::validate);
        registration.locations().setStoreInstance(null);
        assertDoesNotThrow(registration::validate);
    }

    @Test
    void startupRelationChecksLargeDurationsWithoutOverflow() {
        ZLinkFrameworkRegistration registration = new ZLinkFrameworkRegistration();
        registration.locations().setStoreInstance(new ZLinkInMemoryLocationRepository());
        var options = registration.locations().options();
        options.setOwnerLeaseRenewInterval(Duration.ofSeconds(Long.MAX_VALUE - 6));
        options.setOwnerLeaseTtl(Duration.ofSeconds(Long.MAX_VALUE));
        assertThrows(ZLinkConfigurationException.class, registration::validate);
        // The renewal relation holds now; the drift of such a long lease does not fit the margin.
        options.setOwnerLeaseRenewInterval(Duration.ofSeconds(Long.MAX_VALUE - 9));
        assertRejected(registration, "0.0005 *");
        options.setOwnerLeaseFencingMargin(Duration.ofSeconds(Long.MAX_VALUE / 1_000));
        options.setOwnerLeaseRenewInterval(Duration.ofSeconds(5));
        options.setOwnerIsolationTimeout(Duration.ofSeconds(Long.MAX_VALUE));
        assertDoesNotThrow(registration::validate);
    }

    @Test
    void locationStoreIsRegisteredExactlyOnce() {
        ZLinkFrameworkRegistration registration = new ZLinkFrameworkRegistration();
        ZLinkInMemoryLocationRepository first = new ZLinkInMemoryLocationRepository();
        registration.setLocationStore(first);
        assertThrows(
                ZLinkConfigurationException.class,
                () -> registration.setLocationStore(new ZLinkInMemoryLocationRepository()));
        assertSame(first, registration.locations().storeInstance());
    }
}
