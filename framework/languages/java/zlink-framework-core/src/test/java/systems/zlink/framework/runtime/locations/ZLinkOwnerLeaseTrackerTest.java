package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseFound;

import java.lang.reflect.Proxy;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

class ZLinkOwnerLeaseTrackerTest {
    private static final Instant NOW = Instant.parse("2026-07-03T00:00:00Z");

    @Test
    void ownerIdentityIsCheckedForFreshCachedAndWildcardGenerationReads() throws Exception {
        AtomicInteger reads = new AtomicInteger();
        ZLinkLocationRepository store =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                ZLinkOwnerLeaseTrackerTest.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, arguments) -> {
                                    if (!method.getName().equals("readOwnerLease"))
                                        throw new UnsupportedOperationException(method.getName());
                                    reads.incrementAndGet();
                                    return CompletableFuture.completedFuture(
                                            new ZLinkOwnerLeaseFound(
                                                    new ZLinkLocationOwnerToken("actual-owner", 5),
                                                    NOW.plusSeconds(10),
                                                    NOW));
                                });
        ManualTicker ticker = new ManualTicker();
        ZLinkOwnerLeaseTracker tracker =
                new ZLinkOwnerLeaseTracker(store, Duration.ofSeconds(30), ticker::nanos);
        assertNull(
                tracker.remainingAdmissionLifetime("requested-owner", 5)
                        .toCompletableFuture()
                        .get());
        assertNull(
                tracker.remainingAdmissionLifetime("requested-owner", 5)
                        .toCompletableFuture()
                        .get());
        assertFalse(tracker.isOwnerLive("requested-owner").toCompletableFuture().get());
        assertEquals(1, reads.get());
        assertTrue(tracker.isOwnerLive("actual-owner").toCompletableFuture().get());
        assertTrue(
                tracker.remainingAdmissionLifetime("actual-owner", 5)
                                .toCompletableFuture()
                                .get()
                                .compareTo(Duration.ZERO)
                        > 0);
        assertEquals(2, reads.get());
    }

    @Test
    void ownerLivenessUsesStoreTimePlusMonotonicElapsedTime() throws Exception {
        ZLinkInMemoryLocationRepository store =
                new ZLinkInMemoryLocationRepository(Clock.fixed(NOW, ZoneOffset.UTC));
        ManualTicker ticker = new ManualTicker();
        ZLinkOwnerLeaseTracker tracker =
                new ZLinkOwnerLeaseTracker(store, Duration.ofSeconds(30), ticker::nanos);
        store.claimOwnerLease("owner-a", Duration.ofSeconds(10)).toCompletableFuture().get();

        assertTrue(tracker.isOwnerLive("owner-a").toCompletableFuture().get());

        ticker.advance(Duration.ofSeconds(11));

        assertFalse(tracker.isOwnerLive("owner-a").toCompletableFuture().get());
    }

    @Test
    void newlyStartedOwnerIsVisibleBeforePollingIntervalExpires() throws Exception {
        ZLinkInMemoryLocationRepository store =
                new ZLinkInMemoryLocationRepository(Clock.fixed(NOW, ZoneOffset.UTC));
        ManualTicker ticker = new ManualTicker();
        ZLinkOwnerLeaseTracker tracker =
                new ZLinkOwnerLeaseTracker(store, Duration.ofSeconds(30), ticker::nanos);

        assertFalse(tracker.isOwnerLive("owner-new").toCompletableFuture().get());

        store.claimOwnerLease("owner-new", Duration.ofSeconds(30)).toCompletableFuture().get();

        assertTrue(tracker.isOwnerLive("owner-new").toCompletableFuture().get());
    }

    @Test
    void replacedLeaseIsReadAgainBeforePollingIntervalExpires() throws Exception {
        AtomicLong generation = new AtomicLong(1);
        AtomicInteger reads = new AtomicInteger();
        ZLinkLocationRepository store =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                ZLinkOwnerLeaseTrackerTest.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, arguments) -> {
                                    if (!method.getName().equals("readOwnerLease"))
                                        throw new UnsupportedOperationException(method.getName());
                                    reads.incrementAndGet();
                                    return CompletableFuture.completedFuture(
                                            new ZLinkOwnerLeaseFound(
                                                    new ZLinkLocationOwnerToken(
                                                            "owner", generation.get()),
                                                    NOW.plusSeconds(10),
                                                    NOW));
                                });
        ManualTicker ticker = new ManualTicker();
        ZLinkOwnerLeaseTracker tracker =
                new ZLinkOwnerLeaseTracker(store, Duration.ofSeconds(30), ticker::nanos);
        assertTrue(
                tracker.remainingAdmissionLifetime("owner", 1).toCompletableFuture().get() != null);

        generation.set(2);

        assertTrue(
                tracker.remainingAdmissionLifetime("owner", 2).toCompletableFuture().get() != null,
                "an observation of the replaced lease denied the new one");
        assertNull(tracker.remainingAdmissionLifetime("owner", 1).toCompletableFuture().get());
        assertEquals(2, reads.get(), "an ended generation needs no further read");
    }

    @Test
    void newerGenerationReadDoesNotShareStaleInFlightReadAndForwardsCancellation()
            throws Exception {
        var read1Gate = new CompletableFuture<Void>();
        var read1Entered = new CompletableFuture<Void>();
        var readCount = new AtomicInteger();
        var cancel1 = new AtomicBoolean();
        var cancel2 = new AtomicBoolean();
        var seenCancel2 = new AtomicBoolean();
        ZLinkLocationRepository store =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                ZLinkOwnerLeaseTrackerTest.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, arguments) -> {
                                    if (!method.getName().equals("readOwnerLease"))
                                        throw new UnsupportedOperationException(method.getName());
                                    int n = readCount.incrementAndGet();
                                    var cancellation =
                                            (systems.zlink.framework.runtime.internal.locations
                                                            .ZLinkStoreCancellation.Admission)
                                                    arguments[1];
                                    if (n == 1) {
                                        read1Entered.complete(null);
                                        return read1Gate.thenApply(
                                                ignored ->
                                                        new ZLinkOwnerLeaseFound(
                                                                new ZLinkLocationOwnerToken(
                                                                        "owner", 1),
                                                                NOW.plusSeconds(10),
                                                                NOW));
                                    }
                                    cancel2.set(true);
                                    seenCancel2.set(cancellation.isCancellationRequested());
                                    cancel2.set(false);
                                    return CompletableFuture.completedFuture(
                                            new ZLinkOwnerLeaseFound(
                                                    new ZLinkLocationOwnerToken("owner", 2),
                                                    NOW.plusSeconds(40),
                                                    NOW));
                                });
        ManualTicker ticker = new ManualTicker();
        ZLinkOwnerLeaseTracker tracker =
                new ZLinkOwnerLeaseTracker(store, Duration.ofSeconds(30), ticker::nanos);

        var first =
                tracker.remainingAdmissionLifetime("owner", 1, cancel1::get).toCompletableFuture();
        read1Entered.get(5, TimeUnit.SECONDS);

        var second =
                tracker.remainingAdmissionLifetime("owner", 2, cancel2::get).toCompletableFuture();
        var secondRemaining = second.get(5, TimeUnit.SECONDS);
        assertEquals(2, readCount.get(), "caller must start its own lease read");
        assertTrue(secondRemaining != null && secondRemaining.compareTo(Duration.ZERO) > 0);
        assertTrue(seenCancel2.get(), "caller cancellation must be passed to Store read");

        // Earlier-started gen 1 finishes after gen 2: must not overwrite gen 2 in observed.
        read1Gate.complete(null);
        assertTrue(first.get(5, TimeUnit.SECONDS) != null);
        assertTrue(tracker.hasObservedLiveLease("owner", 2));
        assertFalse(tracker.hasObservedLiveLease("owner", 1));
    }

    @Test
    void earlierStartedReadDoesNotResurrectMissingOrRegressExpiry() throws Exception {
        var read1Gate =
                new java.util.concurrent.atomic.AtomicReference<>(new CompletableFuture<Void>());
        var read1Entered =
                new java.util.concurrent.atomic.AtomicReference<>(new CompletableFuture<Void>());
        var readCount = new AtomicInteger();
        var missingMode = new AtomicBoolean();
        ZLinkLocationRepository store =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                ZLinkOwnerLeaseTrackerTest.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, arguments) -> {
                                    if (!method.getName().equals("readOwnerLease"))
                                        throw new UnsupportedOperationException(method.getName());
                                    int n = readCount.incrementAndGet();
                                    if (n == 1) {
                                        var gate = read1Gate.get();
                                        read1Entered.get().complete(null);
                                        return gate.thenApply(
                                                ignored ->
                                                        new ZLinkOwnerLeaseFound(
                                                                new ZLinkLocationOwnerToken(
                                                                        "owner", 1),
                                                                NOW.plusSeconds(10),
                                                                NOW));
                                    }
                                    return CompletableFuture.completedFuture(
                                            missingMode.get()
                                                    ? new systems.zlink.framework.runtime.internal
                                                            .locations.ZLinkOwnerLeaseMissing()
                                                    : new ZLinkOwnerLeaseFound(
                                                            new ZLinkLocationOwnerToken("owner", 1),
                                                            NOW.plusSeconds(40),
                                                            NOW));
                                });
        ManualTicker ticker = new ManualTicker();
        ZLinkOwnerLeaseTracker tracker =
                new ZLinkOwnerLeaseTracker(store, Duration.ofSeconds(30), ticker::nanos);

        // Read 1 (T+10) starts before Read 2 (T+40); Read 2 finishes first.
        var r1 = tracker.remainingAdmissionLifetime("owner", 1).toCompletableFuture();
        read1Entered.get().get(5, TimeUnit.SECONDS);
        var r2 = tracker.remainingAdmissionLifetime("owner", 1).toCompletableFuture();
        assertEquals(Duration.ofSeconds(40), r2.get(5, TimeUnit.SECONDS));

        read1Gate.get().complete(null);
        assertEquals(Duration.ofSeconds(10), r1.get(5, TimeUnit.SECONDS));
        assertEquals(
                NOW.plusSeconds(40),
                tracker.leaseAdmission("owner", 1).toCompletableFuture().get().leaseExpiresAt());

        // Now test Missing winning over an earlier-started Found.
        readCount.set(0);
        missingMode.set(true);
        read1Gate.set(new CompletableFuture<>());
        read1Entered.set(new CompletableFuture<>());
        ticker.advance(Duration.ofSeconds(31));

        var m1 = tracker.remainingAdmissionLifetime("owner", 1).toCompletableFuture();
        read1Entered.get().get(5, TimeUnit.SECONDS);
        var m2 = tracker.remainingAdmissionLifetime("owner", 1).toCompletableFuture();
        assertNull(m2.get(5, TimeUnit.SECONDS));

        read1Gate.get().complete(null);
        m1.get(5, TimeUnit.SECONDS);
        assertFalse(tracker.hasObservedLiveLease("owner", 1));
    }

    private static final class ManualTicker {
        private final AtomicLong nanos = new AtomicLong();

        long nanos() {
            return nanos.get();
        }

        void advance(Duration duration) {
            nanos.addAndGet(duration.toNanos());
        }
    }
}
