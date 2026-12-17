package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreReadMissing;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.runtime.internal.execution.ZLinkDrainDeadline;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation.Admission;
import systems.zlink.framework.runtime.spots.ZLinkRelocationSettlementFixture.Fixture;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Host relocation flow §14: a unit still unsettled at the host stop deadline ends with {@code
 * Unavailable} for its Join caller, and after the deadline the Store is not called or retried for
 * it. The deadline timer and the retry timer are driven by hand, so no test step sleeps.
 */
final class ZLinkCanonicalRelocationStopDeadlineTest {
    @Test
    void unitWithHeldStoreReadEndsUnavailableAtTheDeadlineAndNeverCallsTheStoreAgain() {
        var wallClock = new AtomicReference<>(Instant.now());
        var monotonicNow = new AtomicLong();
        Fixture fixture = new Fixture(true, null, wallClock::get);
        fixture.stage();
        fixture.heldReads = new CompletableFuture<>();
        var settlement = settle(fixture);
        int callsAtDeadline = fixture.storeCalls.get();

        long deadline = Duration.ofSeconds(30).toNanos();
        fixture.source.stopAt(
                new ZLinkDrainDeadline(
                        wallClock.get().plusSeconds(30), deadline, monotonicNow::get));
        monotonicNow.set(deadline);
        runDeadlineTimer(fixture);

        assertUnavailable(settlement);
        fixture.heldReads.complete(null);
        assertEquals(callsAtDeadline, fixture.storeCalls.get(), "no Store call after the deadline");
        assertTrue(fixture.management.isEmpty(), "no retry is scheduled after the deadline");
    }

    @Test
    void unsettledUnitEndsUnavailableAtTheDeadlineAndItsQueuedRetryDoesNotCallTheStore() {
        var wallClock = new AtomicReference<>(Instant.now());
        var monotonicNow = new AtomicLong();
        Fixture fixture = new Fixture(true, null, wallClock::get);
        fixture.stage();
        var settlement = settle(fixture);
        assertFalse(settlement.isDone(), "the source still owns the authority");
        int callsAtDeadline = fixture.storeCalls.get();

        long deadline = Duration.ofSeconds(30).toNanos();
        fixture.source.stopAt(
                new ZLinkDrainDeadline(
                        wallClock.get().plusSeconds(30), deadline, monotonicNow::get));
        var timers = new ArrayList<Runnable>();
        fixture.management.drainTo(timers);
        assertEquals(2, timers.size(), "one Store retry and one deadline timer are pending");
        monotonicNow.set(deadline);
        timers.get(1).run();
        assertUnavailable(settlement);
        timers.get(0).run();

        assertEquals(callsAtDeadline, fixture.storeCalls.get(), "no Store call after the deadline");
        assertTrue(fixture.management.isEmpty(), "no retry is scheduled after the deadline");
    }

    @Test
    void failingStoreUnitEndsUnavailableAtTheDeadlineAndItsQueuedRetryDoesNotCallTheStore() {
        var wallClock = new AtomicReference<>(Instant.now());
        var monotonicNow = new AtomicLong();
        Fixture fixture = new Fixture(true, null, wallClock::get);
        fixture.stage();
        fixture.failReads.set(true);
        var settlement = settle(fixture);
        assertFalse(settlement.isDone(), "a failing Store is retried, not terminal");
        int callsAtDeadline = fixture.storeCalls.get();

        long deadline = Duration.ofSeconds(30).toNanos();
        fixture.source.stopAt(
                new ZLinkDrainDeadline(
                        wallClock.get().plusSeconds(30), deadline, monotonicNow::get));
        var timers = new ArrayList<Runnable>();
        fixture.management.drainTo(timers);
        monotonicNow.set(deadline);
        timers.get(1).run();
        assertUnavailable(settlement);
        timers.get(0).run();

        assertEquals(callsAtDeadline, fixture.storeCalls.get(), "no Store call after the deadline");
        assertTrue(fixture.management.isEmpty(), "no retry is scheduled after the deadline");
    }

    @Test
    void unitStartedAfterTheDeadlineEndsUnavailableWithoutAStoreCall() {
        var wallClock = new AtomicReference<>(Instant.now());
        var monotonicNow = new AtomicLong();
        Fixture fixture = new Fixture(true, null, wallClock::get);
        fixture.stage();
        fixture.source.stopAt(new ZLinkDrainDeadline(wallClock.get(), 0, monotonicNow::get));
        int callsAtDeadline = fixture.storeCalls.get();

        assertUnavailable(settle(fixture));

        assertEquals(callsAtDeadline, fixture.storeCalls.get(), "no Store call after the deadline");
        assertTrue(fixture.management.isEmpty(), "no retry is scheduled after the deadline");
    }

    @Test
    void earlyTimerWakeDoesNotNotifyTheJoinCaller() {
        var wallClock = new AtomicReference<>(Instant.now());
        var monotonicNow = new AtomicLong();
        Fixture fixture = new Fixture(true, null, wallClock::get);
        fixture.stage();
        fixture.heldReads = new CompletableFuture<>();
        var notifications = new AtomicInteger();
        var settlement =
                fixture.source
                        .settleAuthority(
                                fixture.targetRid,
                                fixture.request.fence(),
                                wallClock.get().plusSeconds(3600),
                                failure -> notifications.incrementAndGet())
                        .toCompletableFuture();
        long deadline = Duration.ofSeconds(30).toNanos();
        fixture.source.stopAt(
                new ZLinkDrainDeadline(
                        wallClock.get().plusSeconds(30), deadline, monotonicNow::get));

        wallClock.updateAndGet(time -> time.minusSeconds(60));
        monotonicNow.set(deadline - 1);
        runDeadlineTimer(fixture);
        assertFalse(settlement.isDone(), "the timer woke before the Stop deadline");
        assertEquals(0, notifications.get());

        monotonicNow.set(deadline);
        runDeadlineTimer(fixture);
        assertUnavailable(settlement);
        assertEquals(1, notifications.get());
    }

    @Test
    void aRetryPausedBeforeTheProviderDoesNotStartAReadAtTheDeadline() {
        retryAtDeadline(false);
    }

    @Test
    void aRetryAcceptedBeforeTheDeadlineMayEnterTheProviderAtTheDeadline() {
        retryAtDeadline(true);
    }

    private static void retryAtDeadline(boolean acceptedBeforeDeadline) {
        var wallClock = new AtomicReference<>(Instant.now());
        var monotonicNow = new AtomicLong();
        Fixture fixture = new Fixture(true, null, wallClock::get);
        fixture.stage();
        fixture.failReads.set(true);
        var settlement = settle(fixture);
        var retry = fixture.management.remove();
        long deadline = Duration.ofSeconds(30).toNanos();
        fixture.source.stopAt(
                new ZLinkDrainDeadline(
                        wallClock.get().plusSeconds(30), deadline, monotonicNow::get));

        var admissions = new ArrayList<Long>();
        var providerReads = new ArrayList<Long>();
        var lateRead = new CompletableFuture<ZLinkStoreReadResult>();
        var provider =
                (ZLinkLocationStore)
                        Proxy.newProxyInstance(
                                ZLinkLocationStore.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationStore.class},
                                (proxy, method, args) -> {
                                    assertEquals("read", method.getName());
                                    providerReads.add(monotonicNow.get());
                                    return lateRead;
                                });
        var repository = new ZLinkProviderLocationRepository(provider);
        fixture.readAuthority =
                cancellation -> {
                    monotonicNow.set(acceptedBeforeDeadline ? deadline - 1 : deadline);
                    Admission signal =
                            () -> {
                                boolean cancelled = cancellation.isCancellationRequested();
                                if (!cancelled) {
                                    // Suspend the submitter after its admission decision (§14).
                                    admissions.add(monotonicNow.getAndSet(deadline));
                                }
                                return cancelled;
                            };
                    return repository.read(fixture.authorityKey, signal);
                };

        retry.run();

        assertEquals(acceptedBeforeDeadline ? List.of(deadline - 1) : List.of(), admissions);
        assertEquals(acceptedBeforeDeadline ? List.of(deadline) : List.of(), providerReads);
        if (!acceptedBeforeDeadline) assertUnavailable(settlement);
        runDeadlineTimer(fixture);
        assertUnavailable(settlement);
        lateRead.complete(new ZLinkStoreReadMissing(wallClock.get()));
        assertUnavailable(settlement);
        assertEquals(admissions.size(), providerReads.size(), "one call per admission");
        assertTrue(fixture.management.isEmpty(), "no retry after the deadline");
    }

    private static CompletableFuture<?> settle(Fixture fixture) {
        return fixture.source
                .settleAuthority(
                        fixture.targetRid,
                        fixture.request.fence(),
                        Instant.now().plusSeconds(3_600))
                .toCompletableFuture();
    }

    private static void runDeadlineTimer(Fixture fixture) {
        var timers = new ArrayList<Runnable>();
        fixture.management.drainTo(timers);
        assertEquals(1, timers.size(), "only the deadline timer is pending");
        timers.get(0).run();
    }

    private static void assertUnavailable(CompletableFuture<?> settlement) {
        assertTrue(settlement.isDone(), "the Join caller is released at the deadline");
        var failure = assertThrows(ExecutionException.class, settlement::get);
        var cause = assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
        assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, cause.kind());
    }
}
