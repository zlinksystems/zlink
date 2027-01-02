package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseReadResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseReleaseResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseRenewResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.testing.ZLinkLocationStoreTestAdapter;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

class ZLinkOwnerAdmissionListenerFencingTest {

    @Test
    void ownerAdmissionListenerFiresFalseAfterAStallWhileStoreRenewHangsAndRecovers()
            throws Exception {
        AtomicLong now = new AtomicLong(1_000L);
        Clock fixedClock = Clock.fixed(Instant.EPOCH, ZoneOffset.UTC);
        ZLinkInMemoryLocationRepository backing = new ZLinkInMemoryLocationRepository(fixedClock);
        CompletableFuture<ZLinkOwnerLeaseRenewResult> hungRenew = new CompletableFuture<>();
        AtomicReference<CompletionStage<ZLinkOwnerLeaseRenewResult>> renewOverride =
                new AtomicReference<>(null);
        ZLinkLocationRepository store =
                new ZLinkLocationStoreTestAdapter() {
                    @Override
                    public CompletionStage<ZLinkOwnerLeaseClaimResult> claimOwnerLease(
                            String owner, Duration ttl) {
                        return backing.claimOwnerLease(owner, ttl);
                    }

                    @Override
                    public CompletionStage<ZLinkOwnerLeaseReadResult> readOwnerLease(String owner) {
                        return backing.readOwnerLease(owner);
                    }

                    @Override
                    public CompletionStage<ZLinkOwnerLeaseRenewResult> renewOwnerLease(
                            ZLinkLocationOwnerToken token, Duration ttl) {
                        CompletionStage<ZLinkOwnerLeaseRenewResult> override = renewOverride.get();
                        return override != null ? override : backing.renewOwnerLease(token, ttl);
                    }

                    @Override
                    public CompletionStage<Long> removeAllByOwner(ZLinkLocationOwnerToken token) {
                        return backing.removeAllByOwner(token);
                    }

                    @Override
                    public CompletionStage<ZLinkOwnerLeaseReleaseResult> releaseOwnerLease(
                            ZLinkLocationOwnerToken token) {
                        return backing.releaseOwnerLease(token);
                    }
                };

        ZLinkLocationRuntime runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(store),
                        "fencing-listener-owner",
                        Duration.ofSeconds(30),
                        ZLinkTimerAdmissionTestRuntime.RENEW_INTERVAL,
                        ZLinkTimerAdmissionTestRuntime.RENEW_TIMEOUT,
                        now::get,
                        new ZLinkLocationFirstHeartbeatTest.RecordingScheduler());
        BlockingQueue<Boolean> transitions = new LinkedBlockingQueue<>();
        AtomicBoolean ranOnRuntimeStateLane = new AtomicBoolean(false);
        try (runtime;
                AutoCloseable subscription =
                        runtime.addOwnerAdmissionListener(
                                open -> {
                                    if (ZLinkStateLane.current() == runtime.stateLane) {
                                        ranOnRuntimeStateLane.set(true);
                                    }
                                    transitions.add(open);
                                })) {
            // Initial state before start() is closed (false), delivered atomically on subscribe.
            assertEquals(Boolean.FALSE, transitions.poll(5, TimeUnit.SECONDS));
            runtime.start(RoutingId.from("server-node")).toCompletableFuture().join();
            assertEquals(Boolean.TRUE, transitions.poll(5, TimeUnit.SECONDS));
            assertTrue(runtime.isOwnerAdmissionOpen());

            // Start a renewal that never completes in the Store.
            renewOverride.set(hungRenew);
            CompletionStage<Boolean> inFlightRenew = runtime.renewOwnerLeaseOnce();
            assertFalse(inFlightRenew.toCompletableFuture().isDone());

            // No other renewal starts for longer than the renew interval plus its timeout.
            ZLinkTimerAdmissionTestRuntime.stall(runtime, now);

            // Fencing notification must fire immediately even while the Store call is hung.
            assertEquals(Boolean.FALSE, transitions.poll(5, TimeUnit.SECONDS));
            assertFalse(runtime.isOwnerAdmissionOpen());
            assertFalse(hungRenew.isDone());
            assertFalse(ranOnRuntimeStateLane.get());

            // Repeating the check must not emit duplicate false notifications.
            ZLinkTimerAdmissionTestRuntime.latch(runtime);
            assertNull(transitions.poll(100, TimeUnit.MILLISECONDS));

            // Subsequent valid lease renewal reopens admission and notifies true.
            renewOverride.set(null);
            assertTrue(runtime.renewOwnerLeaseOnce().toCompletableFuture().join());
            assertEquals(Boolean.TRUE, transitions.poll(5, TimeUnit.SECONDS));
            assertTrue(runtime.isOwnerAdmissionOpen());

            // Closing the subscription stops further notifications.
            subscription.close();
            ZLinkTimerAdmissionTestRuntime.stall(runtime, now);
            assertFalse(runtime.isOwnerAdmissionOpen());
            assertNull(transitions.poll(100, TimeUnit.MILLISECONDS));
        }
    }

    @Test
    void subscribingAfterFencingDeliversInitialClosedStateAtomically() throws Exception {
        AtomicLong now = new AtomicLong(1_000L);
        Clock fixedClock = Clock.fixed(Instant.EPOCH, ZoneOffset.UTC);
        ZLinkInMemoryLocationRepository backing = new ZLinkInMemoryLocationRepository(fixedClock);
        ZLinkLocationRuntime runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(
                                new ZLinkProviderLocationRepository(backing)),
                        "late-subscribe-owner",
                        Duration.ofSeconds(30),
                        ZLinkTimerAdmissionTestRuntime.RENEW_INTERVAL,
                        ZLinkTimerAdmissionTestRuntime.RENEW_TIMEOUT,
                        now::get,
                        new ZLinkLocationFirstHeartbeatTest.RecordingScheduler());
        try (runtime) {
            runtime.start(RoutingId.from("late-node")).toCompletableFuture().join();
            ZLinkTimerAdmissionTestRuntime.stall(runtime, now);
            assertFalse(runtime.isOwnerAdmissionOpen());

            // Subscribe AFTER fencing already happened: must immediately receive false so an
            // initial assumption of open/serving cannot win over the fenced state.
            BlockingQueue<Boolean> lateEvents = new LinkedBlockingQueue<>();
            try (AutoCloseable sub = runtime.addOwnerAdmissionListener(lateEvents::add)) {
                assertEquals(
                        Boolean.FALSE,
                        lateEvents.poll(2, TimeUnit.SECONDS),
                        "late subscriber must observe current fenced state immediately");
            }
        }
    }

    @Test
    void everyListenerHearsEachChangeOnce() throws Exception {
        AtomicLong now = new AtomicLong(1_000L);
        ZLinkLocationRuntime runtime =
                ZLinkTimerAdmissionTestRuntime.createWithManualHeartbeat(
                        ZLinkRegisteredLocationStores.fromUnified(
                                new ZLinkInMemoryLocationRepository()),
                        Duration.ofSeconds(30),
                        ZLinkTimerAdmissionTestRuntime.RENEW_INTERVAL,
                        ZLinkTimerAdmissionTestRuntime.RENEW_TIMEOUT,
                        now);
        try (runtime) {
            runtime.start(RoutingId.from("listener-node")).toCompletableFuture().join();
            BlockingQueue<Boolean> first = new LinkedBlockingQueue<>();
            BlockingQueue<Boolean> second = new LinkedBlockingQueue<>();
            try (AutoCloseable early = runtime.addOwnerAdmissionListener(first::add)) {
                assertEquals(Boolean.TRUE, first.poll(5, TimeUnit.SECONDS));

                // The second registration is the first to see that the time has passed.
                now.addAndGet(ZLinkTimerAdmissionTestRuntime.STALL.toNanos());
                try (AutoCloseable late = runtime.addOwnerAdmissionListener(second::add)) {
                    assertEquals(Boolean.FALSE, first.poll(5, TimeUnit.SECONDS));
                    assertEquals(Boolean.FALSE, second.poll(5, TimeUnit.SECONDS));

                    assertTrue(runtime.renewOwnerLeaseOnce().toCompletableFuture().join());
                    assertEquals(Boolean.TRUE, first.poll(5, TimeUnit.SECONDS));
                    assertEquals(Boolean.TRUE, second.poll(5, TimeUnit.SECONDS));

                    // The next change is also the next notification of both.
                    ZLinkTimerAdmissionTestRuntime.stall(runtime, now);
                    assertEquals(Boolean.FALSE, first.poll(5, TimeUnit.SECONDS));
                    assertEquals(Boolean.FALSE, second.poll(5, TimeUnit.SECONDS));
                }
            }
        }
    }
}
