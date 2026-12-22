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
    void ownerAdmissionListenerFiresFalseAtFencingDeadlineWhileStoreRenewHangsAndRecovers()
            throws Exception {
        AtomicLong now = new AtomicLong(1_000L);
        Clock fixedClock = Clock.fixed(Instant.EPOCH, ZoneOffset.UTC);
        ZLinkInMemoryLocationStore backing = new ZLinkInMemoryLocationStore(fixedClock);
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
                        Duration.ofSeconds(5),
                        Duration.ofSeconds(60),
                        Duration.ofSeconds(5),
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

            // Advance monotonic clock past fencing deadline (TTL 30s - margin 5s = 25s).
            now.addAndGet(Duration.ofSeconds(25).toNanos());
            ZLinkTimerAdmissionTestRuntime.latch(runtime);

            // Fencing notification must fire immediately even while the Store call is hung.
            assertEquals(Boolean.FALSE, transitions.poll(5, TimeUnit.SECONDS));
            assertFalse(runtime.isOwnerAdmissionOpen());
            assertFalse(hungRenew.isDone());
            assertFalse(ranOnRuntimeStateLane.get());

            // Repeating deadline check must not emit duplicate false notifications.
            ZLinkTimerAdmissionTestRuntime.latch(runtime);
            assertNull(transitions.poll(100, TimeUnit.MILLISECONDS));

            // Subsequent valid lease renewal reopens admission and notifies true.
            renewOverride.set(null);
            assertTrue(runtime.renewOwnerLeaseOnce().toCompletableFuture().join());
            assertEquals(Boolean.TRUE, transitions.poll(5, TimeUnit.SECONDS));
            assertTrue(runtime.isOwnerAdmissionOpen());

            // Closing the subscription stops further notifications.
            subscription.close();
            now.addAndGet(Duration.ofSeconds(30).toNanos());
            ZLinkTimerAdmissionTestRuntime.latch(runtime);
            assertNull(transitions.poll(100, TimeUnit.MILLISECONDS));
        }
    }

    @Test
    void subscribingAfterFencingDeliversInitialClosedStateAtomically() throws Exception {
        AtomicLong now = new AtomicLong(1_000L);
        Clock fixedClock = Clock.fixed(Instant.EPOCH, ZoneOffset.UTC);
        ZLinkInMemoryLocationStore backing = new ZLinkInMemoryLocationStore(fixedClock);
        ZLinkLocationRuntime runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(
                                new ZLinkProviderLocationRepository(backing)),
                        "late-subscribe-owner",
                        Duration.ofSeconds(30),
                        Duration.ofSeconds(5),
                        Duration.ofSeconds(60),
                        Duration.ofSeconds(5),
                        now::get,
                        new ZLinkLocationFirstHeartbeatTest.RecordingScheduler());
        try (runtime) {
            runtime.start(RoutingId.from("late-node")).toCompletableFuture().join();
            now.addAndGet(Duration.ofSeconds(25).toNanos());
            ZLinkTimerAdmissionTestRuntime.latch(runtime);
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
}
