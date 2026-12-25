package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

final class ZLinkServiceLivenessRegistryPauseTest {
    private static final long SEC = Duration.ofSeconds(1).toNanos();

    @Test
    void pauseTwentySecondsThenEmptyResumePreservesRemainingTime() {
        var registry =
                new ZLinkServiceLivenessRegistry(Duration.ofSeconds(5), Duration.ofSeconds(15));
        RoutingId peer = RoutingId.from("peer-a");
        registry.admit(peer, "conn-1", 0);
        registry.tick(0);

        registry.pauseAll(10 * SEC);
        assertTrue(registry.isReceivePaused());
        assertTrue(registry.tick(30 * SEC).timedOutNodes().isEmpty());

        registry.resumeAllEmpty(30 * SEC);
        assertFalse(registry.isReceivePaused());
        assertTrue(registry.tick(35 * SEC - 1).timedOutNodes().isEmpty());
        assertEquals(List.of(peer), registry.tick(35 * SEC).timedOutNodes());
    }

    @Test
    void aDeadlineThatHasAlreadyPassedIsNotPaused() {
        var registry =
                new ZLinkServiceLivenessRegistry(Duration.ofSeconds(5), Duration.ofSeconds(15));
        RoutingId peer = RoutingId.from("peer-a");
        var state = registry.admit(peer, "conn-1", 0);

        registry.pauseAll(15 * SEC);

        assertFalse(state.isReceivePaused());
        assertEquals(List.of(peer), registry.tick(15 * SEC).timedOutNodes());
    }

    @Test
    void pauseTwentySecondsThenReceiveResetsFullTimeout() {
        var registry =
                new ZLinkServiceLivenessRegistry(Duration.ofSeconds(5), Duration.ofSeconds(15));
        RoutingId peer = RoutingId.from("peer-a");
        var state = registry.admit(peer, "conn-1", 0);
        registry.tick(0);

        registry.pauseAll(10 * SEC);
        assertTrue(registry.tick(30 * SEC).timedOutNodes().isEmpty());

        state.recordReceived(30 * SEC);
        assertFalse(state.isReceivePaused());
        assertTrue(registry.tick(45 * SEC - 1).timedOutNodes().isEmpty());
        assertEquals(List.of(peer), registry.tick(45 * SEC).timedOutNodes());
    }

    @Test
    void aPeerAdmittedWhilePausedStartsWithItsDeadlinePaused() {
        var registry =
                new ZLinkServiceLivenessRegistry(Duration.ofSeconds(5), Duration.ofSeconds(15));
        RoutingId peer = RoutingId.from("peer-a");
        registry.pauseAll(0);

        var state = registry.admit(peer, "conn-1", 10 * SEC);
        assertTrue(state.isReceivePaused());
        var whilePaused = registry.tick(40 * SEC);
        assertTrue(whilePaused.timedOutNodes().isEmpty());
        assertEquals(1, whilePaused.probes().size());

        registry.resumeAllEmpty(40 * SEC);
        assertTrue(registry.tick(55 * SEC - 1).timedOutNodes().isEmpty());
        assertEquals(List.of(peer), registry.tick(55 * SEC).timedOutNodes());
    }

    @Test
    void replyWhilePausedKeepsThePauseAndRestoresTheFullRemainingTime() {
        var registry =
                new ZLinkServiceLivenessRegistry(Duration.ofSeconds(5), Duration.ofSeconds(15));
        RoutingId peer = RoutingId.from("peer-a");
        var state = registry.admit(peer, "conn-1", 0);
        registry.tick(0);

        // The Completion lane is read without a permit; the Application lane stays unread.
        registry.pauseAll(10 * SEC);
        state.recordReply(12 * SEC);
        assertTrue(state.isReceivePaused());
        assertTrue(registry.tick(40 * SEC).timedOutNodes().isEmpty());

        registry.resumeAllEmpty(40 * SEC);
        assertTrue(registry.tick(55 * SEC - 1).timedOutNodes().isEmpty());
        assertEquals(List.of(peer), registry.tick(55 * SEC).timedOutNodes());
    }

    @Test
    void repeatedPauseAndResumeExpiresOnceTotalReadableTimeReachesTimeout() {
        var registry =
                new ZLinkServiceLivenessRegistry(Duration.ofSeconds(5), Duration.ofSeconds(15));
        RoutingId peer = RoutingId.from("peer-a");
        registry.admit(peer, "conn-1", 0);
        registry.tick(0);

        // Readable 5s (rem 10s), paused 10s, resumed at 15s (dl 25s).
        registry.pauseAll(5 * SEC);
        assertTrue(registry.tick(15 * SEC).timedOutNodes().isEmpty());
        registry.resumeAllEmpty(15 * SEC);
        // Readable 5s (rem 5s), paused 10s, resumed at 30s (dl 35s).
        registry.pauseAll(20 * SEC);
        assertTrue(registry.tick(30 * SEC).timedOutNodes().isEmpty());
        registry.resumeAllEmpty(30 * SEC);
        // Readable 4s (rem 1s), paused 10s, resumed at 44s (dl 45s).
        registry.pauseAll(34 * SEC);
        assertTrue(registry.tick(44 * SEC).timedOutNodes().isEmpty());
        registry.resumeAllEmpty(44 * SEC);

        assertTrue(registry.tick(45 * SEC - 1).timedOutNodes().isEmpty());
        assertEquals(List.of(peer), registry.tick(45 * SEC).timedOutNodes());
    }

    @Test
    void doublePauseKeepsOriginalRemainingTime() {
        var registry =
                new ZLinkServiceLivenessRegistry(Duration.ofSeconds(5), Duration.ofSeconds(15));
        RoutingId peer = RoutingId.from("peer-a");
        registry.admit(peer, "conn-1", 0);
        registry.tick(0);

        registry.pauseAll(10 * SEC);
        registry.pauseAll(12 * SEC);
        registry.resumeAllEmpty(30 * SEC);

        assertTrue(registry.tick(35 * SEC - 1).timedOutNodes().isEmpty());
        assertEquals(List.of(peer), registry.tick(35 * SEC).timedOutNodes());
    }

    @Test
    void probesFireEveryFiveSecondsAndPausedDeadlineExcludedFromNextDeadlineNanos() {
        var registry =
                new ZLinkServiceLivenessRegistry(Duration.ofSeconds(5), Duration.ofSeconds(15));
        RoutingId peer = RoutingId.from("peer-a");
        registry.admit(peer, "conn-1", 0);
        assertEquals(1, registry.tick(0).probes().size());

        // Receive at 1s -> deadline is 16s; next probe is 5s.
        registry.connection(peer).recordReceived(1 * SEC);
        registry.pauseAll(14 * SEC);
        // Even past the unpaused 16s deadline, nextDeadlineNanos only reflects the probe schedule.
        assertEquals(5 * SEC, registry.nextDeadlineNanos(14 * SEC));
        for (int sec : new int[] {5, 10, 15, 20}) {
            var tick = registry.tick(sec * SEC);
            assertEquals(1, tick.probes().size());
            assertTrue(tick.timedOutNodes().isEmpty());
            assertEquals((sec + 5) * SEC, registry.nextDeadlineNanos(sec * SEC));
        }
    }

    @Test
    void disconnectWorksImmediatelyWhilePaused() {
        var registry =
                new ZLinkServiceLivenessRegistry(Duration.ofSeconds(5), Duration.ofSeconds(15));
        RoutingId peer = RoutingId.from("peer-a");
        registry.admit(peer, "conn-1", 0);
        registry.tick(0);
        registry.pauseAll(2 * SEC);

        assertTrue(registry.disconnect(peer, "conn-1"));
        assertEquals(0, registry.size());
        assertEquals(ZLinkServiceLivenessRegistry.NO_DEADLINE, registry.nextDeadlineNanos(2 * SEC));
    }

    @Test
    void concurrentRecordReceivedClearsPauseWithoutLosingFreshDeadline() throws Exception {
        var registry =
                new ZLinkServiceLivenessRegistry(Duration.ofSeconds(5), Duration.ofSeconds(15));
        RoutingId peer = RoutingId.from("peer-a");
        var state = registry.admit(peer, "conn-1", 0);
        var stop = new AtomicBoolean();
        var start = new CountDownLatch(1);
        var pool = Executors.newFixedThreadPool(2);
        try {
            var receiver =
                    pool.submit(
                            () -> {
                                start.await();
                                for (long i = 1; i <= 20_000; i++) {
                                    state.recordReceived(i * 1_000L);
                                }
                                stop.set(true);
                                return null;
                            });
            var pauser =
                    pool.submit(
                            () -> {
                                start.await();
                                long t = 1;
                                while (!stop.get()) {
                                    long now = t++;
                                    registry.pauseAll(now);
                                    registry.resumeAllEmpty(now);
                                }
                                return null;
                            });
            start.countDown();
            receiver.get(5, TimeUnit.SECONDS);
            pauser.get(5, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
        }
        assertFalse(registry.isReceivePaused());
        long finalNow = 20_000L * 1_000L;
        assertFalse(state.isExpired(finalNow + 15 * SEC - 1));
        assertTrue(state.isExpired(finalNow + 15 * SEC));
    }
}
