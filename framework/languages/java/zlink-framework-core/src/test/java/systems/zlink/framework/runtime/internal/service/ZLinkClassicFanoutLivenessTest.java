package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;

import java.time.Duration;
import java.util.List;

final class ZLinkClassicFanoutLivenessTest {

    @Test
    void exactBeaconIsInternal() {
        var liveness = new ZLinkClassicFanoutLiveness(0);
        RoutingId publisher = RoutingId.from("fanout-a");
        liveness.connect(publisher, "pipe-a", 0);
        assertFalse(liveness.isReady(publisher));

        List<byte[]> beacon = ZLinkClassicFanoutLiveness.beaconRecord();
        assertArrayEquals(new byte[] {0x01, 0x5a, 0x4c, 0x46, 0x31}, beacon.get(0));
        assertArrayEquals(new byte[] {0x5a, 0x46, 0x01, 0x01}, beacon.get(1));
        assertEquals(
                ZLinkClassicFanoutLiveness.ReceiveKind.BEACON,
                liveness.receive(publisher, "pipe-a", beacon, 1));
        assertTrue(liveness.isReady(publisher));
    }

    @Test
    void beaconRecognitionUsesExactTopicRatherThanReservedPrefix() {
        var liveness = new ZLinkClassicFanoutLiveness(0);
        RoutingId publisher = RoutingId.from("fanout-a");
        liveness.connect(publisher, "pipe-a", 0);
        byte[] samePrefix = new byte[] {0x01, 0x5a, 0x4c, 0x46, 0x31, 0x00};
        assertFalse(ZLinkClassicFanoutLiveness.isReservedTopic(samePrefix));
        assertTrue(ZLinkClassicFanoutLiveness.startsWithReservedTopic(samePrefix));
        assertEquals(
                ZLinkClassicFanoutLiveness.ReceiveKind.APPLICATION,
                liveness.receive(publisher, "pipe-a", List.of(samePrefix, new byte[] {9}), 2));
    }

    @Test
    void malformedReservedRecordImmediatelyRemovesOnlyItsPublisher() {
        var liveness = new ZLinkClassicFanoutLiveness(0);
        RoutingId malformed = RoutingId.from("fanout-a");
        RoutingId healthy = RoutingId.from("fanout-b");
        liveness.connect(malformed, "pipe-a", 0);
        liveness.connect(healthy, "pipe-b", 0);
        liveness.receive(healthy, "pipe-b", List.of(new byte[] {1}, new byte[] {2}), 1);

        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        liveness.receive(
                                malformed,
                                "pipe-a",
                                List.of(ZLinkClassicFanoutLiveness.reservedTopic(), new byte[] {0}),
                                2));
        assertFalse(liveness.isReady(malformed));
        assertTrue(liveness.isReady(healthy));
        assertEquals(1, liveness.size());

        liveness.connect(malformed, "pipe-a2", 3);
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        liveness.receive(
                                malformed,
                                "pipe-a2",
                                List.of(
                                        ZLinkClassicFanoutLiveness.reservedTopic(),
                                        new byte[] {0x5a, 0x46, 0x01, 0x01},
                                        new byte[] {0}),
                                4));
        assertFalse(liveness.isReady(malformed));
        assertTrue(liveness.isReady(healthy));
    }

    @Test
    void beaconUsesFiveSecondCadenceAndReceiveUsesFifteenSecondDeadline() {
        var liveness =
                new ZLinkClassicFanoutLiveness(Duration.ofSeconds(5), Duration.ofSeconds(15), 0);
        RoutingId publisher = RoutingId.from("fanout-a");
        liveness.connect(publisher, "pipe-a", 0);

        assertFalse(liveness.beaconDue(Duration.ofSeconds(5).toNanos() - 1));
        assertTrue(liveness.beaconDue(Duration.ofSeconds(5).toNanos()));
        assertFalse(liveness.beaconDue(Duration.ofSeconds(10).toNanos() - 1));
        assertTrue(liveness.beaconDue(Duration.ofSeconds(10).toNanos()));

        liveness.receive(
                publisher,
                "pipe-a",
                ZLinkClassicFanoutLiveness.beaconRecord(),
                Duration.ofSeconds(4).toNanos());
        assertTrue(liveness.expire(Duration.ofSeconds(19).toNanos() - 1).isEmpty());
        assertEquals(List.of(publisher), liveness.expire(Duration.ofSeconds(19).toNanos()));
        assertFalse(liveness.isReady(publisher));
    }

    @Test
    void staleConnectionCannotRefreshReplacementConnection() {
        var liveness = new ZLinkClassicFanoutLiveness(0);
        RoutingId publisher = RoutingId.from("fanout-a");
        liveness.connect(publisher, "old", 0);
        liveness.connect(publisher, "current", 1);

        assertEquals(
                ZLinkClassicFanoutLiveness.ReceiveKind.STALE_CONNECTION,
                liveness.receive(publisher, "old", ZLinkClassicFanoutLiveness.beaconRecord(), 2));
        assertFalse(liveness.isReady(publisher));
        assertEquals(
                ZLinkClassicFanoutLiveness.ReceiveKind.BEACON,
                liveness.receive(
                        publisher, "current", ZLinkClassicFanoutLiveness.beaconRecord(), 3));
        assertTrue(liveness.isReady(publisher));
    }

    @Test
    void pauseTwentySecondsThenEmptyResumePreservesRemainingTime() {
        var liveness =
                new ZLinkClassicFanoutLiveness(Duration.ofSeconds(5), Duration.ofSeconds(15), 0);
        RoutingId publisher = RoutingId.from("fanout-a");
        liveness.connect(publisher, "pipe-a", 0);

        long s = Duration.ofSeconds(1).toNanos();
        assertTrue(liveness.pause(publisher, "pipe-a", 10 * s));
        assertTrue(liveness.isPaused(publisher));
        assertTrue(liveness.expire(30 * s).isEmpty());

        assertTrue(liveness.resumeEmpty(publisher, "pipe-a", 30 * s));
        assertFalse(liveness.isPaused(publisher));
        assertTrue(liveness.expire(35 * s - 1).isEmpty());
        assertEquals(List.of(publisher), liveness.expire(35 * s));
    }

    @Test
    void aDeadlineThatHasAlreadyPassedIsNotPaused() {
        var liveness =
                new ZLinkClassicFanoutLiveness(Duration.ofSeconds(5), Duration.ofSeconds(15), 0);
        RoutingId publisher = RoutingId.from("fanout-a");
        liveness.connect(publisher, "pipe-a", 0);

        long s = Duration.ofSeconds(1).toNanos();
        assertFalse(liveness.pause(publisher, "pipe-a", 15 * s));
        assertEquals(List.of(publisher), liveness.expire(15 * s));
    }

    @Test
    void pauseTwentySecondsThenReceiveResetsFullTimeout() {
        var liveness =
                new ZLinkClassicFanoutLiveness(Duration.ofSeconds(5), Duration.ofSeconds(15), 0);
        RoutingId publisher = RoutingId.from("fanout-a");
        liveness.connect(publisher, "pipe-a", 0);

        long s = Duration.ofSeconds(1).toNanos();
        assertTrue(liveness.pause(publisher, "pipe-a", 10 * s));
        assertTrue(liveness.expire(30 * s).isEmpty());

        assertEquals(
                ZLinkClassicFanoutLiveness.ReceiveKind.BEACON,
                liveness.receive(
                        publisher, "pipe-a", ZLinkClassicFanoutLiveness.beaconRecord(), 30 * s));
        assertFalse(liveness.isPaused(publisher));
        assertTrue(liveness.expire(45 * s - 1).isEmpty());
        assertEquals(List.of(publisher), liveness.expire(45 * s));
    }

    @Test
    void repeatedPauseAndResumeExpiresOnceTotalReadableTimeReachesTimeout() {
        var liveness =
                new ZLinkClassicFanoutLiveness(Duration.ofSeconds(5), Duration.ofSeconds(15), 0);
        RoutingId publisher = RoutingId.from("fanout-a");
        liveness.connect(publisher, "pipe-a", 0);

        long s = Duration.ofSeconds(1).toNanos();
        // Readable 5s (rem 10s), paused 10s, resume at 15s (dl 25s).
        assertTrue(liveness.pause(publisher, "pipe-a", 5 * s));
        assertTrue(liveness.expire(15 * s).isEmpty());
        assertTrue(liveness.resumeEmpty(publisher, "pipe-a", 15 * s));
        // Readable 5s (rem 5s), paused 10s, resume at 30s (dl 35s).
        assertTrue(liveness.pause(publisher, "pipe-a", 20 * s));
        assertTrue(liveness.expire(30 * s).isEmpty());
        assertTrue(liveness.resumeEmpty(publisher, "pipe-a", 30 * s));
        // Readable 4s (rem 1s), paused 10s, resume at 44s (dl 45s).
        assertTrue(liveness.pause(publisher, "pipe-a", 34 * s));
        assertTrue(liveness.expire(44 * s).isEmpty());
        assertTrue(liveness.resumeEmpty(publisher, "pipe-a", 44 * s));

        assertTrue(liveness.expire(45 * s - 1).isEmpty());
        assertEquals(List.of(publisher), liveness.expire(45 * s));
    }

    @Test
    void doublePauseKeepsOriginalRemainingTime() {
        var liveness =
                new ZLinkClassicFanoutLiveness(Duration.ofSeconds(5), Duration.ofSeconds(15), 0);
        RoutingId publisher = RoutingId.from("fanout-a");
        liveness.connect(publisher, "pipe-a", 0);

        long s = Duration.ofSeconds(1).toNanos();
        assertTrue(liveness.pause(publisher, "pipe-a", 10 * s));
        assertFalse(liveness.pause(publisher, "pipe-a", 12 * s));
        assertTrue(liveness.resumeEmpty(publisher, "pipe-a", 30 * s));
        assertTrue(liveness.expire(35 * s - 1).isEmpty());
        assertEquals(List.of(publisher), liveness.expire(35 * s));
    }

    @Test
    void beaconStillDueEveryFiveSecondsWhilePaused() {
        var liveness =
                new ZLinkClassicFanoutLiveness(Duration.ofSeconds(5), Duration.ofSeconds(15), 0);
        RoutingId publisher = RoutingId.from("fanout-a");
        liveness.connect(publisher, "pipe-a", 0);

        long s = Duration.ofSeconds(1).toNanos();
        assertTrue(liveness.pause(publisher, "pipe-a", 0));
        for (int sec : new int[] {5, 10, 15, 20}) {
            assertTrue(liveness.beaconDue(sec * s));
            assertTrue(liveness.expire(sec * s).isEmpty());
        }
    }

    @Test
    void pauseOnlyAffectsTargetPublisher() {
        var liveness =
                new ZLinkClassicFanoutLiveness(Duration.ofSeconds(5), Duration.ofSeconds(15), 0);
        RoutingId pubA = RoutingId.from("fanout-a");
        RoutingId pubB = RoutingId.from("fanout-b");
        liveness.connect(pubA, "pipe-a", 0);
        liveness.connect(pubB, "pipe-b", 0);

        long s = Duration.ofSeconds(1).toNanos();
        assertTrue(liveness.pause(pubA, "pipe-a", 5 * s));
        assertFalse(liveness.isPaused(pubB));
        assertEquals(List.of(pubB), liveness.expire(16 * s));
        assertTrue(liveness.isPaused(pubA));
        assertEquals(1, liveness.size());
    }
}
