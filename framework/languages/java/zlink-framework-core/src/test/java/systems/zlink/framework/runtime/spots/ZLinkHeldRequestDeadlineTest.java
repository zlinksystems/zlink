package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.internal.locations.ZLinkExecutionRight;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkManualElapsedTime;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreId;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;

final class ZLinkHeldRequestDeadlineTest {
    @Test
    void onlyExpiryDuringThePauseSkipsTheFirstTurn() {
        var clock = new ZLinkManualElapsedTime();
        var gate =
                new ZLinkExecutionRight(
                        clock,
                        Duration.ofSeconds(5),
                        Duration.ofSeconds(3),
                        Duration.ofSeconds(60),
                        true,
                        () -> {});
        var token = new ZLinkLocationOwnerToken("owner", 7);
        Instant store = Instant.parse("2026-12-25T00:00:00Z");
        gate.storeIdentified(new ZLinkStoreId(1, 2));
        gate.leaseClaimed(gate.startAttempt(), token, store.plusSeconds(30), store);
        gate.descriptorPublished(token);
        assertEquals(ZLinkExecutionRight.Admission.ALLOWED, gate.check(0));
        Instant arrival = Instant.ofEpochMilli(clock.wallMillis());
        long receivedNanos = clock.monotonicNanos();
        var calls = new ArrayList<String>();
        var held = new ArrayList<Runnable>();
        for (var seconds : new int[] {9, 10, 0, -1}) {
            held.add(
                    () -> {
                        ZLinkSpotRuntime.checkHeldActorRequest(
                                arrival.toEpochMilli(),
                                receivedNanos,
                                arrival.plusSeconds(seconds).toEpochMilli(),
                                gate.lastReopenedNanos());
                        calls.add(Integer.toString(seconds));
                    });
        }
        clock.advance(Duration.ofSeconds(9));
        var renewal = gate.startAttempt();
        assertEquals(ZLinkExecutionRight.Admission.PAUSED, gate.check(0));
        assertTrue(calls.isEmpty());
        gate.attemptUnresolved(renewal);
        assertEquals(ZLinkExecutionRight.Admission.ALLOWED, gate.check(0));
        clock.advance(Duration.ofSeconds(2));
        var error = assertThrows(ZLinkFrameworkException.class, held.removeFirst()::run);
        assertEquals(ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED, error.kind());
        held.forEach(Runnable::run);
        ZLinkSpotRuntime.checkHeldActorRequest(
                arrival.toEpochMilli(), receivedNanos, null, gate.lastReopenedNanos());
        ZLinkSpotRuntime.checkHeldActorRequest(
                arrival.toEpochMilli(), receivedNanos, Long.MAX_VALUE, gate.lastReopenedNanos());
        assertEquals(java.util.List.of("10", "0", "-1"), calls);
    }
}
