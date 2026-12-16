package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.runtime.internal.service.ZLinkRelocationStreamFixture;

import zlink.framework.service.v1.ServiceWireV1;

import java.util.List;
import java.util.UUID;

final class ZLinkCanonicalActorRelocationTimerTest {
    @Test
    void standaloneActorRootPreservesLogicalTimers() {
        var timer =
                new ZLinkSpotTimerRelocationEnvelope.CanonicalTimer(
                        "heartbeat",
                        TestTimerHandler.class.getName(),
                        1000,
                        ServiceWireV1.TimerOverrunPolicyKind
                                .TIMER_OVERRUN_POLICY_KIND_SKIP_LATE_TICKS,
                        1,
                        true,
                        7,
                        9,
                        123456,
                        new ZLinkSpotTimerRelocationEnvelope.CanonicalPending(8, 10, 123456, 2));
        byte[] timerEnvelope = ZLinkSpotTimerRelocationEnvelope.encodeCanonical(List.of(timer));
        UUID relocationId = UUID.randomUUID();

        byte[] root =
                ZLinkCanonicalActorRelocationEnvelope.encode(
                        relocationId,
                        "actor-a",
                        3,
                        5,
                        true,
                        new byte[] {1, 2, 3},
                        List.of(),
                        timerEnvelope);
        var decoded =
                ZLinkCanonicalActorRelocationEnvelope.decode(
                        ZLinkRelocationStreamFixture.decode(root), relocationId, "actor-a", true);

        assertArrayEquals(timerEnvelope, decoded.timerEnvelope());
        assertEquals(
                1, ZLinkSpotTimerRelocationEnvelope.canonicalize(decoded.timerEnvelope()).size());
    }

    private static final class TestTimerHandler {}
}
