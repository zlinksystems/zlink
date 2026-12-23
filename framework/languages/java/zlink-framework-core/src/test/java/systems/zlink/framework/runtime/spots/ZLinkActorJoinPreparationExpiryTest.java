package systems.zlink.framework.runtime.spots;

import systems.zlink.framework.testsupport.ZLinkTestRepeat.RepeatTest;

final class ZLinkActorJoinPreparationExpiryTest {
    @RepeatTest(20)
    void sourceJoinFailsUnavailableWhenTargetPreparationExpiresBeforePrepare() throws Exception {
        try (var scheduler = new ZLinkRelocatedTimerRebindTest.ManualScheduler()) {
            new ZLinkCanonicalDirectJoinHostIntegrationTest()
                    .runCanonicalJoinWithPreparationExpiry(scheduler);
        }
    }
}
