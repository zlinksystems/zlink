package systems.zlink.framework.runtime.spots;

import org.junit.jupiter.api.RepeatedTest;

final class ZLinkActorJoinPreparationExpiryTest {
    @RepeatedTest(20)
    void sourceJoinFailsUnavailableWhenTargetPreparationExpiresBeforePrepare() throws Exception {
        try (var scheduler = new ZLinkRelocatedTimerRebindTest.ManualScheduler()) {
            new ZLinkCanonicalDirectJoinHostIntegrationTest()
                    .runCanonicalJoinWithPreparationExpiry(scheduler);
        }
    }
}
