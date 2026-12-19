/* SPDX-License-Identifier: MPL-2.0 */
package systems.zlink.perf.comparison;

import org.junit.jupiter.api.Test;

final class JavaComparisonContractTest {
    private static final String MAIN_CLASS = "systems.zlink.perf.comparison.JavaComparison";

    @Test
    void outOfOrderRepliesValidateByOwnSequence() throws Exception {
        ComparisonContractPeer.assertOutOfOrderRepliesValidate(MAIN_CLASS);
    }

    @org.junit.jupiter.api.RepeatedTest(40)
    void wrongSequenceReplyFailsSource() throws Exception {
        ComparisonContractPeer.assertWrongSequenceReplyFails(MAIN_CLASS);
    }

    @Test
    void warmupWaitsForRemainingRepliesBeforeReset() throws Exception {
        ComparisonContractPeer.assertWarmupWaitsForRemainingReplies(MAIN_CLASS);
    }
}
