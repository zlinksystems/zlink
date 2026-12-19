/* SPDX-License-Identifier: MPL-2.0 */
package systems.zlink.perf.comparison

import org.junit.jupiter.api.Test

class KotlinComparisonContractTest {
    private val mainClass = "systems.zlink.perf.comparison.KotlinComparisonKt"

    @Test
    fun outOfOrderRepliesValidateByOwnSequence() {
        ComparisonContractPeer.assertOutOfOrderRepliesValidate(mainClass)
    }

    @Test
    fun wrongSequenceReplyFailsSource() {
        ComparisonContractPeer.assertWrongSequenceReplyFails(mainClass, true)
    }

    @Test
    fun warmupWaitsForRemainingRepliesBeforeReset() {
        ComparisonContractPeer.assertWarmupWaitsForRemainingReplies(mainClass)
    }
}
