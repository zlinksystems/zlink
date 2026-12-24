package systems.zlink.samples.kotlin.shoppingmall.client.configuration

import java.time.Duration

object SampleTimings {
    // Longer than the 20 s a CommerceApi waits for the CommerceApi that owns the order.
    val RequestTimeout: Duration = Duration.ofSeconds(25)
    val WorkflowTimeout: Duration = Duration.ofSeconds(12)
    val PollDelay: Duration = Duration.ofMillis(100)
}
