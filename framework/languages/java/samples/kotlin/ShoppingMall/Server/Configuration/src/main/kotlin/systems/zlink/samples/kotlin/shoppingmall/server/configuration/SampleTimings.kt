package systems.zlink.samples.kotlin.shoppingmall.server.configuration

import java.time.Duration

object SampleTimings {
    val FrameworkTimeout: Duration = Duration.ofSeconds(8)
    // The owning CommerceApi may request the workflow twice: 8 s + 1.5 s + 8 s.
    val RequestTimeout: Duration = Duration.ofSeconds(20)
    val WorkflowTimeout: Duration = Duration.ofSeconds(8)
    // Longer than the default 1-second node list refresh, so the second request uses a new list.
    val WorkflowRetryDelay: Duration = Duration.ofMillis(1500)
    val ChannelRetryDelay: Duration = Duration.ofMillis(100)
    val PollDelay: Duration = Duration.ofMillis(100)
    const val MaxChannelAttempts = 80
}
