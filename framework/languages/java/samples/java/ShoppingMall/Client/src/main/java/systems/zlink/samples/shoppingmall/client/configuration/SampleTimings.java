package systems.zlink.samples.shoppingmall.client.configuration;

import java.time.Duration;

public final class SampleTimings {
    public static final Duration WorkflowTimeout = Duration.ofSeconds(30);
    // CommerceApi may request the workflow twice: 30 s + 1.5 s + 30 s.
    public static final Duration HttpTimeout = Duration.ofSeconds(70);

    private SampleTimings() {}
}
