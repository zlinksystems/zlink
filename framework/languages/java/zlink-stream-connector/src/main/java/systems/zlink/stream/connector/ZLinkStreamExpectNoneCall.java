package systems.zlink.stream.connector;

import java.time.Duration;
import java.util.concurrent.CompletionStage;

public interface ZLinkStreamExpectNoneCall {
    /** Sets the observation window on this call and returns the same call. */
    ZLinkStreamExpectNoneCall within(Duration window);

    CompletionStage<Void> submit();
}
