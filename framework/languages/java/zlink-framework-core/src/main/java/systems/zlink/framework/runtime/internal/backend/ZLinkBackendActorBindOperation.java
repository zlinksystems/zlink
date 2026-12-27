package systems.zlink.framework.runtime.internal.backend;

import java.time.Duration;
import java.util.concurrent.CompletionStage;

public interface ZLinkBackendActorBindOperation {
    interface Prepared extends ZLinkBackendActorBindOperation {
        long generation();

        CompletionStage<Void> submit(Duration timeout, Runnable validate);

        @Override
        default CompletionStage<Void> submit(Duration timeout) {
            return submit(timeout, () -> {});
        }
    }

    CompletionStage<Void> submit(Duration timeout);
}
