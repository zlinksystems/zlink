package systems.zlink.framework.runtime.internal.backend;

import java.time.Duration;
import java.util.concurrent.CompletionStage;
import java.util.function.Consumer;

public interface ZLinkBackendActorBindOperation {
    interface Prepared extends ZLinkBackendActorBindOperation {
        long generation();

        CompletionStage<Void> submit(
                Duration timeout, Runnable validate, Consumer<CompletionStage<?>> trackPending);

        @Override
        default CompletionStage<Void> submit(Duration timeout) {
            return submit(timeout, () -> {}, pending -> {});
        }
    }

    CompletionStage<Void> submit(Duration timeout);
}
