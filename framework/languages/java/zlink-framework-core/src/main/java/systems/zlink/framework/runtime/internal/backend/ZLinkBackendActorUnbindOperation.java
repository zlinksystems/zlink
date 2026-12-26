package systems.zlink.framework.runtime.internal.backend;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

public interface ZLinkBackendActorUnbindOperation {
    CompletionStage<Void> submit(Duration timeout);

    /**
     * Submits the unbind operation and completes {@code requestAdmission} when the transport
     * accepts the request (or fails/completes without acceptance).
     */
    default CompletionStage<Void> submit(
            Duration timeout, CompletableFuture<Void> requestAdmission) {
        CompletionStage<Void> result = submit(timeout);
        if (requestAdmission != null) {
            result.whenComplete(
                    (ignored, failure) -> {
                        if (failure == null) {
                            requestAdmission.complete(null);
                        } else {
                            requestAdmission.completeExceptionally(failure);
                        }
                    });
        }
        return result;
    }
}
