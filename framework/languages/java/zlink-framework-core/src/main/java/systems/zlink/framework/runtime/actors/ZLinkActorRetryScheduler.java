package systems.zlink.framework.runtime.actors;

import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

final class ZLinkActorRetryScheduler {
    private ZLinkActorRetryScheduler() {}

    static CompletableFuture<Void> scheduleAfter(Runnable attempt, Duration delay) {
        return CompletableFuture.runAsync(
                attempt,
                ZLinkExecutionSubmission.delayedExecutor(delay.toMillis(), TimeUnit.MILLISECONDS));
    }
}
