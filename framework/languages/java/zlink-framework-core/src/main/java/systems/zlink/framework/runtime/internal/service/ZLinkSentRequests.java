package systems.zlink.framework.runtime.internal.service;

import systems.zlink.framework.runtime.internal.execution.ZLinkTeardownExecutor;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Counts the requests that left through one transport and have no result yet, so that Shutdown can
 * wait for them. A request that still waits to be sent is not counted.
 */
public final class ZLinkSentRequests {
    private final AtomicInteger unanswered = new AtomicInteger();
    private final AtomicReference<CompletableFuture<Void>> answered = new AtomicReference<>();

    /** Counts one request. Called before its submission and before its admission is reported. */
    public void begin() {
        unanswered.incrementAndGet();
    }

    /** Ends one counted request. */
    public void end() {
        if (unanswered.decrementAndGet() == 0) wakeIfAnswered();
    }

    /** Current unanswered request count. */
    public int unansweredCount() {
        return unanswered.get();
    }

    /** The wait may have begun after the last result, for a request sent since then. */
    void wakeIfAnswered() {
        var waiter = answered.get();
        if (waiter == null || unanswered.get() != 0) return;
        // Shutdown must not continue on the thread that is delivering the result.
        waiter.completeAsync(() -> null, ZLinkTeardownExecutor::execute);
    }

    /** Completes when every counted request has its result. The caller owns the deadline. */
    public CompletionStage<Void> awaitAnswered() {
        // Published before the count is read, so the last result cannot be missed.
        answered.compareAndSet(null, new CompletableFuture<>());
        var waiter = answered.get();
        if (unanswered.get() == 0) waiter.complete(null);
        return waiter;
    }
}
