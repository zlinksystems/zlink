package systems.zlink.framework.runtime.host;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

final class ZLinkCloseGate {
    private final AtomicBoolean started = new AtomicBoolean();
    private final CompletableFuture<Void> ownershipCleanup = new CompletableFuture<>();

    /** True once close has begun; the runtime no longer owns bound listeners from then on. */
    boolean closing() {
        return started.get();
    }

    /** Completes when the close that owns this gate ends. */
    CompletableFuture<Void> closed() {
        return ownershipCleanup;
    }

    synchronized boolean publish(Runnable publication) {
        if (started.get()) return false;
        publication.run();
        return true;
    }

    CompletionStage<Void> close(Supplier<CompletionStage<Void>> cleanup) {
        synchronized (this) {
            if (!started.compareAndSet(false, true)) {
                return ownershipCleanup;
            }
        }
        try {
            cleanup.get()
                    .whenComplete(
                            (ignored, failure) -> {
                                if (failure == null) {
                                    ownershipCleanup.complete(null);
                                } else {
                                    ownershipCleanup.completeExceptionally(failure);
                                }
                            });
        } catch (RuntimeException | Error failure) {
            ownershipCleanup.completeExceptionally(failure);
        }
        return ownershipCleanup;
    }
}
