package systems.zlink.framework.runtime.internal.execution;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorOrigin;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;

/** The execution gate rejected a turn because local disposal already owns this incarnation. */
public final class ZLinkDiscardedExecutionException extends ZLinkFrameworkException {
    private final transient CompletionStage<Void> disposal;

    public ZLinkDiscardedExecutionException(CompletionStage<Void> disposal) {
        super(
                ZLinkFrameworkErrorKind.NOT_FOUND,
                "The resolved owner no longer owns this incarnation.",
                null,
                ZLinkFrameworkErrorOrigin.frameworkMetadata());
        this.disposal = disposal;
    }

    private static ZLinkDiscardedExecutionException rejection(Throwable failure) {
        Throwable cause = failure;
        while (cause instanceof CompletionException && cause.getCause() != null) {
            if (cause.getSuppressed().length != 0) return null;
            cause = cause.getCause();
        }
        return cause instanceof ZLinkDiscardedExecutionException rejected
                        && rejected.disposal != null
                        && rejected.getSuppressed().length == 0
                ? rejected
                : null;
    }

    /** A member's gate may have rejected the turn on behalf of its parent Spot. */
    public static CompletionStage<Void> awaitDisposal(Throwable failure) {
        var rejected = rejection(failure);
        return rejected == null ? CompletableFuture.failedFuture(failure) : rejected.disposal;
    }

    /** Disposal itself only needs the queue retirement that follows a rejected turn. */
    public static CompletionStage<Void> afterRetirement(Throwable failure) {
        return rejection(failure) == null
                ? CompletableFuture.failedFuture(failure)
                : CompletableFuture.completedFuture(null);
    }
}
