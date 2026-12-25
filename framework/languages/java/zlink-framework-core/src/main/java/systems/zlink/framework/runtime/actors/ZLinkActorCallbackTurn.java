package systems.zlink.framework.runtime.actors;

import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkJoinDiag;
import systems.zlink.framework.runtime.internal.execution.ZLinkHandlerTurn;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;
import systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;

/**
 * The Actor turn that owes a lifecycle callback. The Framework work before the callback can
 * complete outside the turn; the callback still runs in it (spec
 * 01-execution/02-handler-turn-and-execution-gate §2).
 */
final class ZLinkActorCallbackTurn {
    private final ZLinkHandlerTurn turn = ZLinkSpotCloseCallAccess.currentHandlerTurn();
    private final CompletableFuture<Void> due = new CompletableFuture<>();
    private final CompletionStage<Void> resumed;

    /** Captures the calling turn. */
    ZLinkActorCallbackTurn() {
        // The callback does not inherit the application execution of the handler that led to it.
        try (var ignored = ZLinkSuspendInvocationContext.enterApplicationExecution(null)) {
            resumed = ZLinkSerialExecutionQueue.manageCurrentInTurn(due);
        }
    }

    CompletionStage<Void> run(Supplier<CompletionStage<Void>> callback) {
        boolean sameTurn = ZLinkSpotCloseCallAccess.currentHandlerTurn() == turn;
        ZLinkJoinDiag.record("deliver.callbackTurn", "sameTurn=" + sameTurn);
        if (sameTurn) return callback.get();
        // A turn that can no longer resume still delivers its callback.
        CompletionStage<Void> result =
                resumed.handle((ignored, failure) -> null).thenCompose(ignored -> callback.get());
        due.complete(null);
        return result;
    }
}
