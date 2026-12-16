package systems.zlink.framework.runtime.locations;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

public final class ZLinkLocationRuntimeTestAccess {
    private ZLinkLocationRuntimeTestAccess() {}

    public static CompletionStage<CompletionStage<Void>> ownerLeaseRecoveryCompletion(
            ZLinkLocationRuntime runtime) {
        return runtime.stateLane.runAsync(
                () -> {
                    var operation = runtime.ownerLeaseRecoveryOperation;
                    return operation == null
                            ? CompletableFuture.<Void>completedFuture(null)
                            : operation.completion();
                });
    }
}
