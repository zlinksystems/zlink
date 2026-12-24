package systems.zlink.framework.runtime.locations;

import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.LongSupplier;

public final class ZLinkLocationRuntimeTestAccess {
    private ZLinkLocationRuntimeTestAccess() {}

    /** The product resolver on a clock that decides when its caches expire. */
    public static ZLinkMeshPeerAuthorityResolver peerAuthorityResolver(
            ZLinkLocationRepository store, Duration pollingInterval, LongSupplier nanoTime) {
        return new ZLinkMeshPeerAuthorityResolver(store, pollingInterval, nanoTime);
    }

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
