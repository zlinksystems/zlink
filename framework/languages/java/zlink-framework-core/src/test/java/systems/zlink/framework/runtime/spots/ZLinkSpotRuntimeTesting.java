package systems.zlink.framework.runtime.spots;

import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueueTestAccess;
import systems.zlink.framework.runtime.binding.ZLinkJavaRawSpotTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendTopicMessage;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.spots.ZLinkInstanceSpotContext;
import systems.zlink.framework.spots.ZLinkSpotContext;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

public final class ZLinkSpotRuntimeTesting {
    private ZLinkSpotRuntimeTesting() {}

    public static CompletionStage<Boolean> closeInstanceSpot(
            systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime runtime,
            String spotId,
            long objectGeneration) {
        return systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(runtime)
                .closeInstanceSpot(spotId, objectGeneration);
    }

    public static CompletionStage<Boolean> hasPendingMessages(ZLinkInstanceSpotContext context) {
        return ((DefaultInstanceSpotContext) context)
                .ownerQueue()
                .pendingMessages()
                .thenApply(messages -> !messages.isEmpty());
    }

    public static CompletionStage<Void> admitInstanceSpotRoute(
            systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime runtime,
            String spotId,
            ZLinkBackendReceived received,
            CompletableFuture<Void> admission,
            Runnable beforeAdmission) {
        var activation =
                systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(runtime)
                        .instanceSpotActivations
                        .get(spotId);
        beforeAdmission.run();
        return activation.admitRoute(received, admission);
    }

    /** Admits a User Spot message as the receive path does: it already holds its job permit. */
    public static CompletionStage<Void> admitRemoteSpotRoute(
            systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime runtime,
            String spotId,
            ZLinkBackendReceived received,
            ZLinkApplicationJobQueue.Permit permit) {
        try (var ignored = ZLinkApplicationJobContext.enter(permit)) {
            return systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(
                            runtime)
                    .spotLifecycle()
                    .spotActivationFor(spotId)
                    .admitRoute(received);
        } finally {
            permit.abandonReservation();
        }
    }

    public static ZLinkInternalMeshNode meshNode(
            systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime runtime, String meshName) {
        return systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(runtime)
                .routeMeshNodesByName
                .get(meshName);
    }

    public static CompletableFuture<Boolean> retainedCloseAttempt(
            systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime runtime) {
        return systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(runtime)
                .closingCoordinators
                .values()
                .iterator()
                .next()
                .coordinator()
                .attempt;
    }

    public static ZLinkInternalSpotNode primaryNode(
            systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime runtime) {
        return systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(runtime)
                .primaryNode();
    }

    public static ZLinkSerialExecutionQueue spotQueue(ZLinkSpotContext context) {
        return ((DefaultSpotContext) context).serials.spotQueue;
    }

    /**
     * Completes after the infrastructure queue turn that publishes accepted local topics has
     * finished. The value tells whether the Spot application queue retains an entry.
     */
    public static CompletionStage<Boolean> retainsApplicationAfterPublication(
            ZLinkSpotContext context) {
        var serials = ((DefaultSpotContext) context).serials;
        return serials.executeInfrastructure(() -> CompletableFuture.completedFuture(null))
                .thenApply(
                        ignored ->
                                ZLinkSerialExecutionQueueTestAccess.retainsApplication(
                                        serials.spotQueue));
    }

    public static AutoCloseable observeNextTopic(
            ZLinkSpotContext context, CompletableFuture<ZLinkBackendTopicMessage> observed) {
        return ZLinkJavaRawSpotTestAccess.observeNextTopic(
                ((DefaultSpotContext) context).backendSpot, observed);
    }
}
