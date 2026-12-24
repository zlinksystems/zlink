package systems.zlink.framework.runtime.spots;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorReceived;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerInstanceOwner;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;

interface SpotDispatchLine {
    static SpotDispatchLine from(Object surface) {
        Object context =
                surface instanceof systems.zlink.framework.spots.ZLinkSpot<?> spot
                        ? spot.context()
                        : surface instanceof systems.zlink.framework.spots.ZLinkEntrySpot<?> entry
                                ? entry.context()
                                : null;
        return context instanceof SpotDispatchLine line ? line : null;
    }

    void requireExecution();

    /** The calling turn waits for this callback, so it may run inside a turn of this Spot. */
    CompletionStage<Void> enqueueLifecycle(Supplier<CompletionStage<Void>> operation);

    /** The calling turn does not wait for this callback, so it always gets its own turn. */
    default CompletionStage<Void> postLifecycle(Supplier<CompletionStage<Void>> operation) {
        return enqueueLifecycle(operation);
    }

    long objectGeneration();

    systems.zlink.contracts.core.RoutingId nodeRid();

    default int spotKind() {
        return 2;
    }

    CompletionStage<Void> enqueueDispatch(Supplier<CompletionStage<Void>> operation);

    /** Returns whether all application sources share this Spot's gate. */
    default boolean usesSharedExecutionGate() {
        return false;
    }

    /** Runtime control work is independent from the application dispatch lane. */
    default CompletionStage<Void> enqueueInfrastructureDispatch(
            Supplier<CompletionStage<Void>> operation) {
        return enqueueDispatch(operation);
    }

    CompletionStage<Void> enqueueActorDispatch(
            String actorId,
            Supplier<WireRecord> acceptedJournalRecord,
            long acceptedJournalRecordSizeHint,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            CompletableFuture<Void> admission,
            ZLinkBackendActorReceived header,
            Message payload);

    default CompletionStage<Void> enqueueActorDispatch(
            String actorId,
            Supplier<CompletionStage<Void>> operation,
            CompletableFuture<Void> admission,
            ZLinkBackendActorReceived header,
            Message payload) {
        return enqueueActorDispatch(actorId, operation, () -> {}, admission, header, payload);
    }

    CompletionStage<Void> enqueueActorDispatch(
            String actorId,
            Supplier<CompletionStage<Void>> operation,
            Runnable release,
            CompletableFuture<Void> admission,
            ZLinkBackendActorReceived header,
            Message payload);

    String spotId();

    DefaultSpotOutbound dispatchOutbound();

    ZLinkSpotHandlerCatalog handlerCatalog();

    ZLinkHandlerInstanceOwner handlerInstances();
}
