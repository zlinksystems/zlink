package systems.zlink.framework.runtime.spots;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.runtime.actors.ZLinkActorDispatchTarget;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryOwner;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpot;
import systems.zlink.framework.runtime.internal.backend.ZLinkRequestFailureMapping;
import systems.zlink.framework.runtime.internal.backend.ZLinkUserSpotOperationException;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerInstanceOwner;
import systems.zlink.framework.runtime.internal.relocation.ZLinkRelocationClosingRace.UncertainClosingOutcome;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.function.Supplier;

abstract class ZLinkSpotContextHost {
    void ensureOwnerAdmissionOpen() {}

    systems.zlink.framework.runtime.locations.ZLinkLocationRuntime.Execution execution(
            DefaultSpotContext context) {
        return null;
    }

    systems.zlink.framework.runtime.locations.ZLinkLocationRuntime.Execution execution(
            DefaultInstanceSpotContext context) {
        return null;
    }

    abstract Executor serialExecutor();

    /** Executor for runtime control work that must progress during relocation. */
    abstract Executor infrastructureExecutor();

    abstract DefaultSpotOutbound createContextOutbound(
            String meshName, ZLinkBackendSpot backendSpot, RoutingId nodeRid);

    abstract ZLinkSpotTimerRegistry createTimerRegistry(
            String spotId,
            ZLinkHandlerInstanceOwner handlers,
            ZLinkSpotTimerRegistry.Dispatch dispatch);

    abstract ZLinkHandlerInstanceOwner createHandlerInstances();

    ZLinkTelemetryOwner.Host telemetryHost() {
        return null;
    }

    abstract CompletionStage<Void> destroyActorFromEntry(RoutingId nodeRid, ZLinkActor actor);

    abstract CompletionStage<Void> leaveActor(ZLinkActor actor, String source, boolean joining);

    CompletionStage<Void> leaveActor(
            ZLinkActor actor,
            String source,
            boolean joining,
            java.util.function.Supplier<java.util.UUID> joiningRelocationId) {
        return leaveActor(actor, source, joining);
    }

    abstract CompletionStage<Boolean> closeSpot(String spotId, long objectGeneration);

    final CompletionStage<Boolean> closeSpot(DefaultSpotContext context) {
        return context.enqueueClose(() -> closeSpotOnLifecycle(context))
                .exceptionallyCompose(
                        failure -> {
                            Throwable cause =
                                    failure instanceof CompletionException
                                                    && failure.getCause() != null
                                            ? failure.getCause()
                                            : failure;
                            return CompletableFuture.failedFuture(
                                    cause instanceof ZLinkUserSpotOperationException typed
                                            ? ZLinkRequestFailureMapping.userSpotFailure(
                                                    typed.terminalResult(),
                                                    typed.failureCode(),
                                                    typed)
                                            : cause);
                        });
    }

    CompletionStage<Boolean> closeSpotOnLifecycle(DefaultSpotContext context) {
        return closeSpot(context.spotId(), context.objectGeneration());
    }

    abstract void retainClosingCoordinator(
            String spotId,
            long objectGeneration,
            long ownerGeneration,
            ZLinkSpotCloseCoordinator coordinator);

    abstract void releaseClosingCoordinator(
            String spotId,
            long objectGeneration,
            long ownerGeneration,
            ZLinkSpotCloseCoordinator coordinator);

    abstract CompletionStage<Boolean> closeInstanceSpot(String spotId, long objectGeneration);

    abstract CompletionStage<Boolean> completeInstanceSpotClose(
            ZLinkInstanceSpotActivation activation);

    CompletionStage<UncertainClosingOutcome> reconcileUncertainInstanceSpotClose(
            ZLinkInstanceSpotActivation activation,
            ZLinkSpotCloseCoordinator coordinator,
            java.util.concurrent.CompletableFuture<Boolean> failedDecision) {
        return CompletableFuture.completedFuture(UncertainClosingOutcome.STILL_UNCERTAIN);
    }

    abstract boolean isActorMember(String spotId, String actorId);

    abstract boolean isActorAtSpot(String actorId, String spotId);

    abstract Object deferredActorJoinRuntimeScope();

    abstract <T> CompletionStage<T> runWithOutbound(
            DefaultSpotOutbound outbound, Supplier<CompletionStage<T>> operation);

    abstract CompletionStage<Void> runEntryDispatch(
            Object entryContext, Supplier<CompletionStage<Void>> operation);

    abstract CompletionStage<Void> runActorTimerDispatch(
            ZLinkActorDispatchTarget target,
            String actorId,
            Supplier<CompletionStage<Void>> operation);

    abstract CompletionStage<Void> enqueueActorDispatch(
            ZLinkActorDispatchTarget target,
            String actorId,
            Supplier<CompletionStage<Void>> operation,
            Runnable release,
            CompletableFuture<Void> admission,
            ZLinkBackendActorReceived header,
            Message payload);

    abstract CompletionStage<Void> enqueueActorDispatch(
            ZLinkActorDispatchTarget target,
            String actorId,
            Supplier<WireRecord> acceptedJournalRecord,
            long acceptedJournalRecordSizeHint,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            CompletableFuture<Void> admission,
            ZLinkBackendActorReceived header,
            Message payload);
}
