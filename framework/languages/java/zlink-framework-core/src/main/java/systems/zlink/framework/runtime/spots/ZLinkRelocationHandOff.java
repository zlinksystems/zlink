package systems.zlink.framework.runtime.spots;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryOwner;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerStages;
import systems.zlink.framework.runtime.internal.relocation.ZLinkAuthorityUnsettledAtStopException;
import systems.zlink.framework.runtime.locations.ZLinkStoreLocationResolvers;
import systems.zlink.framework.runtime.spots.ZLinkRelocationTransitionClient.AuthoritySettlement;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * The one source-side hand-off order every relocation unit uses (spec 28 §4.4): Restore until relay
 * readiness, ordered relay, one cutover submit, and authority settlement. A failure before relay
 * readiness applies the source recovery order for that failure. After relay readiness the outcome
 * is only the settlement. Relay admission cannot delay the Store's Restore deadline decision; a
 * relay or cutover submit terminal never reopens the source.
 */
final class ZLinkRelocationHandOff {
    private static final Logger LOGGER = Logger.getLogger(ZLinkRelocationHandOff.class.getName());

    private ZLinkRelocationHandOff() {}

    /** A failure before relay readiness after which no target can own the unit (spec 28 §9). */
    static final class ExplicitFailure extends RuntimeException {
        ExplicitFailure(Throwable cause) {
            super(null, Objects.requireNonNull(cause));
        }
    }

    /** Reports source cleanup failures without changing the confirmed target owner. */
    static CompletionStage<Void> completeSourceCleanup(
            ZLinkTelemetryOwner.Host telemetryHost,
            List<? extends Supplier<? extends CompletionStage<Void>>> operations) {
        return ZLinkHandlerStages.completeAll(operations)
                .exceptionally(
                        failure -> {
                            ZLinkTelemetryOwner.log(
                                    telemetryHost,
                                    LOGGER,
                                    Level.WARNING,
                                    () -> "Relocation source cleanup failed:",
                                    unwrap(failure));
                            return null;
                        });
    }

    /** Cleans up the Store record of a unit whose source already resumed. */
    static CompletionStage<Void> removeRecordAfterResume(
            ZLinkTelemetryOwner.Host telemetryHost,
            String objectId,
            Supplier<CompletionStage<Void>> removal) {
        return ZLinkHandlerStages.fromStageSupplier(removal)
                .exceptionally(
                        failure -> {
                            ZLinkTelemetryOwner.log(
                                    telemetryHost,
                                    LOGGER,
                                    Level.WARNING,
                                    () -> "Relocation record cleanup failed: " + objectId,
                                    unwrap(failure));
                            return null;
                        });
    }

    /** Runs one host relocation unit through source recovery or authority settlement. */
    static CompletionStage<Void> relocate(
            ZLinkRelocationTransitionClient client,
            ZLinkSpotRetireControl.StageRequest request,
            Function<CompletionStage<AuthoritySettlement>, CompletionStage<Void>>
                    relayCapturedIngress,
            Duration timeout,
            Instant restoreDeadline,
            ZLinkRelocationMetricOperation metrics,
            Supplier<CompletionStage<Void>> abortSource,
            Supplier<CompletionStage<Void>> resumeSource,
            Supplier<CompletionStage<Void>> releaseSource,
            Function<AuthoritySettlement, CompletionStage<Void>> settle) {
        return run(
                client,
                request,
                relayCapturedIngress,
                timeout,
                restoreDeadline,
                metrics,
                null,
                null,
                resumeSource,
                () ->
                        client.abort(request.targetNodeRid(), request.fence(), timeout)
                                .thenCompose(ignored -> abortSource.get()),
                (restore, cause) -> failAfter(restore.get(), cause),
                releaseSource,
                settle,
                settled -> settled);
    }

    /** Fails with {@code failure} after {@code cleanup} ends. */
    static <T> CompletionStage<T> failAfter(CompletionStage<Void> cleanup, Throwable failure) {
        return cleanup.handle(
                (ignored, cleanupFailure) -> {
                    if (cleanupFailure != null) failure.addSuppressed(unwrap(cleanupFailure));
                    throw new CompletionException(failure);
                });
    }

    /**
     * Runs one unit and separates its two outcomes. {@code beforeReady} receives a failure before
     * relay readiness and the selected source recovery. Relay readiness gives the unit to the
     * authority settlement: only {@code settle} may return the retained work, and a settlement that
     * ends without an authority runs {@code releaseSource}, which frees the retained copies behind
     * the seal (spec 28 §4.4). {@code afterReady} receives the end of either step. {@code timeout}
     * bounds each control request; {@code restoreDeadline} is the unit's Restore absolute deadline,
     * from which the source settles with its {@code Preserve} fence (spec 01 §10).
     */
    static <T> CompletionStage<T> run(
            ZLinkRelocationTransitionClient client,
            ZLinkSpotRetireControl.StageRequest request,
            Function<CompletionStage<AuthoritySettlement>, CompletionStage<Void>>
                    relayCapturedIngress,
            Duration timeout,
            Instant restoreDeadline,
            ZLinkRelocationMetricOperation metrics,
            Consumer<ZLinkAuthorityUnsettledAtStopException> onStopDeadline,
            ZLinkActorJoinCanonicalAdapter.SourceLeaveReceipt receipt,
            Supplier<CompletionStage<Void>> resumeSource,
            Supplier<CompletionStage<Void>> abortSource,
            BiFunction<Supplier<CompletionStage<Void>>, Throwable, CompletionStage<T>> beforeReady,
            Supplier<CompletionStage<Void>> releaseSource,
            Function<AuthoritySettlement, CompletionStage<Void>> settle,
            Function<CompletionStage<Void>, CompletionStage<T>> afterReady) {
        return runToAuthorityReady(
                        client,
                        request,
                        relayCapturedIngress,
                        timeout,
                        restoreDeadline,
                        metrics,
                        onStopDeadline,
                        receipt)
                .handle(
                        (settlement, failure) -> {
                            if (failure == null) {
                                return afterReady.apply(
                                        settleOrRelease(settlement, settle, releaseSource));
                            }
                            Throwable cause = unwrap(failure);
                            if (cause instanceof ExplicitFailure explicit) {
                                return beforeReady.apply(
                                        recoverOrRelease(resumeSource, releaseSource),
                                        explicit.getCause());
                            }
                            return beforeReady.apply(
                                    recoverOrRelease(abortSource, releaseSource), cause);
                        })
                .thenCompose(outcome -> outcome);
    }

    private static Supplier<CompletionStage<Void>> recoverOrRelease(
            Supplier<CompletionStage<Void>> recover,
            Supplier<CompletionStage<Void>> releaseSource) {
        return () ->
                ZLinkHandlerStages.fromStageSupplier(recover)
                        .handle(
                                (ignored, recoverFailure) ->
                                        recoverFailure == null
                                                ? CompletableFuture.<Void>completedFuture(null)
                                                : ZLinkRelocationHandOff.<Void>failAfter(
                                                        ZLinkHandlerStages.fromStageSupplier(
                                                                releaseSource),
                                                        unwrap(recoverFailure)))
                        .thenCompose(outcome -> outcome);
    }

    private static CompletionStage<Void> settleOrRelease(
            CompletionStage<AuthoritySettlement> settlement,
            Function<AuthoritySettlement, CompletionStage<Void>> settle,
            Supplier<CompletionStage<Void>> releaseSource) {
        return settlement
                .handle(
                        (settled, failure) ->
                                failure == null
                                        ? settle.apply(settled)
                                        : ZLinkRelocationHandOff.<Void>failAfter(
                                                releaseSource.get(), unwrap(failure)))
                .thenCompose(outcome -> outcome);
    }

    private static CompletionStage<CompletionStage<AuthoritySettlement>> runToAuthorityReady(
            ZLinkRelocationTransitionClient client,
            ZLinkSpotRetireControl.StageRequest request,
            Function<
                            CompletionStage<ZLinkRelocationTransitionClient.AuthoritySettlement>,
                            CompletionStage<Void>>
                    relayCapturedIngress,
            Duration timeout,
            Instant restoreDeadline,
            ZLinkRelocationMetricOperation metrics,
            Consumer<ZLinkAuthorityUnsettledAtStopException> onStopDeadline,
            ZLinkActorJoinCanonicalAdapter.SourceLeaveReceipt receipt) {
        Objects.requireNonNull(client, "client");
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(relayCapturedIngress, "relayCapturedIngress");
        Objects.requireNonNull(timeout, "timeout");
        Objects.requireNonNull(restoreDeadline, "restoreDeadline");
        RoutingId targetRid = request.targetNodeRid();
        metrics.envelope(request);
        return client.stageForHandoff(targetRid, request, timeout, restoreDeadline)
                .thenApply(
                        ready -> {
                            if (ready != ZLinkRelocationTransitionClient.Preparation.READY) {
                                // A missing reply authorizes neither relay nor CUTOVER (§9);
                                // start Preserve immediately without waiting for restoreDeadline.
                                CompletionStage<AuthoritySettlement> settled =
                                        client.settleAuthority(
                                                targetRid,
                                                request.fence(),
                                                restoreDeadline,
                                                onStopDeadline,
                                                receipt,
                                                true);
                                if (ready
                                        == ZLinkRelocationTransitionClient.Preparation
                                                .UNKNOWN_UNAVAILABLE) {
                                    return settled.thenApply(
                                            settlement ->
                                                    settlement.withPreserveFailureKind(
                                                            ZLinkFrameworkErrorKind.UNAVAILABLE));
                                }
                                return settled;
                            }
                            var committed =
                                    new CompletableFuture<
                                            ZLinkRelocationTransitionClient.AuthoritySettlement>();
                            CompletionStage<Void> relay;
                            try {
                                relay = relayCapturedIngress.apply(committed);
                            } catch (RuntimeException failure) {
                                relay = CompletableFuture.failedFuture(failure);
                            }
                            CompletionStage<Void> capturedRelay = relay;
                            CompletionStage<AuthoritySettlement> settlement =
                                    ZLinkHandlerStages.fromStageSupplier(
                                                    () ->
                                                            client.settleAuthority(
                                                                    targetRid,
                                                                    request.fence(),
                                                                    restoreDeadline,
                                                                    onStopDeadline,
                                                                    receipt))
                                            .whenComplete(
                                                    (result, failure) -> {
                                                        if (failure == null)
                                                            committed.complete(result);
                                                        else
                                                            committed.completeExceptionally(
                                                                    failure);
                                                        if (failure != null
                                                                || result.outcome()
                                                                        != ZLinkRelocationTransitionClient
                                                                                .Settlement
                                                                                .TARGET_COMMITTED) {
                                                            capturedRelay
                                                                    .toCompletableFuture()
                                                                    .cancel(false);
                                                        }
                                                    });
                            CompletionStage<Void> boundary =
                                    capturedRelay.thenCompose(
                                            ignored -> {
                                                if (settlement
                                                        .handle(
                                                                (result, failure) ->
                                                                        failure != null
                                                                                || result.outcome()
                                                                                        != ZLinkRelocationTransitionClient
                                                                                                .Settlement
                                                                                                .TARGET_COMMITTED)
                                                        .toCompletableFuture()
                                                        .getNow(false)) {
                                                    return CompletableFuture.completedFuture(null);
                                                }
                                                CompletionStage<Void> submitted =
                                                        client.publish(
                                                                targetRid,
                                                                request.fence(),
                                                                timeout);
                                                settlement.whenComplete(
                                                        (result, failure) -> {
                                                            if (failure != null
                                                                    || result.outcome()
                                                                            != ZLinkRelocationTransitionClient
                                                                                    .Settlement
                                                                                    .TARGET_COMMITTED) {
                                                                submitted
                                                                        .toCompletableFuture()
                                                                        .cancel(false);
                                                            }
                                                        });
                                                return submitted.whenComplete(
                                                        (ignoredSubmit, submitFailure) ->
                                                                metrics.cutoverTerminal());
                                            });
                            boundary.whenComplete(
                                    (ignored, failure) -> {
                                        if (failure != null
                                                && !(unwrap(failure)
                                                        instanceof CancellationException)) {
                                            ZLinkTelemetryOwner.log(
                                                    metrics.telemetryHost(),
                                                    LOGGER,
                                                    Level.WARNING,
                                                    () ->
                                                            "Relocation relay or CUTOVER submit"
                                                                    + " failed; authority settlement"
                                                                    + " decides the unit: "
                                                                    + unwrap(failure),
                                                    null);
                                        }
                                    });
                            return settlement.thenCompose(
                                    result ->
                                            result.outcome()
                                                            == ZLinkRelocationTransitionClient
                                                                    .Settlement.TARGET_COMMITTED
                                                    ? boundary.handle((ignored, failure) -> result)
                                                    : CompletableFuture.completedFuture(result));
                        })
                .thenApply(
                        settlement ->
                                settlement.whenComplete(
                                        (result, failure) -> {
                                            // The owner records Preserve after resuming retained
                                            // work.
                                            var outcome = result == null ? null : result.outcome();
                                            if (outcome
                                                    != ZLinkRelocationTransitionClient.Settlement
                                                            .SOURCE_PRESERVED)
                                                metrics.complete(
                                                        outcome,
                                                        failure != null && client.sourceStopped());
                                        }))
                .whenComplete(
                        (ignored, failure) -> {
                            if (failure != null) metrics.complete(null, client.sourceStopped());
                        });
    }

    /**
     * Removes the source node's cached routes for every object whose relocation commit was just
     * confirmed, after the Message Follow routes have been registered (location runtime §7.3).
     */
    static void invalidateRelocatedRoutes(
            ZLinkStoreLocationResolvers resolvers, ZLinkSpotRetireControl.StageRequest request) {
        for (var participant : request.participants()) {
            if (participant.placementKind() == ZLinkPlacementObjectKind.ACTOR) {
                resolvers.invalidateActorRoute(participant.objectId());
            } else {
                resolvers.invalidateSpotRoute(participant.objectId());
            }
        }
    }

    private static Throwable unwrap(Throwable failure) {
        Throwable current = failure;
        while (current instanceof CompletionException && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }
}
