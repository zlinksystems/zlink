package systems.zlink.framework.runtime.spots;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryOwner;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerStages;
import systems.zlink.framework.runtime.internal.relocation.ZLinkAuthorityUnsettledAtStopException;
import systems.zlink.framework.runtime.spots.ZLinkRelocationTransitionClient.AuthoritySettlement;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * The one source-side hand-off order every relocation unit uses (spec 28 §4.4): Restore until relay
 * readiness, ordered relay, one cutover submit, and authority settlement. A failure before relay
 * readiness completes the returned stage exceptionally so the caller restores the source. After
 * relay readiness the outcome is only the settlement. Relay admission cannot delay the Store's
 * Restore deadline decision; a relay or cutover submit terminal never reopens the source.
 */
final class ZLinkRelocationHandOff {
    private static final Logger LOGGER = Logger.getLogger(ZLinkRelocationHandOff.class.getName());

    private ZLinkRelocationHandOff() {}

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

    /**
     * Runs one unit. {@code timeout} bounds each control request; {@code restoreDeadline} is the
     * unit's Restore absolute deadline, from which the source settles with its {@code Preserve}
     * fence (spec 01 §10).
     */
    static CompletionStage<ZLinkRelocationTransitionClient.Settlement> run(
            ZLinkRelocationTransitionClient client,
            ZLinkSpotRetireControl.StageRequest request,
            Supplier<CompletionStage<Void>> relayCapturedIngress,
            Duration timeout,
            Instant restoreDeadline) {
        return run(
                client, request, ignored -> relayCapturedIngress.get(), timeout, restoreDeadline);
    }

    static CompletionStage<ZLinkRelocationTransitionClient.Settlement> run(
            ZLinkRelocationTransitionClient client,
            ZLinkSpotRetireControl.StageRequest request,
            Function<
                            CompletionStage<ZLinkRelocationTransitionClient.AuthoritySettlement>,
                            CompletionStage<Void>>
                    relayCapturedIngress,
            Duration timeout,
            Instant restoreDeadline) {
        return run(client, request, relayCapturedIngress, timeout, restoreDeadline, 0L);
    }

    static CompletionStage<ZLinkRelocationTransitionClient.Settlement> run(
            ZLinkRelocationTransitionClient client,
            ZLinkSpotRetireControl.StageRequest request,
            Function<
                            CompletionStage<ZLinkRelocationTransitionClient.AuthoritySettlement>,
                            CompletionStage<Void>>
                    relayCapturedIngress,
            Duration timeout,
            Instant restoreDeadline,
            long sealedNanos) {
        return run(
                client,
                request,
                relayCapturedIngress,
                timeout,
                restoreDeadline,
                new ZLinkRelocationMetricOperation(request, sealedNanos));
    }

    static CompletionStage<ZLinkRelocationTransitionClient.Settlement> run(
            ZLinkRelocationTransitionClient client,
            ZLinkSpotRetireControl.StageRequest request,
            Function<
                            CompletionStage<ZLinkRelocationTransitionClient.AuthoritySettlement>,
                            CompletionStage<Void>>
                    relayCapturedIngress,
            Duration timeout,
            Instant restoreDeadline,
            ZLinkRelocationMetricOperation metrics) {
        return runToReady(client, request, relayCapturedIngress, timeout, restoreDeadline, metrics)
                .thenCompose(stage -> stage);
    }

    static CompletionStage<CompletionStage<ZLinkRelocationTransitionClient.Settlement>> runToReady(
            ZLinkRelocationTransitionClient client,
            ZLinkSpotRetireControl.StageRequest request,
            Function<
                            CompletionStage<ZLinkRelocationTransitionClient.AuthoritySettlement>,
                            CompletionStage<Void>>
                    relayCapturedIngress,
            Duration timeout,
            Instant restoreDeadline) {
        return runToReady(
                client,
                request,
                relayCapturedIngress,
                timeout,
                restoreDeadline,
                new ZLinkRelocationMetricOperation(request, 0L));
    }

    static CompletionStage<CompletionStage<ZLinkRelocationTransitionClient.Settlement>> runToReady(
            ZLinkRelocationTransitionClient client,
            ZLinkSpotRetireControl.StageRequest request,
            Function<
                            CompletionStage<ZLinkRelocationTransitionClient.AuthoritySettlement>,
                            CompletionStage<Void>>
                    relayCapturedIngress,
            Duration timeout,
            Instant restoreDeadline,
            ZLinkRelocationMetricOperation metrics) {
        return runToReady(
                client,
                request,
                relayCapturedIngress,
                timeout,
                restoreDeadline,
                metrics,
                null,
                null);
    }

    static CompletionStage<CompletionStage<ZLinkRelocationTransitionClient.Settlement>> runToReady(
            ZLinkRelocationTransitionClient client,
            ZLinkSpotRetireControl.StageRequest request,
            Function<CompletionStage<AuthoritySettlement>, CompletionStage<Void>>
                    relayCapturedIngress,
            Duration timeout,
            Instant restoreDeadline,
            ZLinkRelocationMetricOperation metrics,
            Consumer<ZLinkAuthorityUnsettledAtStopException> onStopDeadline,
            ZLinkActorJoinCanonicalAdapter.SourceLeaveReceipt receipt) {
        return runToAuthorityReady(
                        client,
                        request,
                        relayCapturedIngress,
                        timeout,
                        restoreDeadline,
                        metrics,
                        onStopDeadline,
                        receipt)
                .thenApply(ready -> ready.thenApply(AuthoritySettlement::outcome));
    }

    static CompletionStage<AuthoritySettlement> runWithAuthority(
            ZLinkRelocationTransitionClient client,
            ZLinkSpotRetireControl.StageRequest request,
            Supplier<CompletionStage<Void>> relayCapturedIngress,
            Duration timeout,
            Instant restoreDeadline,
            ZLinkRelocationMetricOperation metrics) {
        return runToAuthorityReady(
                        client,
                        request,
                        ignored -> relayCapturedIngress.get(),
                        timeout,
                        restoreDeadline,
                        metrics,
                        null,
                        null)
                .thenCompose(stage -> stage);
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
        return client.stage(targetRid, request, timeout, restoreDeadline)
                .thenApply(
                        ready -> {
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
                            return settlement
                                    .thenCompose(
                                            result ->
                                                    result.outcome()
                                                                    == ZLinkRelocationTransitionClient
                                                                            .Settlement
                                                                            .TARGET_COMMITTED
                                                            ? boundary.handle(
                                                                    (ignored, failure) -> result)
                                                            : CompletableFuture.completedFuture(
                                                                    result))
                                    .whenComplete(
                                            (result, failure) -> {
                                                // Preserve is recorded by the source owner after
                                                // its
                                                // retained work has resumed, not at the Store
                                                // fence.
                                                var outcome =
                                                        result == null ? null : result.outcome();
                                                if (outcome
                                                        != ZLinkRelocationTransitionClient
                                                                .Settlement.SOURCE_PRESERVED)
                                                    metrics.complete(
                                                            outcome,
                                                            failure != null
                                                                    && client.sourceStopped());
                                            });
                        })
                .whenComplete(
                        (ignored, failure) -> {
                            if (failure != null) metrics.complete(null, client.sourceStopped());
                        });
    }

    private static Throwable unwrap(Throwable failure) {
        Throwable current = failure;
        while (current instanceof CompletionException && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }
}
